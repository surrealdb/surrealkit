import { deliveryOf, isSurrealError } from 'surrealdb';
import type { AnyStatement } from '../../statement/statement.js';
import {
	StatementConflict,
	StatementIndexConflict,
	StatementRecordExists,
	StatementRequestError,
	StatementThrown,
	StatementUnexpectedThrow,
} from '../errors.js';
import type { SlotAnswer } from './transport.js';

export const causedBy = (
	cause: unknown,
	matches: (error: Error) => boolean,
): boolean => {
	const visited = new Set<Error>();
	for (
		let error = cause;
		error instanceof Error && !visited.has(error);
		error = error.cause
	) {
		if (matches(error)) return true;
		visited.add(error);
	}
	return false;
};

/**
 * The server's error kinds, by the tag of the SDK's class for each. The
 * SDK's internal error carries its kind as the server sent it.
 */
const serverKinds: Readonly<Record<string, string>> = {
	SurrealValidationError: 'Validation',
	SurrealConfigurationError: 'Configuration',
	SurrealThrownError: 'Thrown',
	SurrealQueryError: 'Query',
	SurrealSerializationError: 'Serialization',
	SurrealNotAllowedError: 'NotAllowed',
	SurrealNotFoundError: 'NotFound',
	SurrealAlreadyExistsError: 'AlreadyExists',
	SurrealServerConnectionError: 'Connection',
};

/**
 * The kind of a server error the SDK reported, or `undefined` for any other
 * error. Read by shape, not by class, so a second installed copy of the SDK
 * still maps.
 */
export const serverKind = (error: unknown): string | undefined => {
	if (typeof error !== 'object' || error === null) return;
	const { _tag, kind } = error as {
		readonly _tag?: unknown;
		readonly kind?: unknown;
	};
	if (_tag === 'SurrealServerInternalError')
		return typeof kind === 'string' ? kind : 'Internal';
	return typeof _tag === 'string' ? serverKinds[_tag] : undefined;
};

/** The kind of a server error's detail, when it has one. */
const detailKind = (error: unknown): unknown =>
	(error as { readonly details?: { readonly kind?: unknown } }).details?.kind;

/** Whether the SDK error is the server's report of a transaction conflict. */
export const isConflict = (error: unknown): boolean =>
	serverKind(error) === 'Query' &&
	detailKind(error) === 'TransactionConflict';

/** Whether the SDK error is a statement rolled back by another's failure. */
const isNotExecuted = (error: unknown): boolean =>
	serverKind(error) === 'Query' &&
	(detailKind(error) === 'NotExecuted' || detailKind(error) === 'Cancelled');

const tagOf = (error: unknown): unknown =>
	(error as { readonly _tag?: unknown })._tag;

/** A capability the connection's layer does not provide. */
export class UnsupportedCapability extends Error {
	constructor(readonly capability: 'live' | 'transactions' | 'stream') {
		super(
			capability === 'live'
				? 'the connection has no live queries'
				: capability === 'stream'
					? 'the connection has no streamed queries'
					: 'the connection has no interactive transactions',
		);
	}
}

/** The SDK, or the connection, cannot do what was asked. */
export const isUnsupported = (cause: unknown): boolean =>
	cause instanceof UnsupportedCapability ||
	tagOf(cause) === 'SurrealUnsupportedFeatureError' ||
	(serverKind(cause) === 'Configuration' &&
		detailKind(cause) === 'LiveQueryNotSupported');

/** Errors the SDK fails a call with before it is sent, or that refuse it. */
const refusals: ReadonlySet<unknown> = new Set([
	'SurrealAuthenticationError',
	'SurrealConnectionUnavailableError',
	'SurrealExpressionError',
	'SurrealUsageError',
	'SurrealEncodeError',
	'SurrealUnsupportedFeatureError',
	'SurrealUnsupportedVersionError',
]);

/** The engine rejected the request, or the SDK refused it before dispatch. */
export const isDefiniteRejection = (cause: unknown): boolean =>
	serverKind(cause) !== undefined ||
	(isSurrealError(cause) && deliveryOf(cause) === 'never-sent') ||
	refusals.has(tagOf(cause)) ||
	cause instanceof UnsupportedCapability;

export const isAuthenticationFailure = (cause: unknown): boolean =>
	causedBy(
		cause,
		(error) =>
			tagOf(error) === 'SurrealAuthenticationError' ||
			(serverKind(error) === 'NotAllowed' &&
				detailKind(error) === 'Auth'),
	);

export const isClosedSession = (cause: unknown): boolean =>
	causedBy(
		cause,
		(error) =>
			(tagOf(error) === 'SurrealUsageError' &&
				(error as { readonly reason?: unknown }).reason ===
					'session-closed') ||
			(serverKind(error) === 'NotFound' &&
				detailKind(error) === 'Session'),
	);

export type FailedSlot = Extract<SlotAnswer, { readonly ok: false }>;

/** The SDK marks statements rolled back by a different failure as not executed. */
export const isCollateralFailure = (error: unknown): boolean => {
	if (!(error instanceof Error)) return false;
	const kind = serverKind(error);
	if (kind !== undefined && kind !== 'Query' && kind !== 'Internal')
		return false;
	if (isNotExecuted(error)) return true;
	// Older servers can report the same condition without structured details.
	return (
		detailKind(error) === undefined &&
		/^(?:The query was not executed due to a (?:failed|cancelled) transaction|Cannot COMMIT: the transaction was aborted due to a prior error)/u.test(
			error.message,
		)
	);
};

/** Preserve the causal error within this block, including a conflict reported only at COMMIT. */
export const firstFailure = (
	slots: ReadonlyArray<SlotAnswer>,
): FailedSlot | undefined => {
	let first: FailedSlot | undefined;
	for (const slot of slots) {
		if (slot.ok) continue;
		first ??= slot;
		if (!isCollateralFailure(slot.error)) return slot;
	}
	return first;
};

const thrownPrefix = 'An error occurred: ';

const eventPrefix = 'Error while processing event ';

/** A `THROW` raised inside an event, as read from the engine's message. */
export interface EventThrow {
	/**
	 * The events the failure passed through, outermost first: the event
	 * the statement's own write fired, then each event fired by a write of
	 * the one before it. The last is the event whose body threw.
	 */
	readonly events: readonly [string, ...Array<string>];
	/** The thrown text, without the engine's prefixes. */
	readonly reason: string;
}

/**
 * The `THROW` an engine message reports from inside an event, or
 * `undefined` for a message of any other form.
 *
 * SurrealDB 3.3 and 4.0 name the event in front of the failure of one of
 * its clauses, once per event the failure passes through:
 *
 * ```text
 * Error while processing event <name>: An error occurred: <reason>
 * Error while processing event <outer>: Error while processing event <inner>: An error occurred: <reason>
 * ```
 *
 * `test/conformance.test.ts` pins both forms ("a THROW inside an event").
 * The message is read from the left, and only its fixed parts decide what
 * it is: an event's name ends at the first `: `, what follows a name must be
 * another event prefix or the `THROW` prefix, and the reason is everything
 * after the first `THROW` prefix. So a reason keeps any text of its own that
 * looks like a prefix, and an event failure that is not a `THROW` (a
 * duplicate on a unique index, a failed cast) is not read, whatever values
 * its message quotes. The engine writes an event's name as it is, unescaped:
 * a name that itself contains `: ` is cut short there and so is not read
 * either.
 */
export const eventThrow = (message: string): EventThrow | undefined => {
	const events: Array<string> = [];
	let rest = message;
	while (rest.startsWith(eventPrefix)) {
		rest = rest.slice(eventPrefix.length);
		const end = rest.indexOf(': ');
		if (end <= 0) return;
		events.push(rest.slice(0, end));
		rest = rest.slice(end + ': '.length);
	}
	const [first, ...others] = events;
	if (first === undefined || !rest.startsWith(thrownPrefix)) return;
	return {
		events: [first, ...others],
		reason: rest.slice(thrownPrefix.length),
	};
};

// The collector gives the SDK one query. Only complete, known diagnostic
// strings from the SDK's preflight can be shown without exposing its input.
const transactionRefusals = new Set([
	...['BEGIN', 'COMMIT', 'CANCEL'].map(
		(keyword) =>
			`queries[0] contains a ${keyword} statement. transaction() wraps the queries in BEGIN and COMMIT itself, so they must not contain any`,
	),
	'queries[0] contains a RETURN statement which is followed by another statement (in queries[0]). Inside a transaction RETURN ends it early: the statements after it would be skipped but the transaction would still commit. Use SELECT or a bare expression instead, or move the RETURN to the end',
]);

/** Internal live-registration diagnostics whose text is controlled by the client. */
export class LiveRegistrationError extends Error {
	constructor(
		problem: 'missing-id' | 'cleanup-unconfirmed',
		cause?: unknown,
	) {
		super(
			problem === 'missing-id'
				? 'LIVE SELECT did not return one query UUID'
				: 'live query attachment failed and cleanup could not be confirmed',
			{ cause },
		);
	}
}

/**
 * What the SDK refused a batch for before sending it, as its message: its
 * own transaction control, or a `RETURN` another statement follows. The SDK
 * fails with `SurrealEncodeError` and the reason as its cause.
 */
const batchRefusal = (error: unknown): string | undefined => {
	if (tagOf(error) !== 'SurrealEncodeError') return;
	const cause = (error as { readonly cause?: unknown }).cause;
	if (typeof cause !== 'object' || cause === null) return;
	const { reason, statement } = cause as {
		readonly reason?: unknown;
		readonly statement?: unknown;
	};
	if (reason === 'transaction-control' && typeof statement === 'string') {
		return `queries[0] contains a ${statement.toUpperCase()} statement. transaction() wraps the queries in BEGIN and COMMIT itself, so they must not contain any`;
	}
	if (
		reason === 'return-before-end' ||
		reason === 'return-replaces-results'
	) {
		return 'queries[0] contains a RETURN statement which is followed by another statement (in queries[0]). Inside a transaction RETURN ends it early: the statements after it would be skipped but the transaction would still commit. Use SELECT or a bare expression instead, or move the RETURN to the end';
	}
	return;
};

export const requestErrorText = (error: unknown): string => {
	if (error instanceof LiveRegistrationError) return error.message;
	if (error instanceof Error && transactionRefusals.has(error.message))
		return error.message;
	const refusal = batchRefusal(error);
	if (refusal !== undefined) return refusal;
	return 'SurrealDB request failed';
};

export const makeRequestError = (
	statement: string,
	cause: unknown,
): StatementRequestError => {
	const delivery = isSurrealError(cause) ? deliveryOf(cause) : undefined;
	const message = requestErrorText(cause);
	return delivery === undefined
		? new StatementRequestError({ statement, message, cause })
		: new StatementRequestError({ statement, message, cause, delivery });
};

/** The statement that declares a `THROW` message, and where. */
interface Declarer {
	readonly statement: string;
	readonly source?: string;
	readonly lines?: ReadonlyArray<number>;
}

/**
 * What declares the `THROW` message `reason`: the statement's name (which
 * ones when several do) and, when one statement does and records where,
 * the source and lines; `undefined` when none does.
 */
const declaredBy = (
	statements: ReadonlyArray<AnyStatement>,
	reason: string,
): Declarer | undefined => {
	const declaring = statements.filter((statement) =>
		(statement.throws as ReadonlyArray<string>).includes(reason),
	);
	const names = [...new Set(declaring.map((statement) => statement.name))];
	if (names.length > 1) {
		return {
			statement: `one of ${names.map((name) => `\`${name}\``).join(', ')}`,
		};
	}
	const [first] = declaring;
	if (first === undefined) return undefined;
	const site = first.throwSites?.[reason];
	return site === undefined
		? { statement: first.name }
		: { statement: first.name, source: site.source, lines: site.lines };
};

/** What an engine error reports, as far as the client reads it. */
interface Reported {
	readonly kind?: unknown;
	readonly details?: unknown;
	readonly message: string;
}

/**
 * The whole message SurrealDB 3.3 and 4.0 write for a duplicate on a unique
 * index, `Internal` with no details: the index, the duplicated value and the
 * record that holds it. `test/conformance.test.ts` pins it on both engines
 * ("constraint errors"); the protocol documentation says a message may
 * change between releases, so a message of any other form stays a request
 * error.
 */
const duplicateMessage =
	/^Database index `[\s\S]+` already contains [\s\S]+, with record `[\s\S]+`$/u;

/**
 * Whether the engine error `error` reports a duplicate on a unique index:
 * an error the server reported (it has a `kind`), other than a `THROW`, whose
 * whole message has the pinned form. Its kind and details are not read
 * further: surrealdb/surrealdb#7653 would report the same message as
 * `AlreadyExists` of kind `Record`, carrying the id of the record that holds
 * the value, so the message, not the kind, tells a duplicate from a record
 * that exists.
 */
export const isIndexDuplicate = (error: Reported): boolean => {
	const kind = serverKind(error) ?? error.kind;
	return (
		typeof kind === 'string' &&
		kind !== 'Thrown' &&
		duplicateMessage.test(error.message)
	);
};

/**
 * The declared unique index that the engine error `error` reports a
 * duplicate value of, or `undefined`. The name is read as the message's
 * prefix, ``Database index `<name>` already contains ``, for each name in
 * `declared`, so an index name the statement does not declare is never
 * read, and a name that contains a backtick is matched whole. The longest
 * declared name wins.
 */
export const conflictingIndex = (
	error: Reported,
	declared: Iterable<string>,
): string | undefined => {
	if (!isIndexDuplicate(error)) return;
	const { message } = error;
	let found: string | undefined;
	for (const index of declared) {
		if (
			message.startsWith(
				`Database index \`${index}\` already contains `,
			) &&
			(found === undefined || index.length > found.length)
		) {
			found = index;
		}
	}
	return found;
};

/**
 * Whether the engine error `error` is a record that already exists: a
 * structured `AlreadyExists` of kind `Record` that is not a duplicate on a
 * unique index (`isIndexDuplicate`).
 */
export const isRecordExists = (error: Reported): boolean => {
	if ((serverKind(error) ?? error.kind) !== 'AlreadyExists') return false;
	if (isIndexDuplicate(error)) return false;
	const { details } = error as {
		readonly details?: { readonly kind?: unknown };
	};
	return typeof details === 'object' && details?.kind === 'Record';
};

/**
 * The statement that declares the unique index `index`: its name, or which
 * ones when several do.
 */
const indexDeclarer = (
	statements: ReadonlyArray<AnyStatement>,
	index: string,
): string => {
	const names = [
		...new Set(
			statements
				.filter((statement) => statement.uniqueIndexes?.includes(index))
				.map((statement) => statement.name),
		),
	];
	return names.length === 1
		? (names[0] as string)
		: `one of ${names.map((name) => `\`${name}\``).join(', ')}`;
};

/** A `THROW` as the client reports it: its text, and the events it passed through. */
interface Thrown {
	readonly reason: string;
	readonly event?: string;
	readonly events?: ReadonlyArray<string>;
}

/**
 * The `THROW` the engine error `error` reports, or `undefined`: one raised
 * inside an event, whatever the error's kind, or an error of kind `Thrown`.
 */
const thrownBy = (error: Error): Thrown | undefined => {
	const kind = serverKind(error);
	if (kind === undefined) return;
	const fromEvent = eventThrow(error.message);
	if (fromEvent !== undefined) {
		return {
			reason: fromEvent.reason,
			event: fromEvent.events[0],
			events: fromEvent.events,
		};
	}
	if (kind !== 'Thrown') return;
	return {
		reason: error.message.startsWith(thrownPrefix)
			? error.message.slice(thrownPrefix.length)
			: error.message,
	};
};

/**
 * Maps an SDK error to the client's error for the request `name`, which sent
 * `statements`: a declared `THROW`, a transaction conflict, a record that
 * exists or a duplicate on a declared unique index each get their own
 * class, and anything else is a request error.
 *
 * A `THROW` is read from an error of kind `Thrown`, and from an error of
 * any server kind whose message is an event's report of one
 * ({@link eventThrow}): SurrealDB 4.0 reports that as `Internal`. Either
 * way the reason is the thrown text alone, which is what a statement
 * declares, and a `THROW` from an event carries the events it passed
 * through.
 *
 * The SDK chains server errors through `cause`. They are matched by shape
 * rather than by class, so a second installed copy of the SDK still maps.
 */
export const classify = <Throws extends string, Unique extends string = never>(
	name: string,
	statements: ReadonlyArray<AnyStatement>,
	cause: unknown,
):
	| StatementRequestError
	| StatementConflict
	| StatementRecordExists
	| StatementIndexConflict<Unique>
	| StatementThrown<Throws>
	| StatementUnexpectedThrow => {
	const declared = new Set(
		statements.flatMap((statement) => statement.uniqueIndexes ?? []),
	);
	let unexpected: Thrown | undefined;
	for (
		let error: unknown = cause;
		error instanceof Error;
		error = error.cause
	) {
		const thrown = thrownBy(error);
		if (thrown !== undefined) {
			const declarer = declaredBy(statements, thrown.reason);
			if (declarer !== undefined) {
				return new StatementThrown<Throws>({ ...declarer, ...thrown });
			}
			unexpected ??= thrown;
		}
		if (isConflict(error)) {
			return new StatementConflict({
				statement: name,
				message: 'Transaction conflict',
				cause,
			});
		}
		// A duplicate on a unique index is read before a record that exists,
		// whatever its kind: one on an index the statement does not declare
		// is a request error, never `StatementRecordExists`.
		if (isIndexDuplicate(error)) {
			const index = conflictingIndex(error, declared);
			if (index !== undefined) {
				return new StatementIndexConflict<Unique>({
					statement: indexDeclarer(statements, index),
					index,
					cause,
				});
			}
			continue;
		}
		if (isRecordExists(error)) {
			return new StatementRecordExists({
				statement: name,
				message: `\`${name}\` tried to create a record whose id already exists`,
				cause,
			});
		}
	}
	if (unexpected !== undefined) {
		return new StatementUnexpectedThrow({
			statement: name,
			...unexpected,
			cause,
		});
	}
	return makeRequestError(name, cause);
};
