import { Context, Duration, Effect, Exit, type Schedule, Stream } from 'effect';

import {
	type Bindings,
	Capability,
	type Classifier,
	type Execute,
	inTransactionScope,
	isTransactionHandle,
	type Statement as ProtocolStatement,
	type TransactionHandle as SdkTransaction,
	type TransactionOptions as SdkTransactionOptions,
	Surreal,
	type Transaction,
	type TransactionBody,
	type TransactionFailure,
	type Work,
} from 'surrealdb';

import type { ElementOf } from '../statement/expr.js';
import type {
	Codec,
	Input,
	Params,
	Statement,
} from '../statement/statement.js';
import {
	type BulkInput,
	type BulkOptions,
	type BulkSummary,
	type ListBindingsOf,
	makeBulk,
} from './bulk.js';
import {
	type Bound,
	type BoundStatements,
	type Client,
	type Results,
	type RunArgsWithOptions,
	type RunOptions,
	SurrealClient,
	type ThrownByAny,
	type UniqueIndexesOfAny,
} from './client.js';
import {
	type BulkWriteError,
	StatementConflict,
	type StatementError,
	type StatementRequestError,
	StatementScopeError,
	StatementUnsupported,
	TransactionOutcomeUnknown,
} from './errors.js';
import {
	classify,
	firstFailure,
	isDefiniteRejection,
	isUnsupported,
	makeRequestError,
} from './internal/classify.js';
import { countOf, decode } from './internal/decode.js';
import { checkValues, encode } from './internal/encode.js';
import { joinWith } from './internal/join.js';
import { withClientSpan } from './internal/span.js';
import { recordExecution, recording } from './internal/trace.js';
import type {
	RequestPart,
	SlotAnswer,
	TransactionHandle,
	Transport,
} from './internal/transport.js';

export interface TransactionOptions {
	/** Retry the whole body only for a conflict reported by this attempt’s statements or commit. */
	readonly retry?: Schedule.Schedule<unknown, StatementConflict>;
}

type TransactionRunOptions = Omit<RunOptions, 'retry'>;

export interface TransactionClient {
	readonly run: <
		P extends Params,
		R extends Codec,
		T extends string,
		U extends string = never,
		I = Input<P>,
	>(
		statement: Statement<P, R, T, U>,
		...args: RunArgsWithOptions<P, I, TransactionRunOptions>
	) => Effect.Effect<R['Type'], StatementError<T, U>>;

	readonly transaction: <const S extends ReadonlyArray<unknown>>(
		statements: BoundStatements<S>,
		options?: TransactionRunOptions,
	) => Effect.Effect<
		Results<S>,
		StatementError<ThrownByAny<S>, UniqueIndexesOfAny<S>>
	>;

	readonly bulk: <
		P extends Params,
		R extends Codec,
		T extends string,
		K extends ListBindingsOf<P>,
		E = never,
		C = never,
		U extends string = never,
	>(
		statement: Statement<P, R, T, U>,
		input: BulkInput<P, K, E, C>,
		options: Omit<
			BulkOptions<K, ElementOf<P[K]['Type']>, E, C>,
			'retry' | 'atomic' | 'onOutcome'
		>,
	) => Effect.Effect<
		BulkSummary<R['Type']>,
		StatementError<T, U> | BulkWriteError<T, U> | StatementUnsupported | E,
		C
	>;
}

export type TransactionError =
	| StatementConflict
	| StatementRequestError
	| StatementScopeError
	| StatementUnsupported
	| TransactionOutcomeUnknown;

const name = 'withTransaction';
const commitDeadline = '30 seconds';

const activeTransaction = Context.Reference<boolean>(
	'effect-surrealkit/activeTransaction',
	{ defaultValue: () => false },
);

const scopeError = (operation: string): StatementScopeError =>
	new StatementScopeError({
		statement: operation,
		message: `${operation} cannot run inside an interactive transaction`,
	});

const unsupported = (cause?: unknown): StatementUnsupported =>
	new StatementUnsupported({
		feature: 'interactive transaction',
		message: 'the connection does not support interactive transactions',
		...(cause !== undefined && { cause }),
	});

const requestError = (cause: unknown): StatementRequestError =>
	makeRequestError(name, cause);

const commitUnknown = (cause: unknown): TransactionOutcomeUnknown =>
	new TransactionOutcomeUnknown({
		message:
			'The transaction commit was not acknowledged. Read back the data before retrying.',
		cause,
	});

const commitError = (cause: unknown): TransactionError => {
	const classified = classify(name, [], cause);
	if (classified instanceof StatementConflict) return classified;
	// The server answered, or the SDK refused to send the request.
	if (isDefiniteRejection(cause)) return requestError(cause);
	return commitUnknown(cause);
};

const recordControl = <A, E>(
	operation: 'begin' | 'commit' | 'cancel',
	request: Effect.Effect<A, E>,
): Effect.Effect<A, E> => {
	const span = `${name}.${operation}`;
	return recording('interactive', span, (recorder) =>
		recorder.wait(request),
	).pipe(
		withClientSpan(span, {
			kind: 'client',
			attributes: {
				'db.system.name': 'surrealdb',
				'db.operation.name': operation,
			},
		}),
	);
};

const commit = (
	handle: TransactionHandle,
): Effect.Effect<void, TransactionError> =>
	recordControl(
		'commit',
		Effect.interruptible(
			Effect.tryPromise({
				try: () => handle.commit(),
				catch: commitError,
			}),
		).pipe(
			Effect.timeoutOrElse({
				duration: commitDeadline,
				orElse: () =>
					Effect.fail(
						commitUnknown(
							new Error(
								`No acknowledgement within ${commitDeadline}`,
							),
						),
					),
			}),
		),
	);

const cancel = (handle: TransactionHandle): Effect.Effect<void> =>
	recordControl(
		'cancel',
		Effect.tryPromise({
			try: () => handle.cancel(),
			catch: (cause) => cause,
		}),
	).pipe(
		Effect.catch(() =>
			Effect.annotateCurrentSpan('effect_surrealkit.cancel_failed', true),
		),
	);

const serverTime = (
	answers: ReadonlyArray<SlotAnswer>,
): Duration.Duration | undefined => {
	let total: Duration.Duration | undefined;
	for (const { server } of answers) {
		if (server !== undefined)
			total = total === undefined ? server : Duration.sum(total, server);
	}
	return total;
};

const execute = (
	send: TransactionHandle['send'],
	conflicts: WeakSet<StatementConflict> | undefined,
	requestName: string,
	statements: ReadonlyArray<Bound>,
	options?: TransactionRunOptions,
): Effect.Effect<ReadonlyArray<unknown>, StatementError<string, string>> =>
	recording('interactive', requestName, (recorder) =>
		Effect.gen(function* () {
			if (statements.length === 0) return [];
			const request = yield* recorder.encode(
				Effect.gen(function* () {
					const request = yield* joinWith(
						statements.map(({ statement, input }) => ({
							statement,
							bindings: Effect.suspend(() =>
								encode(statement, input),
							),
						})),
						{ mode: 'query', refuseTransactional: true },
					);
					for (const part of request.parts) {
						yield* checkValues(
							part.bindings,
							() => part.statement.name,
							options,
						);
					}
					return request;
				}),
			);
			const failureOf = (cause: unknown) => {
				if (cause instanceof StatementScopeError) return cause;
				const error = classify(
					requestName,
					statements.map(({ statement }) => statement),
					cause,
				);
				if (error instanceof StatementConflict) conflicts?.add(error);
				return error;
			};
			const answers = yield* recorder.wait(
				Effect.tryPromise({
					try: (signal) => send(request, signal),
					catch: failureOf,
				}),
			);
			const recordServer = ({ offset, slots, statement }: RequestPart) =>
				recorder.server(
					statement.name,
					serverTime(answers.slice(offset, offset + slots)),
				);
			const failure = firstFailure(answers);
			if (failure !== undefined) {
				yield* Effect.forEach(request.parts, recordServer, {
					discard: true,
				});
				return yield* Effect.fail(failureOf(failure.error));
			}
			return yield* recorder.decode(
				Effect.gen(function* () {
					// The writes are still provisional. The body can propagate the error and cancel them.
					const values = yield* countOf(
						requestName,
						answers.map((slot) =>
							slot.ok ? slot.value : undefined,
						),
						request.parts.reduce(
							(total, part) => total + part.slots,
							0,
						),
						'none',
					);
					const decoded: Array<unknown> = [];
					for (const part of request.parts) {
						const { statement, offset } = part;
						yield* recordServer(part);
						const value = yield* decode(
							statement,
							values,
							offset,
							'none',
						);
						if (Array.isArray(value))
							yield* recorder.rows(statement.name, value.length);
						decoded.push(value);
					}
					return decoded;
				}),
			);
		}),
	).pipe(withClientSpan(requestName, { kind: 'client' }));

const transactionClient = (
	send: TransactionHandle['send'],
	conflicts: WeakSet<StatementConflict> | undefined,
): TransactionClient => ({
	run: <
		P extends Params,
		R extends Codec,
		T extends string,
		U extends string,
		I,
	>(
		statement: Statement<P, R, T, U>,
		...args: RunArgsWithOptions<P, I, TransactionRunOptions>
	) => {
		const input = (args[0] ?? {}) as Readonly<Record<string, unknown>>;
		const bound = { statement, input } as unknown as Bound;
		return execute(send, conflicts, statement.name, [bound], args[1]).pipe(
			Effect.map(([value]) => value),
		) as Effect.Effect<R['Type'], StatementError<T, U>>;
	},
	transaction: <const S extends ReadonlyArray<unknown>>(
		given: BoundStatements<S>,
		options?: TransactionRunOptions,
	) => {
		const statements = given as unknown as ReadonlyArray<Bound>;
		const labels = statements
			.map(({ statement }) => statement.name)
			.join(', ');
		return execute(
			send,
			conflicts,
			`transaction(${labels})`,
			statements,
			options,
		) as Effect.Effect<
			Results<S>,
			StatementError<ThrownByAny<S>, UniqueIndexesOfAny<S>>
		>;
	},
	bulk: makeBulk({ transaction: { send }, conflicts }),
});

const beginTransaction = (begin: NonNullable<Transport['begin']>) =>
	recordControl(
		'begin',
		Effect.tryPromise({
			try: (signal) => begin(signal),
			catch: (cause) =>
				isUnsupported(cause) ? unsupported(cause) : requestError(cause),
		}),
	);

const attempt = <A, E, R>(
	begin: NonNullable<Transport['begin']>,
	body: (tx: TransactionClient) => Effect.Effect<A, E, R>,
	conflicts?: WeakSet<StatementConflict>,
): Effect.Effect<A, E | TransactionError, R> =>
	Effect.uninterruptibleMask((restore) =>
		Effect.gen(function* () {
			// Wait for a handle before honoring interruption so a late begin can be cancelled.
			const handle = yield* beginTransaction(begin);
			let open = true;
			const send: TransactionHandle['send'] = (request, signal) =>
				open
					? handle.send(request, signal)
					: Promise.reject(
							new StatementScopeError({
								statement:
									request.parts[0]?.statement.name ?? name,
								message:
									'the interactive transaction has already ended',
							}),
						);
			const tx = transactionClient(send, conflicts);
			const result = yield* Effect.exit(
				restore(
					Effect.suspend(() => body(tx)).pipe(
						Effect.provideService(activeTransaction, true),
					),
				),
			);
			open = false;
			if (Exit.isFailure(result)) {
				yield* cancel(handle);
				return yield* Effect.failCause(result.cause);
			}
			yield* commit(handle).pipe(
				Effect.tapError((error) => {
					if (error instanceof StatementConflict)
						conflicts?.add(error);
					return error instanceof TransactionOutcomeUnknown
						? Effect.void
						: cancel(handle);
				}),
			);
			return result.value;
		}),
	);

export const makeWithTransaction =
	(transport: Pick<Transport, 'begin'>): Client['withTransaction'] =>
	<A, E, R>(
		body: (tx: TransactionClient) => Effect.Effect<A, E, R>,
		options?: TransactionOptions,
	): Effect.Effect<A, E | TransactionError, R> =>
		Effect.gen(function* () {
			if ((yield* activeTransaction) || (yield* inTransactionScope))
				return yield* Effect.fail(scopeError(name));
			const begin = transport.begin;
			if (begin === undefined) return yield* Effect.fail(unsupported());
			const retry = options?.retry;
			if (retry === undefined) return yield* attempt(begin, body);
			// Only the exact error reported on this handle can authorize a replay.
			// A user can construct a conflict or retain one from an earlier attempt.
			let conflicts: WeakSet<StatementConflict>;
			const run = Effect.suspend(() => {
				conflicts = new WeakSet();
				return attempt(begin, body, conflicts);
			});
			return yield* Effect.retry(run, {
				schedule: retry as Schedule.Schedule<
					unknown,
					E | TransactionError
				>,
				while: (error) =>
					error instanceof StatementConflict && conflicts.has(error),
			});
		}).pipe(
			withClientSpan(name, {
				kind: 'client',
				attributes: { 'db.system.name': 'surrealdb' },
			}),
		);

const contextClient = (tx: TransactionClient): Client => ({
	run: tx.run,
	transaction: tx.transaction,
	// The scoped sender always uses the existing transaction and its retry
	// policy. Preserve the caller's hook methods and their receiver.
	bulk: tx.bulk,
	pipeline: () => Effect.fail(scopeError('pipeline')),
	withTransaction: () => Effect.fail(scopeError(name)),
	stream: () => Stream.fail(scopeError('stream')),
	live: () => Stream.fail(scopeError('live')),
	liveScoped: () => Effect.fail(scopeError('liveScoped')),
	watchQuery: () => Stream.fail(scopeError('watchQuery')),
});

export const withTransactionContext = <A, E, R>(
	client: Client,
	effect: Effect.Effect<A, E, R>,
	options: TransactionOptions | undefined,
): Effect.Effect<A, E | TransactionError, R> =>
	client.withTransaction(
		(tx) => Effect.provideService(effect, SurrealClient, contextClient(tx)),
		options,
	);

// Use the SDK's own region bound. Only the opener can discharge this requirement.
type RegionBound =
	TransactionBody<never, never, never> extends (
		handle: SdkTransaction<infer R>,
	) => unknown
		? R
		: never;

export interface ScopedExecute<in out Region>
	extends Execute<Transaction<Region>> {}

/** The protocol-v1 executor of one transaction. No session or finalization authority. */
export interface ScopedTransaction<in out Region> {
	readonly execute: ScopedExecute<Region>;
}

/** Execute a typed statement on the caller's SDK transaction, preserving its exact channels.
 * Cancellation, deadlines and conflict scheduling belong to the opener. */
export const runOnTransaction = <
	Region,
	Args extends ReadonlyArray<unknown>,
	B extends Work<Bindings>,
	O extends Work<unknown>,
	F extends Classifier,
>(
	tx: SdkTransaction<Region>,
	statement: ProtocolStatement<Args, B, O, F>,
	...args: NoInfer<Args>
) =>
	Effect.gen(function* () {
		if (!isTransactionHandle(tx))
			return yield* Effect.fail(
				new StatementScopeError({
					statement: 'transaction.execute',
					message:
						'runOnTransaction requires the Effect transaction handle issued by the SDK.',
				}),
			);
		return yield* recordExecution(tx.execute(statement, ...args));
	});

const scopedExecutor =
	<Region>(tx: SdkTransaction<Region>): ScopedExecute<Region> =>
	(statement, ...args) =>
		recordExecution(tx.execute(statement, ...args));

/** Open an SDK transaction in this Effect context and lend only its executor.
 * Foreign producers retain their argument list, errors and required services. */
export const withScopedTransaction = <A, E, R>(
	body: <Region extends RegionBound>(
		tx: ScopedTransaction<Region>,
	) => Effect.Effect<A, E, R | Transaction<Region>>,
	options?: SdkTransactionOptions,
): Effect.Effect<
	A,
	E | StatementScopeError | StatementUnsupported | TransactionFailure,
	Exclude<R, Transaction<RegionBound>> | Surreal | Capability.Transactions
> =>
	Effect.gen(function* () {
		if ((yield* activeTransaction) || (yield* inTransactionScope))
			return yield* Effect.fail(scopeError('withScopedTransaction'));
		// Dynamic consumers can run an Effect with an HTTP-only layer even
		// though a typed caller must provide the transaction capability.
		if (
			(yield* Effect.serviceOption(Capability.Transactions))._tag ===
			'None'
		)
			return yield* Effect.fail(unsupported());
		const db = yield* Surreal;
		return yield* db.withTransaction<A, E, R>(
			(tx) => body(Object.freeze({ execute: scopedExecutor(tx) })),
			options,
		);
	}).pipe(
		withClientSpan('withScopedTransaction', {
			kind: 'client',
			attributes: { 'db.system.name': 'surrealdb' },
		}),
	);
