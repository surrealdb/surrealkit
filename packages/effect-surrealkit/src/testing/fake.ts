/**
 * A scripted client: canned results per statement name, with no engine.
 *
 * It is the real client over a scripted transport, so everything the client
 * checks before sending still runs: each binding through its codec, the
 * value check, the scope rules of a transaction, the number of results and
 * NONE in all but the last, and the result codec. What the SDK refuses on
 * its own before sending a transaction is refused the same way, with its
 * message: `BEGIN`, `COMMIT` or `CANCEL` in the text, and a `RETURN`
 * followed by another statement.
 */
import { Layer } from 'effect';
import {
	SurrealAlreadyExistsError,
	SurrealEncodeError,
	SurrealQueryError,
	SurrealServerInternalError,
	SurrealThrownError,
} from 'surrealdb';

import { type Client, makeWith, SurrealClient } from '../client/client.js';
import type { StatementUnsupported } from '../client/errors.js';
import { UnsupportedCapability } from '../client/internal/classify.js';
import type {
	LiveHandle,
	Request,
	RequestPart,
	Signal,
	SlotAnswer,
	Transport,
} from '../client/internal/transport.js';
import { scanTopLevel } from '../statement/statement.js';

const ReplyTypeId = '~effect-surrealkit/testing/Reply';

type LiveMessage =
	LiveHandle['messages'] extends AsyncIterable<infer Message>
		? Message
		: never;
type Feature = StatementUnsupported['feature'];

/** What a scripted statement answers. */
export type Reply =
	| {
			readonly [ReplyTypeId]: 'result';
			/** The last result, as the SDK would return it (NONE is `undefined`). */
			readonly value: unknown;
	  }
	| {
			readonly [ReplyTypeId]: 'throw';
			readonly message: string;
			readonly events?: ReadonlyArray<string>;
	  }
	| { readonly [ReplyTypeId]: 'conflict' }
	| { readonly [ReplyTypeId]: 'duplicate'; readonly index: string }
	| { readonly [ReplyTypeId]: 'exists' }
	| { readonly [ReplyTypeId]: 'failure'; readonly message: string }
	| {
			readonly [ReplyTypeId]: 'events';
			readonly messages: ReadonlyArray<LiveMessage>;
	  }
	| { readonly [ReplyTypeId]: 'unsupported'; readonly feature: Feature };

/** The statement's last result is `value`; the ones before it are NONE. */
export const result = (value: unknown): Reply => ({
	[ReplyTypeId]: 'result',
	value,
});

/**
 * The statement raises `THROW message`, as the engine reports it. With
 * `events`, the message is thrown inside an event that a write of the
 * statement fired, as SurrealDB 4.0 reports that: an `Internal` error that
 * names each event the failure passed through, outermost first, in front of
 * the message.
 */
export const thrown = (
	message: string,
	options: { readonly events?: ReadonlyArray<string> } = {},
): Reply => ({
	[ReplyTypeId]: 'throw',
	message,
	...(options.events !== undefined &&
		options.events.length > 0 && { events: options.events }),
});

/** The request conflicts with another transaction. */
export const conflict = (): Reply => ({ [ReplyTypeId]: 'conflict' });

/**
 * The write would duplicate a value of the unique index `index`, as
 * SurrealDB 3.3 and 4.0 report it. A statement that declares the index in
 * `uniqueIndexes` fails with `StatementIndexConflict`; any other with
 * `StatementRequestError`.
 */
export const indexConflict = (index: string): Reply => ({
	[ReplyTypeId]: 'duplicate',
	index,
});

/** The write creates a record whose id already exists. */
export const recordExists = (): Reply => ({ [ReplyTypeId]: 'exists' });

/** The request fails, as a SurrealQL or transport error would. */
export const failure = (message: string): Reply => ({
	[ReplyTypeId]: 'failure',
	message,
});

/** The events a scripted live query delivers, in order. */
export const events = (messages: ReadonlyArray<LiveMessage>): Reply => ({
	[ReplyTypeId]: 'events',
	messages,
});

/** The scripted connection refuses a feature. For begin, use the script entry named begin. */
export const unsupported = (feature: Feature): Reply => ({
	[ReplyTypeId]: 'unsupported',
	feature,
});

const isReply = (value: unknown): value is Reply =>
	typeof value === 'object' && value !== null && ReplyTypeId in value;

/**
 * The script: for each statement name, a reply, a plain value (the same as
 * `result(value)`), or a function of the statement's encoded bindings that
 * returns either. The begin, commit, cancel and kill entries also script
 * their corresponding lifecycle operations when a client uses them.
 */
export type Script = Readonly<
	Record<
		string,
		unknown | ((bindings: Readonly<Record<string, unknown>>) => unknown)
	>
>;

/** One request the scripted client answered. */
export interface Call {
	/** The statement's name. */
	readonly statement: string;
	/** Its encoded bindings under the statement's own names. */
	readonly bindings: Readonly<Record<string, unknown>>;
	/** The transaction it was sent in, when it was. */
	readonly transaction?: string;
	/** The pipeline it was sent in, when it was. */
	readonly pipeline?: string;
	/** The interactive transaction it was sent in, when it was. */
	readonly interactive?: string;
	/** Lifecycle operations use their name in statement, or the live query's name for kill. */
	readonly operation?: 'begin' | 'commit' | 'cancel' | 'kill';
}

/** A client over a script, and the requests it answered, in order. */
export interface FakeClient extends Client {
	readonly calls: ReadonlyArray<Call>;
}

/** An error shaped as the SDK reports it, which the client classifies. */
const sdkError = (
	message: string,
	fields: Readonly<Record<string, unknown>> = {},
): Error => Object.assign(new Error(message), fields);

const sdkFeatures = {
	'interactive transaction': 'transactions',
	'live query': 'live',
	stream: 'stream',
} as const;

/** The fields every server error of the SDK has. */
const server = (message: string) => ({
	code: -32000,
	message,
	statement: undefined,
});

const rejection = (reply: Reply): Error | undefined => {
	switch (reply[ReplyTypeId]) {
		case 'throw':
			return reply.events === undefined
				? new SurrealThrownError({
						...server(`An error occurred: ${reply.message}`),
						details: undefined,
					})
				: new SurrealServerInternalError({
						...server(
							`${reply.events
								.map(
									(event) =>
										`Error while processing event ${event}: `,
								)
								.join('')}An error occurred: ${reply.message}`,
						),
						kind: 'Internal',
						details: undefined,
					});
		case 'conflict':
			return new SurrealQueryError({
				...server(
					'Transaction conflict: the transaction was retried but still conflicted',
				),
				details: { kind: 'TransactionConflict' },
			});
		case 'duplicate':
			return new SurrealServerInternalError({
				...server(
					`Database index \`${reply.index}\` already contains 'scripted value', with record \`scripted:record\``,
				),
				kind: 'Internal',
				details: undefined,
			});
		case 'exists':
			return new SurrealAlreadyExistsError({
				...server('Database record `scripted:record` already exists'),
				details: { kind: 'Record', details: { id: 'scripted:record' } },
			});
		case 'failure':
			return sdkError(reply.message);
		case 'unsupported':
			return new UnsupportedCapability(sdkFeatures[reply.feature]);
		default:
			return undefined;
	}
};

const control: ReadonlySet<string> = new Set(['BEGIN', 'COMMIT', 'CANCEL']);

/**
 * What the SDK's `transaction()` refuses before sending, as it refuses it:
 * `SurrealEncodeError` whose cause is the reason. The client sends a
 * transaction as one query, `queries[0]`.
 */
const sdkRefusal = (sql: string): SurrealEncodeError | undefined => {
	let returned = false;
	for (const keyword of scanTopLevel(sql).keywords) {
		if (control.has(keyword)) {
			return new SurrealEncodeError({
				path: 'queries[0]',
				cause: {
					reason: 'transaction-control',
					index: 0,
					statement: keyword,
				},
			});
		}
		if (returned) {
			return new SurrealEncodeError({
				path: 'queries[0]',
				cause: { reason: 'return-before-end', index: 0 },
			});
		}
		if (keyword === 'RETURN') returned = true;
	}
	return undefined;
};

type CallContext = Pick<Call, 'transaction' | 'pipeline' | 'interactive'>;
type Bindings = RequestPart['bindings'];

const success = (value: unknown): SlotAnswer => ({ ok: true, value });

const firstSlot = (part: RequestPart): number =>
	part.offset + (part.slots === part.statement.slots + 2 ? 1 : 0);

const valueSlot = (part: RequestPart): number =>
	firstSlot(part) + part.statement.valueSlot - 1;

const requestContext = (
	{ mode, parts }: Request,
	collected: boolean,
): CallContext => {
	if (mode === 'query' && collected) return {};
	const names = parts.map(({ statement }) => statement.name).join(', ');
	return mode === 'atomic'
		? { transaction: `transaction(${names})` }
		: { pipeline: `pipeline(${names})` };
};

/** Creates the transport used by the scripted client. @internal */
export const scriptedTransport = (
	script: Script,
): {
	readonly transport: Transport;
	readonly calls: ReadonlyArray<Call>;
} => {
	const calls: Array<Call> = [];
	let transactions = 0;

	const entryFor = (name: string, bindings: Bindings): unknown => {
		const entry = script[name];
		return typeof entry === 'function'
			? (entry as (bindings: Bindings) => unknown)(bindings)
			: entry;
	};

	const reply = (
		{ statement: { name }, bindings }: RequestPart,
		context: CallContext,
	): Reply => {
		calls.push({ statement: name, bindings: { ...bindings }, ...context });
		if (!Object.hasOwn(script, name)) {
			return failure(`the scripted client has no reply for \`${name}\``);
		}
		const value = entryFor(name, bindings);
		return isReply(value) ? value : result(value);
	};

	const dispatch = async (
		request: Request,
		signal: Signal,
		collected: boolean,
		interactive?: string,
	): Promise<ReadonlyArray<SlotAnswer>> => {
		signal.throwIfAborted();
		const context =
			interactive === undefined
				? requestContext(request, collected)
				: { interactive };
		const whole =
			collected ||
			(request.mode === 'atomic' && interactive === undefined);
		if (request.mode === 'atomic' && interactive === undefined) {
			const refused = sdkRefusal(request.sql);
			if (refused !== undefined) throw refused;
		}
		const size = request.parts.reduce(
			(size, part) => Math.max(size, part.offset + part.slots),
			0,
		);
		const slots = Array.from({ length: size }, () => success(undefined));
		for (const part of request.parts) {
			try {
				const answer = reply(part, context);
				const error = rejection(answer);
				if (error !== undefined) throw error;
				slots[valueSlot(part)] = success(
					answer[ReplyTypeId] === 'result' ? answer.value : undefined,
				);
			} catch (error) {
				if (whole) throw error;
				slots[firstSlot(part)] = { ok: false, error };
			}
		}
		return slots;
	};

	const lifecycle = async (
		operation: NonNullable<Call['operation']>,
		context: CallContext,
		statement: string = operation,
	): Promise<void> => {
		calls.push({ statement, bindings: {}, operation, ...context });
		if (!Object.hasOwn(script, operation)) return;
		const answer = await entryFor(operation, {});
		if (isReply(answer)) {
			const error = rejection(answer);
			if (error !== undefined) throw error;
		}
	};

	const transport: Transport = {
		collect: async (request, signal) => {
			const slots = await dispatch(request, signal, true);
			return slots.map((slot) => {
				if (!slot.ok) throw slot.error;
				return slot.value;
			});
		},
		send: (request, signal) => dispatch(request, signal, false),
		stream: async function* (request, signal) {
			for (const part of request.parts) {
				signal.throwIfAborted();
				const answer = reply(part, {});
				const error = rejection(answer);
				if (error instanceof UnsupportedCapability) throw error;
				if (error !== undefined) {
					yield { kind: 'error', slot: firstSlot(part), error };
					continue;
				}
				for (
					let slot = part.offset;
					slot < part.offset + part.slots;
					slot++
				) {
					if (
						slot === valueSlot(part) &&
						answer[ReplyTypeId] === 'result'
					) {
						if (Array.isArray(answer.value)) {
							for (const value of answer.value) {
								signal.throwIfAborted();
								yield { kind: 'row', slot, value };
							}
						} else {
							yield { kind: 'value', slot, value: answer.value };
						}
					} else {
						yield { kind: 'value', slot, value: undefined };
					}
					yield { kind: 'done', slot };
				}
			}
		},
		begin: async (signal) => {
			signal.throwIfAborted();
			const interactive = `transaction ${++transactions}`;
			await lifecycle('begin', { interactive });
			return {
				send: (request, signal) =>
					dispatch(request, signal, false, interactive),
				commit: () => lifecycle('commit', { interactive }),
				cancel: () => lifecycle('cancel', { interactive }),
			};
		},
		live: async (request, signal) => {
			signal.throwIfAborted();
			const [part] = request.parts;
			if (part === undefined)
				throw new Error('the scripted live query has no statement');
			const answer = reply(part, {});
			const error = rejection(answer);
			if (error !== undefined) throw error;
			if (answer[ReplyTypeId] !== 'events') {
				throw new Error(
					`the scripted client needs events for \`${part.statement.name}\``,
				);
			}
			let killed = false;
			return {
				messages: (async function* () {
					for (const message of answer.messages) {
						if (killed) return;
						yield message;
					}
				})(),
				kill: async () => {
					killed = true;
					await lifecycle('kill', {}, part.statement.name);
				},
			};
		},
	};
	return { transport, calls };
};

/**
 * A client that answers each statement by its name from the script, and
 * records every request in calls. A missing reply is a request failure.
 */
export const fake = (script: Script): FakeClient => {
	const { transport, calls } = scriptedTransport(script);
	return Object.assign(makeWith(transport), { calls });
};

/** Provides {@link SurrealClient} as a scripted client. */
export const fakeLayer = (script: Script): Layer.Layer<SurrealClient> =>
	Layer.succeed(SurrealClient, fake(script));
