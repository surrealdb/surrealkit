import {
	Cause,
	type Context,
	Deferred,
	Duration,
	Effect,
	Exit,
	Fiber,
	Option,
	type Schedule,
	Scope,
	Stream,
} from 'effect';
import {
	BoundQuery,
	Capability,
	LiveQueryId,
	type QueryChunk,
	Surreal,
	Duration as SurrealDuration,
	Uuid,
} from 'surrealdb';

import type { CallOptions } from 'surrealdb/promise';

import type { AnyStatement } from '../../statement/statement.js';
import type { RunOptions } from '../client.js';
import { LiveRegistrationError, UnsupportedCapability } from './classify.js';

/** The abort signal a request takes, as the SDK names it. */
export type Signal = NonNullable<CallOptions['signal']>;

/** One statement of a request: its original bindings and the names they were sent under. */
export interface RequestPart {
	readonly statement: AnyStatement;
	readonly bindings: Readonly<Record<string, unknown>>;
	readonly sent: Readonly<Record<string, string>>;
	/** Index of the first slot in the answer, and the number of slots this part occupies. */
	readonly offset: number;
	readonly slots: number;
}

export interface Request {
	readonly mode: 'query' | 'atomic';
	/** Bulk owns replay and disables SDK-level retries on its collected writes. */
	readonly sdkRetry?: false;
	readonly sql: string;
	readonly bindings: Readonly<Record<string, unknown>>;
	readonly parts: ReadonlyArray<RequestPart>;
}

export type SlotAnswer =
	| {
			readonly ok: true;
			readonly value: unknown;
			readonly server?: Duration.Duration;
	  }
	| {
			readonly ok: false;
			readonly error: unknown;
			readonly server?: Duration.Duration;
	  };

export interface TransactionHandle {
	readonly send: (
		request: Request,
		signal: Signal,
	) => PromiseLike<ReadonlyArray<SlotAnswer>>;
	readonly commit: () => PromiseLike<void>;
	readonly cancel: () => PromiseLike<void>;
}

interface LiveMessage {
	readonly action:
		| 'CREATE'
		| 'UPDATE'
		| 'DELETE'
		| 'KILLED'
		| 'GAP'
		| 'OVERFLOW';
	readonly id?: unknown;
	readonly value?: unknown;
}

export interface LiveHandle {
	readonly messages: AsyncIterable<LiveMessage>;
	readonly kill: () => PromiseLike<void>;
}

export type WatchConnectionEvent =
	| 'connected'
	| 'reconnecting'
	| 'disconnected'
	| 'session-closed'
	| 'identity-changed'
	| 'authentication';

export type StreamFrame =
	| {
			readonly kind: 'rows';
			readonly slot: number;
			readonly values: ReadonlyArray<unknown>;
	  }
	| {
			readonly kind: 'row' | 'value';
			readonly slot: number;
			readonly value: unknown;
	  }
	| {
			readonly kind: 'done';
			readonly slot: number;
			readonly server?: Duration.Duration;
	  }
	| {
			readonly kind: 'error';
			readonly slot: number;
			readonly error: unknown;
			readonly server?: Duration.Duration;
	  };

export interface Transport {
	/** The existing collector, which preserves SDK query retry and failure selection. */
	readonly collect: (
		request: Request,
		signal: Signal,
	) => PromiseLike<unknown>;
	readonly send: (
		request: Request,
		signal: Signal,
	) => PromiseLike<ReadonlyArray<SlotAnswer>>;
	/** The value slot arrives row by row, with other slots arriving as whole values. */
	readonly stream: (
		request: Request,
		signal: Signal,
		/** Only an opting-in reader understands batches of undecoded rows. */
		batchRows?: boolean,
	) => AsyncIterable<StreamFrame>;
	/** Absent when the connection cannot do it. */
	readonly begin?: (signal: Signal) => PromiseLike<TransactionHandle>;
	readonly live?: (
		request: Request,
		signal: Signal,
		/** Aborted only if the connection which could own the UUID is gone. */
		connectionSignal?: Signal,
	) => PromiseLike<LiveHandle>;
	/** Subscribe to lifecycle events and synchronously report the current state. */
	readonly watch?: (
		notify: (event: WatchConnectionEvent) => void,
	) => () => void;
	/** Verify that a separately supplied event source actually owns this session. */
	readonly verifyWatchOwner?: () => PromiseLike<boolean>;
	/**
	 * Whether the session is still open. Closing a session publishes no
	 * lifecycle event, so a watch asks before each read and on its timer.
	 */
	readonly isWatchSessionValid?: () => boolean | PromiseLike<boolean>;
}

/**
 * Runs an Effect of the SDK on one connection and session: a Promise
 * client's or session's `runEffect`, or the context of the Effect API. The
 * Promise rejects with the Effect's failure; aborting `signal` interrupts it.
 */
export type Runner = <A, E>(
	effect: Effect.Effect<A, E, Surreal>,
	signal: Signal | undefined,
) => Promise<A>;

/** What runs a Promise client's or session's Effects: its `runEffect`. */
export interface EffectRunner {
	readonly runEffect: <A, E>(
		program: Effect.Effect<A, E, Surreal>,
		options?: { readonly signal?: Signal | undefined },
	) => PromiseLike<A>;
}

/** A Runner over a Promise client or session of `surrealdb/promise`. */
export const promiseRunner =
	(db: EffectRunner): Runner =>
	(effect, signal) =>
		Promise.resolve(
			db.runEffect(effect, signal === undefined ? undefined : { signal }),
		);

/** A Runner over the context an Effect of the SDK's Effect API runs in. */
export const contextRunner =
	(context: Context.Context<Surreal>): Runner =>
	(effect, signal) =>
		Effect.runPromiseExitWith(context)(
			effect,
			signal === undefined ? undefined : { signal },
		).then((exit) => {
			if (Exit.isSuccess(exit)) return exit.value;
			throw Cause.squash(exit.cause);
		});

const sdkDuration = (value: SurrealDuration): Duration.Duration => {
	const [seconds = 0n, nanos = 0n] = value.toCompact();
	return Duration.nanos(seconds * 1_000_000_000n + nanos);
};

interface Answer {
	readonly ok: boolean;
	readonly value?: unknown;
	readonly error?: unknown;
	readonly stats?: { readonly duration: SurrealDuration };
}

const answerSlots = (
	answers: ReadonlyArray<Answer>,
): ReadonlyArray<SlotAnswer> =>
	answers.map((answer) => {
		const timing =
			answer.stats === undefined
				? {}
				: { server: sdkDuration(answer.stats.duration) };
		return answer.ok
			? { ok: true, value: answer.value, ...timing }
			: { ok: false, error: answer.error, ...timing };
	});

const bound = (request: Request) =>
	new BoundQuery(request.sql, { ...request.bindings });

/** An interactive transaction's handle, and the context its calls need. */
interface Opened {
	readonly context: Context.Context<never>;
	readonly tx: {
		readonly queryAnswers: (
			query: BoundQuery,
		) => Effect.Effect<ReadonlyArray<Answer>, unknown, never>;
	};
}

/** What stops a watch: an abort controller, from the platform. */
const newController = (): { readonly signal: Signal; abort(): void } =>
	new (
		globalThis as unknown as {
			readonly AbortController: new () => {
				readonly signal: Signal;
				abort(): void;
			};
		}
	).AbortController();

/** Why a transaction the caller cancels ends its body. */
class Cancelled {
	readonly _tag = 'Cancelled';
}

/**
 * The transport over the SDK's `Surreal` service. Every call is an Effect
 * that `run` runs on the caller's connection and session.
 */
export const sdkTransport = (source: Runner | EffectRunner): Transport => {
	const run = typeof source === 'function' ? source : promiseRunner(source);
	// One request, encoded once and sent again as it is on a retry. Separate
	// requests may reuse a bindings object with different SQL.
	const requests = new WeakMap<Request, BoundQuery>();
	const boundOf = (request: Request) => {
		let query = requests.get(request);
		if (query === undefined) {
			query = bound(request);
			requests.set(request, query);
		}
		return query;
	};
	const collectAtomic = (request: Request, signal: Signal) => {
		const once = boundOf(request);
		return run(
			Effect.flatMap(Effect.service(Surreal), (db) =>
				db.transaction([once]),
			),
			signal,
		);
	};
	const answers = (request: Request, signal: Signal) => {
		const once = boundOf(request);
		return run(
			Effect.flatMap(Effect.service(Surreal), (db) =>
				db.queryAnswers(once),
			),
			signal,
		);
	};
	const collect = (request: Request, signal: Signal | undefined) => {
		const once = boundOf(request);
		return run(
			Effect.flatMap(Effect.service(Surreal), (db) => db.query(once)),
			signal,
		);
	};
	return {
		watch: (notify) => {
			// The connection's status, and who the session is: a change of its
			// namespace, database or tokens after the first is another identity,
			// and tokens taken away are its authentication lost.
			const controller = newController();
			const events = Effect.flatMap(Effect.service(Surreal), (db) =>
				Stream.runForEach(
					Stream.mergeAll(
						[
							Stream.map(
								Stream.filter(
									db.status.changes,
									(status) => status !== 'connecting',
								),
								(status): WatchConnectionEvent =>
									status === 'connected'
										? 'connected'
										: status === 'reconnecting'
											? 'reconnecting'
											: 'disconnected',
							),
							Stream.map(
								Stream.drop(db.using.changes, 1),
								(): WatchConnectionEvent => 'identity-changed',
							),
							Stream.map(
								Stream.drop(db.tokens.changes, 1),
								(tokens): WatchConnectionEvent =>
									tokens === undefined
										? 'authentication'
										: 'identity-changed',
							),
						],
						{ concurrency: 'unbounded' },
					),
					(event) => Effect.sync(() => notify(event)),
				),
			);
			run(events, controller.signal).then(
				() => notify('session-closed'),
				() => {
					if (!controller.signal.aborted) notify('disconnected');
				},
			);
			return () => controller.abort();
		},
		// The session's own flag: a closed session refuses its calls and
		// publishes nothing. A client that cannot run the check any more
		// answers open, and the read that follows fails as it is.
		isWatchSessionValid: () =>
			run(
				Effect.flatMap(Effect.service(Surreal), (db) => db.closed),
				undefined,
			).then(
				(closed) => !closed,
				() => true,
			),
		collect: (request, signal) =>
			request.mode === 'atomic'
				? collectAtomic(request, signal)
				: collect(request, signal),
		send: async (request, signal) => {
			if (request.mode === 'atomic') {
				const values = await collectAtomic(request, signal);
				return values.map((value) => ({ ok: true, value }));
			}
			return answerSlots(await answers(request, signal));
		},
		begin: async (signal) => {
			signal.throwIfAborted();
			// The SDK's interactive transaction is a scoped body: it runs in a
			// fiber of its own until the caller commits or cancels it, and each
			// request runs in the body's context, which holds the lease.
			let resolveOpened!: (value: Opened) => void;
			let rejectOpened!: (error: unknown) => void;
			const openedPromise = new Promise<Opened>((resolve, reject) => {
				resolveOpened = resolve;
				rejectOpened = reject;
			});
			const opened = {
				promise: openedPromise,
				resolve: resolveOpened,
				reject: rejectOpened,
			};
			const end = Deferred.makeUnsafe<'commit' | 'cancel'>();
			const outcome = run(
				Effect.flatMap(Effect.service(Surreal), (db) =>
					Effect.flatMap(
						Effect.serviceOption(Capability.Transactions),
						(capability) =>
							Option.isNone(capability)
								? Effect.die(
										new UnsupportedCapability(
											'transactions',
										),
									)
								: db
										.withTransaction((tx) =>
											Effect.gen(function* () {
												const context =
													yield* Effect.context<never>();
												opened.resolve({
													context,
													tx: tx as never,
												});
												const how =
													yield* Deferred.await(end);
												if (how === 'cancel')
													return yield* Effect.fail(
														new Cancelled(),
													);
											}),
										)
										.pipe(
											Effect.provideService(
												Capability.Transactions,
												capability.value,
											),
										),
					),
				),
				undefined,
			);
			void outcome.catch((error) => opened.reject(error));
			const { context, tx } = await opened.promise;
			const finish = async (how: 'commit' | 'cancel') => {
				Deferred.doneUnsafe(end, Exit.succeed(how));
				try {
					await outcome;
				} catch (error) {
					if (!(error instanceof Cancelled)) throw error;
				}
			};
			return {
				send: async (request: Request, signal: Signal) =>
					answerSlots(
						await Effect.runPromiseWith(context)(
							tx.queryAnswers(bound(request)),
							{ signal },
						),
					),
				commit: () => finish('commit'),
				cancel: () => finish('cancel'),
			};
		},
		live: async (request, signal, connectionSignal) => {
			signal.throwIfAborted();
			// Wait for the query ID even if the scope ends during registration.
			// The owner can then kill the exact query before releasing the connection.
			const ids = await collect(
				{ ...request, mode: 'query' },
				connectionSignal,
			);
			const [id] = ids;
			if (ids.length !== 1 || !(id instanceof Uuid))
				throw new LiveRegistrationError('missing-id');
			const scope = Scope.makeUnsafe();
			const killById = () =>
				run(
					Effect.flatMap(Effect.service(Surreal), (db) =>
						db.query(new BoundQuery('KILL $id;', { id })),
					),
					connectionSignal,
				).then(() => undefined);
			try {
				const handle = await run(
					Effect.flatMap(Effect.service(Surreal), (db) =>
						Effect.flatMap(
							Effect.serviceOption(Capability.Live),
							(capability) =>
								Option.isNone(capability)
									? Effect.die(
											new UnsupportedCapability('live'),
										)
									: db
											.liveOf(LiveQueryId(id.toString()))
											.pipe(
												Effect.provideService(
													Capability.Live,
													capability.value,
												),
												Scope.provide(scope),
											),
						),
					),
					connectionSignal,
				);
				signal.throwIfAborted();
				const queue: LiveMessage[] = [];
				let wake: (() => void) | undefined;
				let done = false;
				const reader = Effect.runFork(
					Stream.runForEach(handle.events, (event) =>
						Effect.sync(() => {
							if (event.action === 'GAP') {
								// liveOf never restarts. Preserve a gap explicitly if a
								// future source reports it after the buffered prefix.
								queue.push({ action: 'GAP' });
							} else
								queue.push({
									action: event.action,
									id: event.id,
									value: event.value,
								});
							wake?.();
						}),
					).pipe(
						// Surface overflow after events the SDK already delivered.
						// A reader must not infer continuity from a normal end.
						Effect.onExit((exit) =>
							Effect.sync(() => {
								const failure = Exit.isFailure(exit)
									? Cause.findErrorOption(exit.cause)
									: Option.none();
								if (
									Option.isSome(failure) &&
									failure.value.reason === 'overflow'
								) {
									queue.push({ action: 'OVERFLOW' });
								} else if (
									Exit.isSuccess(exit) ||
									(Option.isSome(failure) &&
										failure.value.reason === 'killed')
								)
									queue.push({ action: 'KILLED' });
								done = true;
								wake?.();
							}),
						),
					),
				);
				let killed: Promise<void> | undefined;
				const kill = () => {
					killed ??= Effect.runPromise(
						Effect.andThen(
							Fiber.interrupt(reader),
							Scope.close(scope, Exit.void),
						),
					);
					return killed;
				};
				return {
					messages: (async function* () {
						for (;;) {
							const next = queue.shift();
							if (next !== undefined) {
								yield next;
								if (next.action === 'KILLED') return;
								continue;
							}
							if (done) return;
							await new Promise<void>((resolve) => {
								wake = resolve;
							});
							wake = undefined;
						}
					})(),
					kill,
				};
			} catch (error) {
				await Effect.runPromise(Scope.close(scope, Exit.void));
				if (connectionSignal?.aborted) throw error;
				await killById().catch(() => {
					throw new LiveRegistrationError(
						'cleanup-unconfirmed',
						error,
					);
				});
				throw error;
			}
		},
		stream: async function* (request, signal, batchRows = false) {
			// The value slot arrives row by row as the server sends its rows,
			// where the connection streams; otherwise from the whole answer.
			const part = request.parts[0];
			const valueSlot =
				part === undefined
					? -1
					: part.offset + part.statement.valueSlot - 1;
			const queue: Array<StreamFrame> = [];
			// Rows of a slot other than the value slot, which is one value.
			const held = new Map<number, Array<unknown>>();
			let wake: (() => void) | undefined;
			let resume: (() => void) | undefined;
			let received = false;
			let ended: { readonly error?: unknown } | undefined;
			let buffered = false;
			const timingOf = (time: string | undefined) => {
				if (time === undefined) return {};
				try {
					return { server: sdkDuration(new SurrealDuration(time)) };
				} catch {
					return {};
				}
			};
			const framesOf = (chunk: QueryChunk): Array<StreamFrame> => {
				const slot = chunk.statement;
				switch (chunk.kind) {
					case 'rows':
						if (slot === valueSlot)
							return [{ kind: 'rows', slot, values: chunk.rows }];
						held.set(slot, [
							...(held.get(slot) ?? []),
							...chunk.rows,
						]);
						return [];
					case 'single': {
						const done = {
							kind: 'done',
							slot,
							...timingOf(chunk.time),
						} as const;
						if (slot === valueSlot && Array.isArray(chunk.value))
							return [
								{ kind: 'rows', slot, values: chunk.value },
								done,
							];
						return [
							{ kind: 'value', slot, value: chunk.value },
							done,
						];
					}
					case 'finished': {
						const done = {
							kind: 'done',
							slot,
							...timingOf(chunk.time),
						} as const;
						if (slot === valueSlot) return [done];
						const value = held.get(slot) ?? [];
						held.delete(slot);
						return [{ kind: 'value', slot, value }, done];
					}
					case 'failed':
						return [{ kind: 'error', slot, error: chunk.error }];
				}
			};
			const once = boundOf(request);
			// The request ends with the caller's signal, or when the reader
			// leaves before its end.
			const controller = newController();
			const stop = () => controller.abort();
			if (signal.aborted) stop();
			else signal.addEventListener('abort', stop, { once: true });
			run(
				Effect.flatMap(Effect.service(Surreal), (db) =>
					Effect.flatMap(
						Effect.serviceOption(Capability.Streaming),
						(capability) =>
							Option.isNone(capability)
								? Effect.succeed(false)
								: Stream.runForEach(
										db.queryStream(once),
										(chunk) =>
											Effect.callback<void>((resumed) => {
												received = true;
												queue.push(...framesOf(chunk));
												wake?.();
												// Read the next chunk once the reader has taken these.
												if (queue.length === 0)
													return resumed(Effect.void);
												resume = () =>
													resumed(Effect.void);
											}),
									).pipe(
										Effect.provideService(
											Capability.Streaming,
											capability.value,
										),
										Effect.as(true),
									),
					),
				),
				controller.signal,
			).then(
				(streamed) => {
					buffered = !streamed;
					ended = {};
					wake?.();
				},
				(error: unknown) => {
					// A connection that refused to stream before the first chunk
					// answers the request whole.
					buffered =
						!received &&
						(error as { readonly _tag?: unknown } | null)?._tag ===
							'SurrealUnsupportedFeatureError';
					ended = buffered ? {} : { error };
					wake?.();
				},
			);
			try {
				for (;;) {
					const next = queue.shift();
					if (next !== undefined) {
						// Resume only on a new pull. A rows frame may still have
						// unread values when the caller receives it.
						if (next.kind === 'rows' && !batchRows) {
							for (const value of next.values)
								yield { kind: 'row', slot: next.slot, value };
						} else yield next;
						if (queue.length === 0) {
							const go = resume;
							resume = undefined;
							go?.();
						}
						continue;
					}
					if (ended !== undefined) {
						if ('error' in ended) throw ended.error;
						break;
					}
					await new Promise<void>((resolve) => {
						wake = resolve;
					});
					wake = undefined;
				}
			} finally {
				signal.removeEventListener('abort', stop);
				if (ended === undefined) stop();
			}
			if (!buffered) return;
			const slots = await answers(request, signal);
			for (const [slot, answer] of slots.entries()) {
				const timing =
					answer.stats === undefined
						? {}
						: { server: sdkDuration(answer.stats.duration) };
				if (!answer.ok) {
					yield {
						kind: 'error',
						slot,
						error: answer.error,
						...timing,
					};
					continue;
				}
				if (slot === valueSlot && Array.isArray(answer.value)) {
					if (batchRows)
						yield { kind: 'rows', slot, values: answer.value };
					else
						for (const value of answer.value)
							yield { kind: 'row', slot, value };
				} else {
					yield { kind: 'value', slot, value: answer.value };
				}
				yield { kind: 'done', slot, ...timing };
			}
		},
	};
};

/**
 * Sends a request, again while it conflicts and `retry` allows. Each send
 * is the same request; `sent` counts them.
 */
export const sending = <A, E extends { readonly _tag: string }>(
	send: Effect.Effect<A, E>,
	options: RunOptions | undefined,
	eligible: (error: E) => boolean = (error) =>
		error._tag === 'StatementConflict',
): Effect.Effect<A, E> =>
	options?.retry === undefined
		? send
		: send.pipe(
				Effect.retry({
					schedule: options.retry as unknown as Schedule.Schedule<
						unknown,
						E
					>,
					while: eligible,
				}),
			);
