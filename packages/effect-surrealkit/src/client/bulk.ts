import {
	Cause,
	Duration,
	Effect,
	Exit,
	Pull,
	type Schedule,
	type Scope,
	Stream,
} from 'effect';

import {
	BoundQuery,
	type Capability,
	deliveryOf,
	HttpQueryBudget,
	isSurrealError,
	type Surreal,
} from 'surrealdb';
import type { ElementOf } from '../statement/expr.js';
import type {
	AnyStatement,
	Codec,
	Input,
	Params,
	Statement,
} from '../statement/statement.js';
import type { Client } from './client.js';
import {
	BulkWriteError,
	StatementConflict,
	type StatementError,
	StatementRequestError,
	StatementScopeError,
	StatementUnsupported,
	TransactionOutcomeUnknown,
} from './errors.js';
import { makeWithTransaction, type TransactionClient } from './interactive.js';
import {
	classify,
	firstFailure,
	isDefiniteRejection,
} from './internal/classify.js';
import {
	changesOf,
	countOf,
	decode,
	decodeOutcome,
} from './internal/decode.js';
import { checkValues, encode } from './internal/encode.js';
import { joinWith } from './internal/join.js';
import { withClientSpan } from './internal/span.js';
import { recording } from './internal/trace.js';
import {
	type SlotAnswer,
	sending,
	type TransactionHandle,
	type Transport,
} from './internal/transport.js';

/** The names of the bindings whose decoded values are lists. */
export type ListBindingsOf<P extends Params> = {
	[K in keyof P]-?: [P[K]['Type']] extends [never]
		? never
		: [P[K]['Type']] extends [ReadonlyArray<unknown>]
			? K
			: never;
}[keyof P] &
	string;

export type BulkInput<
	P extends Params,
	K extends ListBindingsOf<P>,
	E,
	R,
> = Omit<Input<P>, K> & {
	readonly [Key in K]:
		| Iterable<ElementOf<P[Key]['Type']>>
		| Stream.Stream<ElementOf<P[Key]['Type']>, E, R>;
};

export interface BulkProgress {
	/** Chunks finished so far. */
	readonly chunks: number;
	/** Rows finished so far. */
	readonly rows: number;
	/** Total row count when the collection exposes its size. */
	readonly total: number | undefined;
}

/** A disjoint accounting of non-atomic input rows. Unknown totals stay unknown. */
export interface BulkOutcome {
	readonly rowsCommitted: number;
	readonly chunksCommitted: number;
	readonly rowsFailed: number;
	readonly rowsUncertain: number;
	readonly rowsUnsent: number | undefined;
	readonly interrupted: boolean;
}

const unsent = (cause: unknown) =>
	cause instanceof StatementScopeError ||
	(isSurrealError(cause) && deliveryOf(cause) === 'never-sent');

class Accounting {
	committed = 0;
	chunks = 0;
	failed = 0;
	uncertain = 0;

	start(rows: number) {
		this.failed = 0;
		this.uncertain = rows;
	}
	acknowledge() {
		this.committed += this.uncertain;
		this.chunks++;
		this.uncertain = 0;
	}
	reject(cause: unknown) {
		if (unsent(cause)) this.uncertain = 0;
		else if (definiteRejection(cause)) {
			this.failed = this.uncertain;
			this.uncertain = 0;
		}
	}
	view(total: number | undefined, interrupted = false): BulkOutcome {
		return {
			rowsCommitted: this.committed,
			chunksCommitted: this.chunks,
			rowsFailed: this.failed,
			rowsUncertain: this.uncertain,
			rowsUnsent:
				total === undefined
					? undefined
					: total - this.committed - this.failed - this.uncertain,
			interrupted,
		};
	}
}

export interface BulkOptions<K extends string, Row, E = never, R = never> {
	/** The list binding that holds the rows. */
	readonly over: K;
	/** Rows per request. A positive integer; defaults to 500. */
	readonly chunk?: number;
	/** Non-atomic root only. After preflight, runs once on success, failure or interruption. */
	readonly onOutcome?: (
		outcome: BulkOutcome,
	) => Effect.Effect<void, never, R>;
	/** Commit all chunks together (default) or each chunk separately. */
	readonly atomic?: boolean;
	/** Called with the original rows before sending each chunk. Its failure stops the write. */
	readonly beforeChunk?: (chunk: {
		readonly index: number;
		readonly rows: ReadonlyArray<Row>;
	}) => Effect.Effect<void, E, R>;
	/** Called once each chunk is acknowledged. */
	readonly onProgress?: (
		progress: BulkProgress,
	) => Effect.Effect<void, never, R>;
	/** Retry the whole atomic write or the conflicting non-atomic chunk. */
	readonly retry?: Schedule.Schedule<unknown, StatementConflict>;
	readonly unsafeSkipValueCheck?: boolean;
}

/** Capture the declared fields once, including prototype accessors.
 * Methods still belong to the supplied options instance. */
const captureOptions = <K extends string, Row, E, R>(
	settings: BulkOptions<K, Row, E, R>,
): BulkOptions<K, Row, E, R> => {
	const {
		over,
		chunk,
		atomic,
		retry,
		unsafeSkipValueCheck,
		beforeChunk,
		onProgress,
		onOutcome,
	} = settings;
	return {
		over,
		...(chunk !== undefined && { chunk }),
		...(atomic !== undefined && { atomic }),
		...(retry !== undefined && { retry }),
		...(unsafeSkipValueCheck !== undefined && { unsafeSkipValueCheck }),
		...(beforeChunk && { beforeChunk: beforeChunk.bind(settings) }),
		...(onProgress && { onProgress: onProgress.bind(settings) }),
		...(onOutcome && { onOutcome: onOutcome.bind(settings) }),
	};
};

export interface BulkSummary<A> {
	readonly rows: number;
	readonly chunks: number;
	/** The decoded result of each chunk, in order. */
	readonly results: ReadonlyArray<A>;
}

export interface HttpBulkLimits {
	/** Inclusive ceiling on the complete encoded HTTP query RPC body. */
	readonly maxRequestBytes: number;
	/** Required for unsized atomic input. */
	readonly maxAtomicRows?: number;
}
type RootSender = {
	readonly transport: Pick<Transport, 'begin' | 'collect'>;
	readonly limits?: HttpBulkLimits;
};
type ScopedSender = {
	readonly transaction: Pick<TransactionHandle, 'send'>;
	readonly conflicts: WeakSet<StatementConflict> | undefined;
};
type BulkSender = RootSender | ScopedSender;
type BulkFailure<E> =
	| StatementError<string, string>
	| BulkWriteError<string, string>
	| StatementUnsupported
	| TransactionOutcomeUnknown
	| E;

type Rows<Row> = readonly [Row, ...ReadonlyArray<Row>];
type Next<Row, E> = Effect.Effect<Rows<Row> | undefined, E>;

interface Job<Row, E, R> {
	readonly statement: AnyStatement;
	readonly input: Readonly<Record<string, unknown>>;
	readonly accounting: Accounting | undefined;
	readonly cap: number | undefined;
	readonly options: BulkOptions<string, Row, E, R>;
	readonly total: number | undefined;
}

/** User and producer failures must not borrow the database's conflict retry policy. */
class SourceFailure<E> {
	constructor(readonly error: E) {}
}

const streamChunks = <Row, E, R>(
	source: Stream.Stream<Row, E, R>,
	size: number,
): Effect.Effect<Next<Row, E>, never, R | Scope.Scope> =>
	Effect.map(Stream.toPull(Stream.grouped(source, size)), (pull) =>
		pull.pipe(
			Effect.map(([chunk]) => chunk),
			Pull.catchDone(() => Effect.succeed(undefined)),
		),
	);

type SizeError = StatementScopeError | BulkWriteError<string, string>;

const iterableChunks = <Row, E, R>(
	source: Iterable<Row>,
	size: number,
	{ total, cap, statement, accounting }: Job<Row, E, R>,
): Effect.Effect<Next<Row, SizeError>, never, Scope.Scope> =>
	Effect.gen(function* () {
		let done = false;
		// A reported size is checked as we go. Read at most the first
		// excess element even if a sized collection has an infinite iterator.
		let left = total ?? cap ?? Number.POSITIVE_INFINITY;
		const mismatch = () => {
			const cause = limitError(
				statement.name,
				'bulk input does not match its initial size',
			);
			return Effect.fail(
				accounting === undefined
					? cause
					: new BulkWriteError({
							statement: statement.name,
							chunk: accounting.chunks,
							chunksCommitted: accounting.chunks,
							rowsCommitted: accounting.committed,
							outcome: accounting.view(total),
							cause,
						}),
			);
		};
		const iterator = yield* Effect.acquireRelease(
			Effect.sync(() => source[Symbol.iterator]()),
			(cursor) =>
				Effect.sync(() => {
					if (!done) cursor.return?.();
				}),
		);
		return Effect.suspend((): Next<Row, SizeError> => {
			if (total !== undefined && totalOf(source) !== total)
				return mismatch();
			if (done) return Effect.succeed(undefined);
			const head = iterator.next();
			if (head.done) {
				done = true;
				return total !== undefined && left !== 0
					? mismatch()
					: Effect.succeed(undefined);
			}
			const chunk: [Row, ...Array<Row>] = [head.value];
			const target = Math.min(size, left + 1);
			while (chunk.length < target) {
				const row = iterator.next();
				if (row.done) {
					done = true;
					break;
				}
				chunk.push(row.value);
			}
			left -= chunk.length;
			if (
				total !== undefined &&
				(left < 0 || (done && left !== 0) || totalOf(source) !== total)
			)
				return mismatch();
			return Effect.succeed(chunk);
		});
	});

const totalOf = (
	rows: Iterable<unknown> | Stream.Stream<unknown, unknown, unknown>,
): number | undefined =>
	Array.isArray(rows)
		? rows.length
		: rows instanceof Set || rows instanceof Map
			? rows.size
			: undefined;

const inputWith = (
	input: Readonly<Record<string, unknown>>,
	key: string,
	rows: unknown,
): Readonly<Record<string, unknown>> => ({ ...input, [key]: rows });

/** The engine rejected the request, or the SDK refused it before dispatch. */
const definiteRejection = isDefiniteRejection;

const failureOf = (
	statement: AnyStatement,
	atomic: boolean,
	cause: unknown,
) => {
	if (
		cause instanceof StatementScopeError ||
		cause instanceof StatementConflict ||
		cause instanceof TransactionOutcomeUnknown
	)
		return cause;
	if (!atomic || cause instanceof Error) {
		const classified = classify(statement.name, [statement], cause);
		if (
			!atomic ||
			!(classified instanceof StatementRequestError) ||
			definiteRejection(cause)
		)
			return classified;
	}
	return new TransactionOutcomeUnknown({
		message:
			'The bulk transaction was not acknowledged. Read back the data before retrying.',
		cause,
	});
};

const serverTime = (
	answers: ReadonlyArray<SlotAnswer>,
): Duration.Duration | undefined => {
	let server: Duration.Duration | undefined;
	for (const slot of answers) {
		if (slot.server !== undefined)
			server =
				server === undefined
					? slot.server
					: Duration.sum(server, slot.server);
	}
	return server;
};

const submit = <Row, E, R>(
	sender: BulkSender,
	job: Job<Row, E, R>,
	chunks: ReadonlyArray<Rows<Row>>,
	atomic: boolean,
): Effect.Effect<
	ReadonlyArray<unknown>,
	StatementError<string, string> | TransactionOutcomeUnknown
> => {
	const { statement, input, options } = job;
	const scoped = 'transaction' in sender;
	const label = `bulk(${statement.name})`;
	const writes = scoped ? 'none' : changesOf([statement]);
	return recording('bulk', label, (recorder) =>
		Effect.gen(function* () {
			const request = yield* recorder.encode(
				Effect.gen(function* () {
					const request = yield* joinWith(
						chunks.map((rows) => ({
							statement,
							bindings: encode(
								statement,
								inputWith(input, options.over, rows),
							),
						})),
						{
							mode: atomic ? 'atomic' : 'query',
							refuseTransactional: true,
						},
					);
					for (const part of request.parts) {
						yield* checkValues(
							part.bindings,
							() => statement.name,
							options,
						);
					}
					return {
						...request,
						sdkRetry: false,
					} as const;
				}),
			);
			let observed: StatementConflict | undefined;
			let dispatched = false;
			const sendFailure = (cause: unknown) => {
				dispatched = !unsent(cause);
				job.accounting?.reject(cause);
				const error = failureOf(statement, atomic, cause);
				if (error instanceof StatementConflict && error !== cause) {
					if (scoped) sender.conflicts?.add(error);
					else observed = error;
				}
				return error;
			};
			let raw: unknown;
			let answers: ReadonlyArray<SlotAnswer> | undefined;
			if (scoped) {
				answers = yield* recorder.wait(
					Effect.tryPromise({
						try: (signal) =>
							sender.transaction.send(request, signal),
						catch: sendFailure,
					}),
				);
				const failure = firstFailure(answers);
				if (failure !== undefined) {
					yield* recorder.server(statement.name, serverTime(answers));
					return yield* Effect.fail(sendFailure(failure.error));
				}
				raw = answers.map((slot) => (slot.ok ? slot.value : undefined));
			} else {
				raw = yield* sending(
					recorder.wait(
						Effect.tryPromise({
							try: (signal) => {
								dispatched = true;
								observed = undefined;
								job.accounting?.start(chunks[0]?.length ?? 0);
								return sender.transport.collect(
									request,
									signal,
								);
							},
							catch: sendFailure,
						}),
						sender.limits === undefined
							? undefined
							: () => dispatched,
					),
					options,
					(error) => error === observed,
				);
				// A successful RPC acknowledges the chunk even if the row decoder fails.
				job.accounting?.acknowledge();
			}
			return yield* recorder.decode(
				Effect.gen(function* () {
					const slots = yield* countOf(
						label,
						raw,
						request.parts.reduce(
							(total, part) => total + part.slots,
							0,
						),
						writes,
					);
					const decoded: Array<unknown> = [];
					for (const { offset, slots: size } of request.parts) {
						yield* recorder.server(
							statement.name,
							answers === undefined
								? undefined
								: serverTime(
										answers.slice(offset, offset + size),
									),
						);
						const value = yield* decode(
							statement,
							slots,
							offset,
							writes,
						);
						if (Array.isArray(value))
							yield* recorder.rows(statement.name, value.length);
						decoded.push(value);
					}
					return decoded;
				}).pipe(Effect.mapError(decodeOutcome(label, writes))),
			);
		}),
	).pipe(
		withClientSpan(label, {
			kind: 'client',
			attributes: { 'db.system.name': 'surrealdb' },
		}),
	);
};

const sequential = <Row, E, R>(
	sender: BulkSender,
	job: Job<Row, E, R>,
	first: Rows<Row>,
	next: Next<Row, E>,
) =>
	Effect.gen(function* () {
		const { statement, options, total } = job;
		// A later slot can fail after an earlier slot has written. Commit the
		// entire chunk together before allowing a root request to be replayed.
		const atomic = !('transaction' in sender) && statement.slots > 1;
		const results: Array<unknown> = [];
		let rows = 0;
		for (
			let chunk: Rows<Row> | undefined = first;
			chunk !== undefined;
			chunk = yield* next
		) {
			const index = results.length;
			yield* options.beforeChunk?.({ index, rows: chunk.slice() }) ??
				Effect.void;
			const [result] = yield* submit(sender, job, [chunk], atomic).pipe(
				Effect.mapError((cause) =>
					'transaction' in sender ||
					cause instanceof TransactionOutcomeUnknown
						? cause
						: new BulkWriteError({
								statement: statement.name,
								chunk: index,
								chunksCommitted: index,
								rowsCommitted: rows,
								...(job.accounting && {
									outcome: job.accounting.view(total),
								}),
								cause,
							}),
				),
			);
			results.push(result);
			rows += chunk.length;
			yield* options.onProgress?.({
				chunks: results.length,
				rows,
				total,
			}) ?? Effect.void;
		}
		return { chunks: results.length, rows, results };
	});

const batched = <Row, E, R>(
	sender: RootSender,
	job: Job<Row, E, R>,
	first: Rows<Row>,
	next: Next<Row, E>,
) =>
	Effect.gen(function* () {
		const { options, total } = job;
		const chunks: Array<Rows<Row>> = [];
		let collected = 0;
		for (
			let chunk: Rows<Row> | undefined = first;
			chunk !== undefined;
			chunk = yield* next
		) {
			collected += chunk.length;
			if (job.cap !== undefined && collected > job.cap)
				return yield* Effect.fail(
					limitError(
						job.statement.name,
						'atomic input exceeds maxAtomicRows',
					),
				);
			yield* options.beforeChunk?.({
				index: chunks.length,
				rows: chunk.slice(),
			}) ?? Effect.void;
			chunks.push(chunk);
		}
		const results = yield* submit(sender, job, chunks, true);
		let rows = 0;
		for (const [index, chunk] of chunks.entries()) {
			rows += chunk.length;
			yield* options.onProgress?.({ chunks: index + 1, rows, total }) ??
				Effect.void;
		}
		return { chunks: chunks.length, rows, results };
	});

const fromOneShot = <Row, E>(
	first: Rows<Row>,
	next: Next<Row, E>,
	replay: boolean,
): (() => Stream.Stream<Row, SourceFailure<E>>) => {
	const history = [first];
	let finished = false;
	return () => {
		let index = 0;
		const pull = Effect.suspend(() => {
			const cached = history[index++];
			if (cached !== undefined) return Effect.succeed(cached);
			if (finished) return Cause.done();
			return next.pipe(
				Effect.mapError((error) => new SourceFailure(error)),
				Effect.flatMap((chunk) => {
					if (chunk === undefined) {
						finished = true;
						return Cause.done();
					}
					if (replay) history.push(chunk);
					return Effect.succeed(chunk);
				}),
			);
		});
		return Stream.fromPull(Effect.succeed(pull));
	};
};

const limitError = (statement: string, message: string) =>
	new StatementScopeError({ statement, message });
const validLimit = (value: number | undefined) =>
	value === undefined || (Number.isSafeInteger(value) && value > 0);
export function makeBulk(sender: ScopedSender): TransactionClient['bulk'];
export function makeBulk(sender: RootSender): Client['bulk'];
export function makeBulk(sender: BulkSender): Client['bulk'];
export function makeBulk(sender: BulkSender): Client['bulk'] {
	return <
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
		settings: BulkOptions<K, ElementOf<P[K]['Type']>, E, C>,
	) => {
		type Row = ElementOf<P[K]['Type']>;
		// A lazy source can run user code on the first pull. Capture the
		// transaction policy, binding and hooks before handing it control.
		const options = captureOptions(settings);
		const size = options.chunk ?? 500;
		if (!Number.isInteger(size) || size <= 0) {
			return Effect.die(
				new RangeError('bulk chunk size must be a positive integer'),
			);
		}
		if (statement.transactional) {
			return Effect.fail(
				new StatementScopeError({
					statement: statement.name,
					message:
						'bulk cannot run a statement with its own BEGIN, COMMIT or CANCEL',
				}),
			);
		}
		return Effect.suspend(() => {
			const source = input[options.over];
			const rootAtomic =
				!('transaction' in sender) && options.atomic !== false;
			const partial =
				!('transaction' in sender) && options.atomic === false;
			const total = totalOf(source);
			const limits = 'transaction' in sender ? undefined : sender.limits;
			const limit = limits?.maxAtomicRows;
			const bytes = limits?.maxRequestBytes;
			const invalid = (message: string) =>
				Effect.fail(limitError(statement.name, message));
			if (
				total !== undefined &&
				(!Number.isSafeInteger(total) || total < 0)
			)
				return invalid(
					'bulk input size must be a nonnegative safe integer',
				);
			if (!validLimit(bytes) || !validLimit(limit))
				return invalid('bulk limits must be positive safe integers');
			if (options.onOutcome && !partial)
				return invalid('onOutcome requires a non-atomic root write');
			if (limit !== undefined && (!rootAtomic || bytes === undefined))
				return invalid(
					'maxAtomicRows requires byte-bounded root atomic HTTP',
				);
			if (limits && bytes === undefined)
				return invalid('maxRequestBytes is required');
			if ('maxRequestBytes' in settings || 'maxAtomicRows' in settings)
				return invalid('Use httpBulk for encoded limits');
			if (bytes !== undefined) {
				if (rootAtomic && total === undefined && limit === undefined)
					return invalid(
						'maxAtomicRows is required for an unsized atomic input',
					);
				if (limit !== undefined && total !== undefined && total > limit)
					return invalid('atomic input exceeds maxAtomicRows');
			}
			const accounting = partial ? new Accounting() : undefined;
			// Bound even a sized input that grows while callbacks run.
			const cap =
				rootAtomic && bytes !== undefined
					? (limit ?? total)
					: undefined;
			const write = Effect.scoped(
				Effect.gen(function* () {
					const job = {
						statement,
						input,
						options,
						cap,
						total,
						accounting,
					};
					const next: Next<Row, E | SizeError> = Stream.isStream(
						source,
					)
						? yield* streamChunks(
								(cap === undefined
									? source
									: Stream.take(
											source,
											cap + 1,
										)) as Stream.Stream<Row, E, C>,
								size,
							)
						: yield* iterableChunks(source, size, job);
					const first = yield* next;
					if (first === undefined)
						return { chunks: 0, rows: 0, results: [] };
					if ('transaction' in sender || partial) {
						return yield* sequential(sender, job, first, next);
					}
					if (
						bytes !== undefined ||
						sender.transport.begin === undefined
					) {
						return yield* batched(sender, job, first, next);
					}
					type InputFailure = SourceFailure<E | SizeError>;
					const replay = fromOneShot(
						first,
						next,
						options.retry !== undefined,
					);
					let bodyStarted = false;
					const before = options.beforeChunk;
					const progress = options.onProgress;
					const scoped = makeWithTransaction(sender.transport)(
						(tx) => {
							bodyStarted = true;
							return tx.bulk<P, R, T, K, InputFailure, C, U>(
								statement,
								inputWith(
									input,
									options.over,
									replay(),
								) as BulkInput<P, K, InputFailure, C>,
								{
									over: options.over,
									chunk: size,
									...(options.unsafeSkipValueCheck !==
										undefined && {
										unsafeSkipValueCheck:
											options.unsafeSkipValueCheck,
									}),
									...(before !== undefined && {
										beforeChunk: (chunk) =>
											before(chunk).pipe(
												Effect.mapError(
													(error) =>
														new SourceFailure(
															error,
														),
												),
											),
									}),
									...(progress !== undefined && {
										onProgress: (value) =>
											progress({ ...value, total }),
									}),
								},
							);
						},
						options.retry === undefined
							? undefined
							: { retry: options.retry },
					);
					return yield* scoped.pipe(
						Effect.catch(
							(
								error,
							): Effect.Effect<
								BulkSummary<unknown>,
								BulkFailure<E>,
								C
							> => {
								if (error instanceof SourceFailure)
									return Effect.fail(error.error);
								if (
									!bodyStarted &&
									error instanceof StatementUnsupported
								)
									return batched(sender, job, first, next);
								return Effect.fail(error);
							},
						),
					);
				}),
			);
			const report = options.onOutcome;
			if (!report || !accounting) return write;
			return Effect.onExit(write, (exit) =>
				report(
					accounting.view(
						Exit.isSuccess(exit) ? exit.value.rows : total,
						Exit.isFailure(exit) && Cause.hasInterrupts(exit.cause),
					),
				),
			);
		}) as Effect.Effect<
			BulkSummary<R['Type']>,
			| StatementError<T, U>
			| BulkWriteError<T, U>
			| StatementUnsupported
			| TransactionOutcomeUnknown
			| E,
			C
		>;
	};
}

/** An opt-in HTTP bulk operation. The ordinary Client and transaction
 * methods do not acquire any new service requirements. */
export const httpBulk = <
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
	options: BulkOptions<K, ElementOf<P[K]['Type']>, E, C> & HttpBulkLimits,
): Effect.Effect<
	BulkSummary<R['Type']>,
	| StatementError<T, U>
	| BulkWriteError<T, U>
	| StatementUnsupported
	| TransactionOutcomeUnknown
	| E,
	Surreal | Capability.Endpoints | HttpQueryBudget | C
> => {
	const { maxRequestBytes, maxAtomicRows } = options;
	const ordinary = captureOptions(options);
	return Effect.flatMap(
		Effect.context<Surreal | Capability.Endpoints | HttpQueryBudget>(),
		(context) => {
			const limits = {
				maxRequestBytes,
				...(maxAtomicRows === undefined ? {} : { maxAtomicRows }),
			};
			const collect: Transport['collect'] = (request, signal) =>
				Effect.runPromiseWith(context)(
					HttpQueryBudget.send({
						statement: new BoundQuery(request.sql, {
							...request.bindings,
						}),
						mode: request.mode,
						maxBytes: maxRequestBytes,
					}),
					{ signal },
				);
			return makeBulk({ transport: { collect }, limits })<
				P,
				R,
				T,
				K,
				E,
				C,
				U
			>(statement, input, ordinary);
		},
	);
};
