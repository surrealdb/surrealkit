import {
	Context,
	Deferred,
	Effect,
	Fiber,
	Layer,
	Schema,
	Stream,
} from 'effect';
import { Capability, Surreal } from 'surrealdb';
import { layer } from 'surrealdb/testing';
import { expect, it } from 'vitest';
import { makeWith } from '../src/client/client.js';
import { timed } from '../src/client/index.js';
import {
	contextRunner,
	sdkTransport,
} from '../src/client/internal/transport.js';
import { Int } from '../src/index.js';
import { make } from '../src/statement/index.js';

const rows = make({
	name: 'native rows',
	sql: 'SELECT n FROM item;',
	params: {},
	result: Schema.Array(Schema.Struct({ n: Int })),
	writes: false,
});
const service = Surreal.layer().pipe(Layer.provideMerge(layer()));
const use = (stream: Capability.Streaming['Service']['stream']) =>
	Effect.gen(function* () {
		const capability = yield* Capability.Streaming;
		const context = yield* Effect.context<Surreal | Capability.Streaming>();
		return makeWith(
			sdkTransport(
				contextRunner(
					Context.add(context, Capability.Streaming, {
						...capability,
						stream,
					}),
				),
			),
		);
	});
const chunk = (rows: ReadonlyArray<unknown>) =>
	({ kind: 'rows', statement: 0, batch: 0, rows }) as const;
const end = { kind: 'finished', statement: 0, batch: 1 } as const;

it('pulls only the requested row of a large SDK chunk without spreading its rows as arguments', async () => {
	const batch = Array.from({ length: 150000 }, (_, n) => ({ n }));
	const result = await Effect.runPromise(
		Effect.gen(function* () {
			const client = yield* use(() => Stream.make(chunk(batch), end));
			return yield* Stream.runCollect(
				Stream.take(client.stream(rows), 1),
			);
		}).pipe(Effect.provide(service), Effect.timeout('5 seconds')),
	);
	expect(result).toEqual([{ n: 0 }]);
});

it.each([
	'rows',
	'single',
] as const)('leaves unread %s elements alone after the first malformed row', async (kind) => {
	let tailReads = 0;
	const batch = [{ n: 1 }, { n: 2 }, { n: 3, unexpected: true }, { n: 4 }];
	Object.defineProperty(batch, 3, {
		get() {
			tailReads++;
			return { n: 4 };
		},
	});
	const seen: number[] = [];
	const [failure, timing] = await Effect.runPromise(
		Effect.gen(function* () {
			const client = yield* use(() =>
				kind === 'rows'
					? Stream.make(chunk(batch), end)
					: Stream.make({
							kind: 'single',
							statement: 0,
							batch: 0,
							value: batch,
						}),
			);
			return yield* timed(
				Effect.flip(
					Stream.runForEach(client.stream(rows), (row) =>
						Effect.sync(() => {
							seen.push(row.n);
						}),
					),
				),
			);
		}).pipe(Effect.provide(service)),
	);
	expect(failure).toMatchObject({
		_tag: 'StatementDecodeError',
		slot: 1,
		committed: false,
	});
	expect(seen).toEqual([1, 2]);
	expect(timing).toMatchObject([{ sends: 1, statements: [{ rows: 2 }] }]);
	expect(tailReads).toBe(0);
});

it('holds the next chunk until the reader asks again and releases on interruption', async () => {
	let reads = 0,
		requested = 0;
	const pending = [{ n: 1 }, { n: 2 }];
	Object.defineProperty(pending, 1, {
		get() {
			reads++;
			return { n: 2 };
		},
	});
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const entered = yield* Deferred.make<void>(),
					stopped = yield* Deferred.make<void>();
				const client = yield* use(() =>
					Stream.make(chunk(pending)).pipe(
						Stream.concat(
							Stream.suspend(() => {
								requested++;
								return Stream.make(end);
							}),
						),
						Stream.ensuring(Deferred.succeed(stopped, undefined)),
					),
				);
				const fiber = yield* Effect.forkScoped(
					Stream.runForEach(client.stream(rows), () =>
						Effect.andThen(
							Deferred.succeed(entered, undefined),
							Effect.never,
						),
					),
				);
				yield* Deferred.await(entered);
				yield* Fiber.interrupt(fiber);
				yield* Deferred.await(stopped);
				expect(reads).toBe(0);
				expect(requested).toBe(0);
			}),
		).pipe(Effect.provide(service), Effect.timeout('5 seconds')),
	);
});
