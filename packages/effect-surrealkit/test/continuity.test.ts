import {
	Context,
	Deferred,
	Effect,
	Fiber,
	Layer,
	Schema,
	Stream,
} from 'effect';
import {
	Capability,
	RecordId,
	Surreal,
	SurrealLiveClosedError,
	Uuid,
} from 'surrealdb';
import { layer, TestTransport } from 'surrealdb/testing';
import { expect, it } from 'vitest';
import { makeWith } from '../src/client/client.js';
import { bindLive } from '../src/client/index.js';
import {
	contextRunner,
	sdkTransport,
} from '../src/client/internal/transport.js';
import { Int, RecordIdFor } from '../src/index.js';
import { live, select } from '../src/statement/index.js';
import { scriptedTransport } from '../src/testing/fake.js';

const ItemId = RecordIdFor('watch_item');
const item = {
	name: 'watch_item',
	id: ItemId,
	select: Schema.Struct({ id: ItemId, n: Int }),
} as const;
const source = bindLive(
	live(item)
		.project((row) => ({ id: row.id }))
		.build('changed'),
);
const snapshot = select(item).build('read', { writes: false });
const id = new RecordId('watch_item', 'one');
const state = (n: number) => ({ _tag: 'Current', value: [{ id, n }] });

it('clears the snapshot on SDK overflow and reopens with an authoritative read', async () => {
	const key = new Uuid('018f2c80-5b77-7a52-8f1a-4a3c8c1c5d11');
	const commands: string[] = [];
	let model = 1;
	const transport = layer({
		script: {
			query: (call) => {
				const sql = String(call.params[0]);
				const kind = sql.split(' ')[0] ?? '';
				commands.push(kind);
				return Effect.succeed([
					{
						status: 'OK',
						time: '1ms',
						result:
							kind === 'LIVE'
								? key
								: kind === 'KILL'
									? null
									: [{ id, n: model }],
					},
				]);
			},
		},
	});
	const db = Surreal.layer().pipe(Layer.provideMerge(transport));
	const requested: unknown[] = [];
	const overflow = Deferred.makeUnsafe<void>();
	await Effect.runPromise(
		Effect.gen(function* () {
			const actual = yield* Capability.Live;
			const context = yield* Effect.context<Surreal | Capability.Live>();
			const connected = Context.add(context, Capability.Live, {
				...actual,
				notifications: (key, buffer) => {
					requested.push({ key, buffer });
					if (requested.length > 1) return Stream.never;
					return Stream.fromEffect(
						Effect.andThen(
							Deferred.await(overflow),
							Effect.fail(
								new SurrealLiveClosedError({
									reason: 'overflow',
									cause: undefined,
								}),
							),
						),
					);
				},
			});
			const client = makeWith(sdkTransport(contextRunner(connected)));
			const open = () =>
				client
					.watchQuery(snapshot, {
						sources: [source],
						reconcileEvery: '1 hour',
					})
					.pipe(Stream.rechunk(1), Stream.toPull);
			yield* Effect.scoped(
				Effect.gen(function* () {
					const pull = yield* open();
					const next = Effect.map(pull, ([value]) => value);
					expect(yield* next).toEqual({ _tag: 'Loading' });
					expect(yield* next).toEqual(state(1));
					expect(requested).toEqual([
						{
							key: key.toString(),
							buffer: { capacity: 1024, strategy: 'fail' },
						},
					]);
					expect(commands).toEqual(['LIVE', 'SELECT']);
					model = 2;
					yield* Deferred.succeed(overflow, undefined);
					expect(yield* next).toEqual({ _tag: 'Stale' });
					expect(yield* Effect.flip(next)).toMatchObject({
						_tag: 'WatchQueryClosed',
						reason: 'source-overflow',
					});
				}),
			);
			yield* Effect.scoped(
				Effect.gen(function* () {
					const pull = yield* open();
					const next = Effect.map(pull, ([value]) => value);
					expect(yield* next).toEqual({ _tag: 'Loading' });
					expect(yield* next).toEqual(state(2));
				}),
			);
		}).pipe(Effect.provide(db), Effect.timeout('10 seconds')),
	);
	expect(commands).toEqual([
		'LIVE',
		'SELECT',
		'KILL',
		'LIVE',
		'SELECT',
		'KILL',
	]);
});

it('opens a new source and refetches after a quiet reconnect without a cursor', async () => {
	const keys = [
		new Uuid('018f2c80-5b77-7a52-8f1a-4a3c8c1c5d11'),
		new Uuid('018f2c80-5b77-7a52-8f1a-4a3c8c1c5d12'),
	];
	let index = 0,
		model = 0;
	const commands: string[] = [];
	const db = Surreal.layer().pipe(
		Layer.provideMerge(
			layer({
				script: {
					query: (call) => {
						const kind = String(call.params[0]).split(' ')[0] ?? '';
						commands.push(kind);
						return Effect.succeed([
							{
								status: 'OK',
								time: '1ms',
								result:
									kind === 'LIVE'
										? keys[index++]
										: kind === 'KILL'
											? null
											: [{ id, n: model }],
							},
						]);
					},
				},
			}),
		),
	);
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const controls = yield* TestTransport;
				const context = yield* Effect.context<
					Surreal | Capability.Live
				>();
				const client = makeWith(sdkTransport(contextRunner(context)));
				const pull = yield* client
					.watchQuery(snapshot, {
						sources: [source],
						reconcileEvery: '1 hour',
					})
					.pipe(Stream.rechunk(1), Stream.toPull);
				const next = Effect.map(pull, ([value]) => value);
				expect(yield* next).toEqual({ _tag: 'Loading' });
				expect(yield* next).toEqual(state(model));
				yield* controls.disconnect;
				expect(yield* next).toEqual({ _tag: 'Stale' });
				model = 3;
				yield* controls.connect;
				expect(yield* next).toEqual(state(model));
				expect(commands.filter((k) => k !== 'KILL')).toEqual([
					'LIVE',
					'SELECT',
					'LIVE',
					'SELECT',
				]);
			}),
		).pipe(Effect.provide(db), Effect.timeout('6 seconds')),
	);
});

it('reports a gap before accepting another snapshot', async () => {
	const { transport } = scriptedTransport({});
	const gap = Deferred.makeUnsafe<void>();
	const client = makeWith({
		...transport,
		watch: (notify) => {
			notify('connected');
			return () => {};
		},
		collect: async () => [[{ id, n: 1 }]],
		live: async () => ({
			messages: {
				async *[Symbol.asyncIterator]() {
					await Effect.runPromise(Deferred.await(gap));
					yield { action: 'GAP' as const };
				},
			},
			kill: async () => {},
		}),
	});
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const pull = yield* client
					.watchQuery(snapshot, {
						sources: [source],
						reconcileEvery: '1 hour',
					})
					.pipe(Stream.rechunk(1), Stream.toPull);
				const next = Effect.map(pull, ([value]) => value);
				expect(yield* next).toEqual({ _tag: 'Loading' });
				expect(yield* next).toEqual(state(1));
				yield* Deferred.succeed(gap, undefined);
				expect(yield* next).toEqual({ _tag: 'Stale' });
				expect(yield* Effect.flip(next)).toMatchObject({
					_tag: 'WatchQueryClosed',
					reason: 'source-gap',
				});
			}),
		).pipe(Effect.timeout('5 seconds')),
	);
});

it('drops a queued snapshot invalidated during the last session check', async () => {
	const { transport } = scriptedTransport({});
	const delivering = Deferred.makeUnsafe<void>();
	const trigger = Deferred.makeUnsafe<void>();
	const refreshed = Deferred.makeUnsafe<void>();
	const release = Deferred.makeUnsafe<void>();
	const closed = Deferred.makeUnsafe<void>();
	let checks = 0;
	let model = 0;
	const client = makeWith({
		...transport,
		watch: (notify) => {
			notify('connected');
			return () => {};
		},
		isWatchSessionValid: async () => {
			if (++checks === 3) {
				await Effect.runPromise(
					Deferred.succeed(delivering, undefined),
				);
				await Effect.runPromise(Deferred.await(release));
			}
			return true;
		},
		collect: async () => {
			if (model === 1)
				await Effect.runPromise(Deferred.succeed(refreshed, undefined));
			return [[{ id, n: model }]];
		},
		live: async () => ({
			messages: {
				async *[Symbol.asyncIterator]() {
					await Effect.runPromise(Deferred.await(trigger));
					yield { action: 'UPDATE' as const, id, value: { id } };
					await Effect.runPromise(Deferred.await(closed));
				},
			},
			kill: () =>
				Effect.runPromise(Deferred.succeed(closed, undefined)).then(
					() => undefined,
				),
		}),
	});
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const pull = yield* client
					.watchQuery(snapshot, {
						sources: [source],
						reconcileEvery: '1 hour',
					})
					.pipe(Stream.rechunk(1), Stream.toPull);
				const next = Effect.map(pull, ([value]) => value);
				expect(yield* next).toEqual({ _tag: 'Loading' });
				const result = yield* Effect.forkScoped(next);
				yield* Deferred.await(delivering);
				model = 1;
				yield* Deferred.succeed(trigger, undefined);
				yield* Deferred.await(refreshed);
				yield* Deferred.succeed(release, undefined);
				expect(yield* Fiber.join(result)).toEqual(state(1));
			}),
		).pipe(
			Effect.timeout('5 seconds'),
			Effect.ensuring(
				Effect.all([
					Deferred.succeed(release, undefined),
					Deferred.succeed(trigger, undefined),
					Deferred.succeed(closed, undefined),
				]),
			),
		),
	);
});

it('delivers the buffered prefix of a raw live subscription before reporting loss', async () => {
	const key = new Uuid('018f2c80-5b77-7a52-8f1a-4a3c8c1c5d11');
	let kills = 0;
	const db = Surreal.layer().pipe(
		Layer.provideMerge(
			layer({
				script: {
					query: (call) => {
						const registering = String(call.params[0]).startsWith(
							'LIVE',
						);
						if (!registering) kills++;
						return Effect.succeed([
							{
								status: 'OK',
								time: '1ms',
								result: registering ? key : null,
							},
						]);
					},
				},
			}),
		),
	);
	const seen: number[] = [];
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const actual = yield* Capability.Live;
				const context = yield* Effect.context<
					Surreal | Capability.Live
				>();
				const connected = Context.add(context, Capability.Live, {
					...actual,
					notifications: () =>
						Stream.fromIterable(
							[1, 2, 3].map((n) => ({
								action: 'UPDATE' as const,
								record: id,
								value: { id, n },
							})),
						).pipe(
							Stream.concat(
								Stream.fail(
									new SurrealLiveClosedError({
										reason: 'overflow',
										cause: undefined,
									}),
								),
							),
						),
				});
				const client = makeWith(sdkTransport(contextRunner(connected)));
				const stream = yield* client.liveScoped(
					live(item).build('source'),
				);
				const result = yield* Effect.flip(
					Stream.runForEach(stream, (event) =>
						Effect.sync(() => {
							seen.push(event.value.n);
						}),
					),
				);
				expect(seen).toEqual([1, 2, 3]);
				expect(result).toMatchObject({
					_tag: 'LiveQueryClosed',
					reason: 'overflow',
				});
			}),
		).pipe(Effect.provide(db), Effect.timeout('5 seconds')),
	);
	expect(kills).toBe(1);
});
