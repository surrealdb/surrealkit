import { Deferred, Effect, Layer, Stream } from 'effect';
import { Capability, LiveQueryId, RecordId, Surreal } from 'surrealdb';
import { layer } from 'surrealdb/testing';
import { expect, it } from 'vitest';

it('SDK liveOf default capacity fails after 1024 of 1030 buffered changes', async () => {
	const key = '018f2c80-5b77-7a52-8f1a-4a3c8c1c5d11';
	let kills = 0;
	const db = Surreal.layer().pipe(
		Layer.provideMerge(
			layer({
				script: {
					query: (call) => {
						if (String(call.params[0]).startsWith('KILL')) kills++;
						return Effect.succeed([
							{ status: 'OK', time: '1ms', result: null },
						]);
					},
				},
			}),
		),
	);
	const offered = Array.from({ length: 1030 }, (_, n) => ({
		action: 'CREATE' as const,
		record: new RecordId('fixture', n),
		value: { n },
	}));
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const sdk = yield* Surreal;
				const cap = yield* Capability.Live;
				const ready = yield* Deferred.make<void>();
				const handle = yield* sdk.liveOf(LiveQueryId(key)).pipe(
					Effect.provideService(Capability.Live, {
						...cap,
						notifications: (id, buffer) => {
							expect(id).toBe(key);
							expect(buffer).toEqual({
								capacity: 1024,
								strategy: 'fail',
							});
							return Stream.fromIterable(offered).pipe(
								Stream.concat(Stream.never),
								Stream.ensuring(
									Deferred.succeed(ready, undefined),
								),
							);
						},
					}),
				);
				yield* Deferred.await(ready);
				let count = 0;
				const error = yield* Effect.flip(
					Stream.runForEach(handle.events, () =>
						Effect.sync(() => {
							count++;
						}),
					),
				);
				expect(count).toBe(1024);
				expect(error).toMatchObject({
					_tag: 'SurrealLiveClosedError',
					reason: 'overflow',
				});
			}),
		).pipe(Effect.provide(db), Effect.timeout('5 seconds')),
	);
	expect(kills).toBe(1);
});
