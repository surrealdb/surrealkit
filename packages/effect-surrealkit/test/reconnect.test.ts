import { Deferred, Effect, Fiber, Layer, Schema, Stream } from 'effect';
import { Surreal, SurrealCallTerminatedError, Uuid } from 'surrealdb';
import {
	Fault,
	TestTransport,
	layer as testTransport,
} from 'surrealdb/testing';
import { expect, it } from 'vitest';

import {
	BulkWriteError,
	fromSurreal,
	LiveQueryClosed,
	StatementRequestError,
} from '../src/client/index.js';
import { live, make } from '../src/statement/index.js';

const increment = make({
	name: 'increment',
	sql: 'UPDATE counter:one SET n += array::len($rows) RETURN VALUE n;',
	params: { rows: Schema.Array(Schema.Number) },
	result: Schema.Array(Schema.Number),
	writes: true,
});
const ninetyNine = make({
	name: 'ninety-nine',
	sql: 'RETURN 99;',
	params: {},
	result: Schema.Number,
	writes: false,
});
const listener = live({
	name: 'counter',
	id: Schema.Unknown,
	select: Schema.Struct({ n: Schema.Number }),
}).build('counter changes');

/** A scripted server: one counter, one live query, and every call it was sent. */
const scripted = () => {
	const liveId = Uuid.v7();
	const state = { counter: 0, registrations: 0, kills: 0 };
	const sent: Array<string> = [];
	const answer = (result: unknown) =>
		Effect.succeed([{ status: 'OK', result, time: '1ns' }]);
	const layer = Layer.provideMerge(
		Surreal.layer(),
		testTransport({
			script: {
				query: (call) => {
					const [sql, bindings] = call.params as [
						string,
						{ readonly rows?: ReadonlyArray<number> },
					];
					sent.push(sql);
					if (sql.startsWith('LIVE SELECT ')) {
						state.registrations++;
						return answer(liveId);
					}
					if (sql === increment.sql) {
						state.counter += bindings.rows?.length ?? 0;
						return answer([state.counter]);
					}
					if (sql === ninetyNine.sql) return answer(99);
					if (sql.startsWith('KILL ')) state.kills++;
					return answer(undefined);
				},
			},
		}),
	);
	return { layer, state, sent };
};

it('a write whose acknowledgement is lost fails the bulk with nothing claimed, the live query closes as disconnected, and the reconnected client serves the next request', async () => {
	const { layer, state, sent } = scripted();
	const program = Effect.gen(function* () {
		const controls = yield* TestTransport;
		const client = yield* fromSurreal;
		const ready = yield* Deferred.make<void>();
		const listen = yield* Effect.forkChild(
			Effect.scoped(
				Effect.gen(function* () {
					const stream = yield* client.liveScoped(listener);
					yield* Deferred.succeed(ready, undefined);
					return yield* Stream.runDrain(stream);
				}),
			),
		);
		yield* Deferred.await(ready);
		// The write is sent, and the connection drops before its answer.
		yield* controls.inject(Fault.drop, { method: 'query' });
		const failure = yield* Effect.flip(
			client.bulk(
				increment,
				{ rows: [1] },
				{ over: 'rows', atomic: false },
			),
		);
		const closed = yield* Effect.flip(Fiber.join(listen));
		yield* controls.connect;
		const after = yield* client.run(ninetyNine);
		// The SDK does not send a written call again: the write was sent once.
		const writes = (yield* controls.received).filter(
			({ call }) =>
				call.method === 'query' &&
				(call.params as ReadonlyArray<unknown>)[0] === increment.sql,
		).length;
		return { failure, closed, writes, after };
	});
	const { failure, closed, writes, after } = await Effect.runPromise(
		program.pipe(
			Effect.provide(layer),
			Effect.scoped,
			Effect.timeout('2 seconds'),
		),
	);
	expect(failure).toBeInstanceOf(BulkWriteError);
	expect(failure).toMatchObject({
		chunksCommitted: 0,
		rowsCommitted: 0,
		cause: expect.any(StatementRequestError),
	});
	expect(failure).toMatchObject({
		cause: { cause: expect.any(SurrealCallTerminatedError) },
	});
	expect(closed).toBeInstanceOf(LiveQueryClosed);
	expect(closed).toMatchObject({ reason: 'disconnected' });
	expect(writes).toBe(1);
	expect(state.registrations).toBe(1);
	expect(after).toBe(99);
	expect(sent.at(-1)).toBe(ninetyNine.sql);
});
