import { Effect, Schema } from 'effect';
import { expect, it } from 'vitest';
import { bind, SurrealClient } from '../src/client/index.js';
import { make } from '../src/statement/index.js';
import {
	expectOperation,
	expectRollback,
	fake,
	thrown,
} from '../src/testing/index.js';

const read = bind(
	make({
		name: 'read',
		sql: 'SELECT VALUE n FROM ONLY probe:one;',
		params: {},
		result: Schema.Number,
		writes: false,
	}),
);
const update = make({
	name: 'write',
	sql: 'UPDATE ONLY probe:one SET n = $n RETURN VALUE n;',
	params: { n: Schema.Number },
	result: Schema.Number,
	writes: true,
});
const write = bind(update, { n: 2 });

it('checks bindings and refuses a plan on a write before execution', async () => {
	const db = fake({ write: 2 });
	const actual = await Effect.runPromise(
		Effect.flip(expectOperation(write, 3)).pipe(
			Effect.provideService(SurrealClient, db),
		),
	);
	expect(actual).toMatchObject({
		_tag: 'OperationExpectationError',
		phase: 'result',
		statement: 'write',
	});
	expect(db.calls[0]?.bindings).toEqual({ n: 2 });
	const wrongPlan = await Effect.runPromise(
		Effect.flip(
			expectOperation(write, 2, { index: 'idx', expected: 'used' }),
		).pipe(Effect.provideService(SurrealClient, db)),
	);
	expect(wrongPlan).toMatchObject({ phase: 'plan' });
	expect(db.calls).toHaveLength(1);
});
it('does not submit a vacuous rollback witness', async () => {
	const db = fake({});
	const error = await Effect.runPromise(
		Effect.flip(
			expectRollback(write, 2, read, { before: 1, during: 1 }),
		).pipe(Effect.provideService(SurrealClient, db)),
	);
	expect(error).toMatchObject({ phase: 'fixture' });
	expect(db.calls).toEqual([]);
});
it('detects a leaked mutation after cancel', async () => {
	const values = [1, 2, 2];
	const db = fake({ read: () => values.shift(), write: 2 });
	const error = await Effect.runPromise(
		Effect.flip(
			expectRollback(write, 2, read, { before: 1, during: 2 }),
		).pipe(Effect.provideService(SurrealClient, db)),
	);
	expect(error).toMatchObject({ phase: 'after' });
	expect(db.calls.map((x) => x.operation ?? x.statement)).toEqual([
		'read',
		'begin',
		'write',
		'read',
		'cancel',
		'read',
	]);
});
it('preserves real failures instead of counting any cancellation as success', async () => {
	const db = fake({ read: 1, write: thrown('blocked') });
	const error = await Effect.runPromise(
		Effect.flip(
			expectRollback(write, 2, read, { before: 1, during: 2 }),
		).pipe(Effect.provideService(SurrealClient, db)),
	);
	expect(error._tag).toBe('StatementUnexpectedThrow');
	expect(db.calls.at(-1)?.operation).toBe('cancel');
});

it('fails before sending a binding its codec refuses', async () => {
	const intOnly = make({
		name: 'int',
		sql: 'RETURN $n;',
		params: { n: Schema.Int },
		result: Schema.Number,
	});
	const db = fake({ int: 1 });
	const err = await Effect.runPromise(
		Effect.flip(expectOperation(bind(intOnly, { n: 1.5 }), 1)).pipe(
			Effect.provideService(SurrealClient, db),
		),
	);
	expect(err._tag).toBe('StatementEncodeError');
	expect(db.calls).toEqual([]);
});

it('rejects a result with the wrong wire shape before comparison', async () => {
	const db = fake({ read: '1' });
	const error = await Effect.runPromise(
		Effect.flip(expectOperation(read, 1)).pipe(
			Effect.provideService(SurrealClient, db),
		),
	);
	expect(error._tag).toBe('StatementDecodeError');
});

it.each([
	['before', [0], ['read']],
	['during', [1, 1], ['read', 'begin', 'write', 'read', 'cancel']],
] as const)('fails the %s observation without committing', async (phase, answers, calls) => {
	const values = [...answers];
	const db = fake({ read: () => values.shift(), write: 2 });
	const error = await Effect.runPromise(
		Effect.flip(
			expectRollback(write, 2, read, { before: 1, during: 2 }),
		).pipe(Effect.provideService(SurrealClient, db)),
	);
	expect(error).toMatchObject({ phase });
	expect(db.calls.map((x) => x.operation ?? x.statement)).toEqual(calls);
});

it('rejects a mutation offered as the outside observation', async () => {
	const db = fake({});
	const error = await Effect.runPromise(
		Effect.flip(
			expectRollback(write, 2, write, { before: 1, during: 2 }),
		).pipe(Effect.provideService(SurrealClient, db)),
	);
	expect(error).toMatchObject({ phase: 'fixture' });
	expect(db.calls).toEqual([]);
});
