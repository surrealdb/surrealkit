import { Effect, Schema } from 'effect';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { bind, SurrealClient } from '../src/client/index.js';
import * as SurrealSchema from '../src/index.js';
import { make, sequence } from '../src/statement/index.js';
import {
	expectOperation,
	expectRollback,
	recordUser,
	type TestDatabase,
} from '../src/testing/index.js';
import {
	type Engine,
	engineConfigured,
	interactiveTransactions,
	startEngine,
} from './engine.js';
import { counter } from './golden/statements/index.js';
import { recordUserLayer } from './record-session.js';

const step = sequence(counter.step).define({
	name: 'counter.step',
	params: { boundStart: SurrealSchema.Int },
	result: SurrealSchema.Int,
});
const byCode = make({
	name: 'byCode',
	sql: 'SELECT VALUE n FROM probe WHERE code = $code;',
	params: { code: Schema.String },
	result: Schema.Array(Schema.Number),
	writes: false,
});
const hidden = bind(byCode, { code: 'hidden' });
const visible = bind(byCode, { code: 'visible' });
const increment = bind(
	make({
		name: 'increment',
		sql: 'UPDATE ONLY probe:one SET n += $amount RETURN VALUE n;',
		params: { amount: Schema.Number },
		result: Schema.Number,
		writes: true,
	}),
	{ amount: 3 },
);

describe.skipIf(!engineConfigured)('typed operations', () => {
	let engine: Engine;
	beforeAll(async () => {
		engine = await startEngine();
		await engine.db.query(`
			DEFINE TABLE probe SCHEMALESS PERMISSIONS FOR select WHERE code = 'visible';
			DEFINE INDEX probe_code ON probe FIELDS code UNIQUE;
			CREATE probe:one SET n=4, code='visible';
			CREATE probe:two SET n=8, code='hidden';
			DEFINE TABLE account SCHEMALESS;
			DEFINE ACCESS user ON DATABASE TYPE RECORD SIGNUP (CREATE account SET marker=$marker);
		`);
	});
	afterAll(async () => {
		await engine?.stop();
	});
	const check = <A, E>(
		test: Effect.Effect<A, E, TestDatabase | SurrealClient>,
	) => Effect.runPromise(test.pipe(Effect.provide(recordUserLayer(engine))));
	it('executes the generated five-slot .surql and preserves declared THROW', async () => {
		expect(
			await check(expectOperation(bind(step, { boundStart: 3 }), 8)),
		).toBe(8);
		expect(
			await check(
				Effect.flip(
					expectOperation(bind(step, { boundStart: 100 }), 202),
				),
			),
		).toMatchObject({ _tag: 'StatementThrown', statement: 'counter.step' });
	});
	it('checks an index and rejects the opposite plan', async () => {
		await check(
			expectOperation(visible, [4], {
				index: 'probe_code',
				expected: 'used',
			}),
		);
		expect(
			await check(
				Effect.flip(
					expectOperation(visible, [4], {
						index: 'probe_code',
						expected: 'unused',
					}),
				),
			),
		).toMatchObject({ _tag: 'IndexExpectationError' });
	});
	it('checks a positive root control and both sides of record visibility', async () => {
		await check(
			Effect.scoped(
				Effect.gen(function* () {
					yield* expectOperation(hidden, [8]);
					const user = yield* recordUser({
						access: 'user',
						variables: { marker: 'fixture' },
					});
					yield* expectOperation(visible, [4]).pipe(
						Effect.provideService(SurrealClient, user.client),
					);
					yield* expectOperation(hidden, []).pipe(
						Effect.provideService(SurrealClient, user.client),
					);
					yield* expectOperation(hidden, [8]);
				}),
			),
		);
	});
	it('checks provisional state and post-cancel readback or an unsupported transport', async () => {
		const probe = expectRollback(increment, 7, visible, {
			before: [4],
			during: [7],
		});
		if (interactiveTransactions) await check(probe);
		else
			expect(await check(Effect.flip(probe))).toMatchObject({
				_tag: 'StatementUnsupported',
			});
		await check(expectOperation(visible, [4]));
	});
});
