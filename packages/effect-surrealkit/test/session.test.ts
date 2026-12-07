import { Effect, Schedule, Schema } from 'effect';
import { BoundQuery, Surreal, SurrealQueryError } from 'surrealdb';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import {
	bind,
	make as makeClient,
	type Queryable,
	StatementConflict,
} from '../src/client/index.js';
import { make } from '../src/statement/index.js';
import { conflictingSession } from '../src/testing/index.js';
import {
	type Engine,
	engineConfigured,
	engineSkipReason,
	startEngine,
} from './engine.js';

if (!engineConfigured) {
	console.warn(
		`[effect-surrealkit] conflicting session suite skipped: ${engineSkipReason}`,
	);
}

/** Runs a call of the SDK's Effect API on a session, as the client does. */
const through = <A>(
	session: Queryable,
	call: (db: Surreal['Service']) => Effect.Effect<A, unknown>,
): Promise<A> =>
	Promise.resolve(
		session.runEffect(Effect.flatMap(Effect.service(Surreal), call)),
	);

const marker = 'injected conflict';
const bump = make({
	name: 'bump',
	sql: '/* injected conflict */ UPDATE ONLY request_probe:counter SET n += 1 RETURN VALUE n;',
	params: {},
	result: Schema.Number,
	writes: true,
});

describe.skipIf(!engineConfigured)(
	'conflicting session on a disposable engine',
	() => {
		let engine: Engine;

		beforeAll(async () => {
			engine = await startEngine();
			console.log(
				`[effect-surrealkit] conflicting session: ${engine.mode} engine ${engine.version}`,
			);
			await engine.db.query(
				'CREATE ONLY request_probe:counter SET n = 0;',
			);
		});
		afterAll(async () => {
			await engine?.stop();
		});

		const reset = () =>
			engine.db.query(
				'UPDATE ONLY request_probe:counter SET n = 0 RETURN NONE;',
			);
		const count = () =>
			engine.db.query('SELECT VALUE n FROM ONLY request_probe:counter;');

		it('injects only the first matching run sends and counts later matches', async () => {
			await reset();
			const { session, matched } = conflictingSession(engine.db, {
				marker,
				times: 2,
			});
			const client = makeClient(session);
			for (let i = 0; i < 2; i++) {
				const failure = await Effect.runPromise(
					Effect.flip(client.run(bump)),
				);
				expect(failure).toBeInstanceOf(StatementConflict);
				expect(failure).toHaveProperty(
					'cause',
					expect.any(SurrealQueryError),
				);
			}
			expect(await count()).toEqual([0]);
			expect(await session.query('1;')).toEqual([1]);
			expect(matched.count).toBe(2);
			expect(await Effect.runPromise(client.run(bump))).toBe(1);
			expect(await Effect.runPromise(client.run(bump))).toBe(2);
			expect(matched.count).toBe(4);
			expect(await count()).toEqual([2]);
		});

		it('injects only the first matching atomic sends and counts later matches', async () => {
			await reset();
			const { session, matched } = conflictingSession(engine.db, {
				marker,
				times: 2,
			});
			const client = makeClient(session);
			for (let i = 0; i < 2; i++) {
				const failure = await Effect.runPromise(
					Effect.flip(client.transaction([bind(bump)])),
				);
				expect(failure).toBeInstanceOf(StatementConflict);
			}
			expect(await count()).toEqual([0]);
			expect(
				await Effect.runPromise(client.transaction([bind(bump)])),
			).toEqual([1]);
			expect(
				await through(session, (db) =>
					db.transaction([new BoundQuery(bump.sql)]),
				),
			).toEqual([2]);
			expect(matched.count).toBe(4);
			expect(await count()).toEqual([2]);
		});

		it('passes the same request through on its retry after the injection', async () => {
			await reset();
			const { session, matched } = conflictingSession(engine.db, {
				marker,
				times: 1,
			});
			expect(
				await Effect.runPromise(
					makeClient(session).transaction([bind(bump)], {
						retry: Schedule.recurs(1),
					}),
				),
			).toEqual([1]);
			expect(matched.count).toBe(2);
			expect(await count()).toEqual([1]);

			const repeat = conflictingSession(engine.db, { marker, times: 1 });
			expect(
				await Effect.runPromise(
					makeClient(repeat.session).run(
						bump,
						{},
						{ retry: Schedule.recurs(1) },
					),
				),
			).toBe(2);
			expect(repeat.matched.count).toBe(2);
			expect(await count()).toEqual([2]);
		});

		it('preserves a conflict in an interior slot without sending any part of the request', async () => {
			await reset();
			const sql = [
				'UPDATE ONLY request_probe:counter SET n += 1 RETURN NONE;',
				'BEGIN;',
				bump.sql,
				"'a literal with ; and brackets ]';",
				'COMMIT;',
				'UPDATE ONLY request_probe:counter SET n += 1 RETURN NONE;',
			].join('\n');
			const { session, matched } = conflictingSession(engine.db, {
				marker,
				times: 1,
			});
			const slots = await through(session, (db) => db.queryAnswers(sql));
			expect(slots).toHaveLength(6);
			expect(
				slots.map((slot) =>
					slot.ok
						? 'ok'
						: (slot.error as SurrealQueryError).details?.kind,
				),
			).toEqual([
				'NotExecuted',
				'NotExecuted',
				'TransactionConflict',
				'NotExecuted',
				'NotExecuted',
				'NotExecuted',
			]);
			expect(matched.count).toBe(1);
			expect(await count()).toEqual([0]);
			expect(
				await through(session, (db) => db.queryAnswers(bump.sql)),
			).toMatchObject([{ ok: true, value: 1 }]);
			expect(matched.count).toBe(2);
		});

		it("injects the SDK's query and passes a later one through", async () => {
			await reset();
			const { session, matched } = conflictingSession(engine.db, {
				marker,
				times: 1,
			});
			await expect(
				through(session, (db) => db.query(bump.sql)),
			).rejects.toMatchObject({
				_tag: 'SurrealQueryError',
				details: { kind: 'TransactionConflict' },
			});
			expect(await count()).toEqual([0]);
			expect(await through(session, (db) => db.query(bump.sql))).toEqual([
				1,
			]);
			expect(await through(session, (db) => db.query('1;'))).toEqual([1]);
			expect(matched.count).toBe(2);
		});

		it('forwards mutable own and inherited session data through the real receiver', () => {
			class SessionState {
				counter = 1;
				declare inheritedCounter: number;
				declare readonly fixed: number;

				increase() {
					this.counter++;
					this.inheritedCounter++;
				}

				read = function (this: SessionState) {
					return this.counter;
				};
			}

			Object.defineProperty(SessionState.prototype, 'inheritedCounter', {
				value: 3,
				writable: true,
			});
			const original = Object.assign(new SessionState(), {
				runEffect: engine.db.runEffect.bind(engine.db),
			});
			Object.defineProperty(original, 'fixed', { value: 7 });
			const { session } = conflictingSession(original, {
				marker,
				times: 0,
			});

			expect(session.counter).toBe(1);
			expect(session.inheritedCounter).toBe(3);
			session.increase();
			expect(session.counter).toBe(2);
			expect(session.inheritedCounter).toBe(4);

			session.counter = 8;
			session.inheritedCounter = 9;
			expect(original.counter).toBe(8);
			expect(original.inheritedCounter).toBe(9);
			expect(session.read).toBe(session.read);
			expect(session.read()).toBe(8);
			original.read = function () {
				return this.inheritedCounter;
			};
			expect(session.read()).toBe(9);

			expect(Reflect.set(session, 'fixed', 10)).toBe(false);
			expect(session.fixed).toBe(7);
			expect(original.fixed).toBe(7);
		});

		it('keeps additional session methods, getters and own properties', async () => {
			const original = engine.db;
			const { session } = conflictingSession(original, {
				marker,
				times: 0,
			});
			expect(session).not.toBe(original);
			expect(await session.version()).toEqual(await original.version());
			expect(session.sdk).toBe(original.sdk);

			const key = Symbol('extra');
			const custom = {
				runEffect: original.runEffect.bind(original),
				[key]: 8,
				hint: 'extra',
			};
			const { session: forwarded } = conflictingSession(custom, {
				marker,
				times: 0,
			});
			expect(forwarded.hint).toBe('extra');
			expect(forwarded[key]).toBe(8);
			expect(forwarded.runEffect).not.toBe(custom.runEffect);
			expect(await through(forwarded, (db) => db.query('1;'))).toEqual([
				1,
			]);
		});
	},
);
