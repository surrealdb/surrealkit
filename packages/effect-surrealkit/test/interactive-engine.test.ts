import { Deferred, Duration, Effect, Fiber, Schedule, Schema } from 'effect';
import { Surreal, SurrealQueryError, statement } from 'surrealdb';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import {
	bind,
	make as makeClient,
	run,
	runOnTransaction,
	StatementConflict,
	StatementDecodeError,
	StatementScopeError,
	StatementThrown,
	StatementUnsupported,
	StatementWriteOutcomeError,
	SurrealClient,
	timed,
	withScopedTransaction,
	withTransaction,
} from '../src/client/index.js';
import { UnsupportedCapability } from '../src/client/internal/classify.js';
import { requestPart } from '../src/client/internal/join.js';
import { sdkTransport } from '../src/client/internal/transport.js';
import { make } from '../src/statement/index.js';
import {
	type Engine,
	engineConfigured,
	engineSkipReason,
	interactiveTransactions,
	type Session,
	startEngine,
} from './engine.js';

if (!engineConfigured) {
	console.warn(
		`[effect-surrealkit] interactive engine suite skipped: ${engineSkipReason}`,
	);
}
if (!interactiveTransactions) {
	console.warn(
		'[effect-surrealkit] HTTP does not support interactive transactions; testing its refusal',
	);
}

const inspect = make({
	name: 'inspect counter',
	sql: 'SELECT VALUE n FROM ONLY account:counter;',
	params: {},
	result: Schema.Number,
	writes: false,
});
const increment = make({
	name: 'increment counter',
	sql: 'UPDATE ONLY account:counter SET n += 1 RETURN VALUE n;',
	params: {},
	result: Schema.Number,
	writes: true,
});
const witness = make({
	name: 'inspect witness',
	sql: 'SELECT VALUE n FROM ONLY account:witness;',
	params: {},
	result: Schema.Number,
	writes: false,
});
const markWitness = make({
	name: 'increment witness',
	sql: 'UPDATE ONLY account:witness SET n += 1 RETURN VALUE n;',
	params: {},
	result: Schema.Number,
	writes: true,
});
const throws = make({
	name: 'throw in the body',
	sql: "THROW 'example failure';",
	params: {},
	result: Schema.Undefined,
	throws: ['example failure'],
	writes: false,
});
const assignLocal = make({
	name: 'assign local',
	sql: 'LET $l4_local = 7;',
	params: {},
	defines: ['l4_local'],
	result: Schema.Undefined,
});
const readLocal = make({
	name: 'read local',
	sql: '$l4_local;',
	params: {},
	result: Schema.Undefined,
});

describe.skipIf(!engineConfigured)('scoped execution on each transport', () => {
	let engine: Engine;
	let another: Session | undefined;
	beforeAll(async () => {
		engine = await startEngine();
		if (interactiveTransactions) another = await engine.db.forkSession();
		await engine.db.query('CREATE ONLY account:counter SET n = 0;');
	});
	afterAll(async () => {
		try {
			await another?.closeSession();
		} finally {
			await engine?.stop();
		}
	});
	const reset = () =>
		engine.db.query('UPDATE account SET n = 0 RETURN NONE;');
	const outside = () =>
		Effect.runPromise(makeClient(another ?? engine.db).run(inspect));
	it('only a standalone write is known to have committed when its decoder fails', async () => {
		await reset();
		const bad = make({
			name: 'wrong result',
			sql: 'UPDATE ONLY account:counter SET n += 1 RETURN VALUE n;',
			params: {},
			result: Schema.String,
			writes: true,
		});
		const db = engine.db;
		const observed = await db.runEffect(
			Effect.flip(Surreal.use((session) => session.execute(bad, {}))),
		);
		expect(observed).toBeInstanceOf(StatementWriteOutcomeError);
		expect(observed).toMatchObject({ cause: { committed: true } });
		expect(await outside()).toBe(1);
		for (const which of interactiveTransactions
			? (['sdk', 'borrow', 'kit'] as const)
			: (['kit'] as const)) {
			const attempt =
				which === 'kit'
					? withScopedTransaction((tx) => tx.execute(bad, {}))
					: Surreal.use((session) =>
							session.withTransaction((tx) =>
								which === 'sdk'
									? tx.execute(bad, {})
									: runOnTransaction(tx, bad, {}),
							),
						);
			const error = await db.runEffect(Effect.flip(attempt));
			if (!interactiveTransactions) {
				expect(error).toBeInstanceOf(StatementUnsupported);
				expect(await outside()).toBe(1);
				continue;
			}
			expect(error).toBeInstanceOf(StatementDecodeError);
			expect(error).toMatchObject({ committed: false });
			expect(error.message).not.toContain('writes are committed');
			expect(await outside()).toBe(1);
		}
	});

	it('reports one opaque timing for a completed scoped statement and none for a refused binding', async () => {
		const marker = 'private-transaction-value';
		const echo = make({
			name: marker,
			sql: 'RETURN $word;',
			params: { word: Schema.String },
			result: Schema.String,
			writes: false,
		});
		if (!interactiveTransactions) {
			const [error, metrics] = await engine.db.runEffect(
				timed(
					Effect.flip(
						withScopedTransaction((tx) =>
							tx.execute(echo, { word: marker }),
						),
					),
				),
			);
			expect(error).toBeInstanceOf(StatementUnsupported);
			expect(metrics).toEqual([]);
			return;
		}
		for (const program of [
			withScopedTransaction((tx) => tx.execute(echo, { word: marker })),
			Surreal.use((db) =>
				db.withTransaction((tx) =>
					runOnTransaction(tx, echo, { word: marker }),
				),
			),
		]) {
			const [result, timings] = await engine.db.runEffect(timed(program));
			expect(result).toBe(marker);
			expect(timings).toHaveLength(1);
			expect(timings[0]).toMatchObject({
				kind: 'interactive',
				sends: 1,
				name: 'transaction.execute',
				statements: [{ statement: 'transaction.execute' }],
			});
			expect(JSON.stringify(timings)).not.toMatch(
				/private-transaction-value|RETURN|word|session/,
			);
		}
		const refused = withScopedTransaction((tx) =>
			// @ts-expect-error invalid word from an untyped consumer
			tx.execute(echo, { word: 42 }),
		);
		const [, timings] = await engine.db.runEffect(
			timed(Effect.flip(refused)),
		);
		expect(timings).toEqual([]);
	});

	it('rejects a session passed in place of the transaction before sending a write', async () => {
		await reset();
		const refused = Surreal.use((db) =>
			Effect.gen(function* () {
				const error = yield* Effect.flip(
					// @ts-expect-error a JavaScript caller can pass the session by mistake
					runOnTransaction(db, increment, {}),
				);
				expect(error).toBeInstanceOf(StatementScopeError);
				return yield* Effect.fail(error);
			}),
		);
		expect(await engine.db.runEffect(Effect.flip(refused))).toBeInstanceOf(
			StatementScopeError,
		);
		expect(await outside()).toBe(0);
	});

	it('the same transaction executes foreign and Kit statements in either order', async () => {
		const other = statement({
			text: 'UPDATE ONLY account:counter SET n += $n RETURN VALUE n;',
			bind: (n: number) => Effect.succeed({ n }),
			decode: ([value]) =>
				Schema.decodeUnknownEffect(Schema.Number)(value),
			classify: false,
		});
		const stop = { _tag: 'Stop' } as const;
		for (const reverse of [false, true]) {
			for (const cancel of [false, true]) {
				await reset();
				const program = withScopedTransaction((tx) =>
					Effect.gen(function* () {
						const kit = tx.execute(increment, {});
						const foreign = tx.execute(other, 2);
						expect(yield* reverse ? foreign : kit).toBe(
							reverse ? 2 : 1,
						);
						expect(yield* reverse ? kit : foreign).toBe(3);
						expect(yield* Effect.promise(outside)).toBe(0);
						if (cancel) return yield* Effect.fail(stop);
						return yield* tx.execute(inspect, {});
					}),
				);
				if (!interactiveTransactions) {
					expect(
						await engine.db.runEffect(Effect.flip(program)),
					).toBeInstanceOf(StatementUnsupported);
					expect(await outside()).toBe(0);
					continue;
				}
				if (cancel)
					expect(
						await engine.db.runEffect(Effect.flip(program)),
					).toBe(stop);
				else expect(await engine.db.runEffect(program)).toBe(3);
				expect(await outside()).toBe(cancel ? 0 : 3);
			}
		}
	});

	it('refuses a nested opener and a Kit statement with its own transaction', async () => {
		await reset();
		const nested = make({
			name: 'nested',
			sql: 'BEGIN; UPDATE account:counter SET n += 10; COMMIT;',
			transactional: true,
			params: {},
			result: Schema.Unknown,
		});
		const starts = withScopedTransaction(() => Effect.void);
		for (const program of [
			withScopedTransaction(() => starts),
			...(interactiveTransactions
				? [Surreal.use((db) => db.withTransaction(() => starts))]
				: []),
			withScopedTransaction((tx) => tx.execute(nested, {})),
		]) {
			expect(
				await engine.db.runEffect(Effect.flip(program)),
			).toBeInstanceOf(
				interactiveTransactions
					? StatementScopeError
					: StatementUnsupported,
			);
		}
		expect(await outside()).toBe(0);
	});
});

describe.skipIf(!engineConfigured || !interactiveTransactions)(
	'interactive transactions on a disposable engine',
	() => {
		let engine: Engine;
		let another: Session;

		beforeAll(async () => {
			engine = await startEngine();
			another = await engine.db.forkSession();
			await engine.db.query(
				'CREATE ONLY account:counter SET n = 0; CREATE ONLY account:witness SET n = 0;',
			);
			console.log(
				`[effect-surrealkit] interactive: ${engine.mode} engine ${engine.version}`,
			);
		});
		afterAll(async () => {
			try {
				await another?.closeSession();
			} finally {
				await engine?.stop();
			}
		});

		const reset = () =>
			engine.db.query('UPDATE account SET n = 0 RETURN NONE;');
		const outside = () =>
			Effect.runPromise(makeClient(another).run(inspect));

		it('keeps writes private until commit and discards a cancelled body', async () => {
			await reset();
			const client = makeClient(engine.db);
			const existing = run(inspect);
			const program = Effect.gen(function* () {
				yield* run(increment);
				const n = yield* existing;
				expect(n).toBe(1);
				expect(yield* Effect.promise(outside)).toBe(0);
				return n;
			});
			expect(
				await Effect.runPromise(
					withTransaction(program).pipe(
						Effect.provideService(SurrealClient, client),
					),
				),
			).toBe(1);
			expect(await outside()).toBe(1);

			const failed = client.withTransaction((tx) =>
				Effect.andThen(tx.run(increment), tx.run(throws)),
			);
			expect(await Effect.runPromise(Effect.flip(failed))).toBeInstanceOf(
				StatementThrown,
			);
			expect(await outside()).toBe(1);
		});

		it('keeps the transaction open after a caught statement failure on both engines', async () => {
			await reset();
			const client = makeClient(engine.db);
			const result = await Effect.runPromise(
				client.withTransaction((tx) =>
					Effect.gen(function* () {
						yield* tx.run(increment);
						const error = yield* Effect.flip(tx.run(throws));
						expect(error).toBeInstanceOf(StatementThrown);
						expect(error).toHaveProperty(
							'reason',
							'example failure',
						);
						const [n, read] = yield* tx.transaction([
							bind(increment),
							bind(inspect),
						]);
						expect(yield* Effect.promise(outside)).toBe(0);
						return [n, read];
					}),
				),
			);
			expect(result).toEqual([2, 2]);
			expect(await outside()).toBe(2);
		});

		it('does not carry a LET binding into the next request', async () => {
			const value = await Effect.runPromise(
				makeClient(engine.db).withTransaction((tx) =>
					Effect.andThen(tx.run(assignLocal), tx.run(readLocal)),
				),
			);
			expect(value).toBeUndefined();
		});

		it('classifies the second writer’s actual commit conflict as determinate', async () => {
			await reset();
			const first = await another.beginTransaction();
			try {
				await first.query(increment.sql);
				const failed = makeClient(engine.db).withTransaction((tx) =>
					Effect.andThen(
						tx.run(increment),
						Effect.promise(() => first.commit()),
					),
				);
				const error = await Effect.runPromise(Effect.flip(failed));
				expect(error).toBeInstanceOf(StatementConflict);
				expect(error).toHaveProperty(
					'cause',
					expect.any(SurrealQueryError),
				);
				expect(error).toMatchObject({
					cause: { details: { kind: 'TransactionConflict' } },
				});
				expect(await outside()).toBe(1);
			} finally {
				await first.cancel().catch(() => undefined);
			}
		});

		it('replays from a fresh snapshot after a commit conflict and persists only one body write', async () => {
			await reset();
			const first = await another.beginTransaction();
			const observed: Array<number> = [];
			try {
				await first.query(increment.sql);
				const effect = makeClient(engine.db).withTransaction(
					(tx) =>
						Effect.gen(function* () {
							observed.push(yield* tx.run(witness));
							yield* tx.run(increment);
							const written = yield* tx.run(markWitness);
							if (observed.length === 1)
								yield* Effect.promise(() => first.commit());
							return written;
						}),
					{ retry: Schedule.recurs(1) },
				);
				expect(await Effect.runPromise(effect)).toBe(1);
				expect(observed).toEqual([0, 0]);
				expect(await outside()).toBe(2);
				expect(
					await Effect.runPromise(makeClient(another).run(witness)),
				).toBe(1);
			} finally {
				await first.cancel().catch(() => undefined);
			}
		});

		it('cancels a body interrupted after writing so another session can write', async () => {
			await reset();
			const client = makeClient(engine.db);
			await Effect.runPromise(
				Effect.gen(function* () {
					const written = yield* Deferred.make<void>();
					const fiber = yield* Effect.forkChild(
						client.withTransaction((tx) =>
							Effect.gen(function* () {
								yield* tx.run(increment);
								yield* Deferred.succeed(written, undefined);
								return yield* Effect.never;
							}),
						),
					);
					yield* Deferred.await(written);
					expect(yield* Effect.promise(outside)).toBe(0);
					yield* Fiber.interrupt(fiber);
				}),
			);
			expect(await outside()).toBe(0);
			const outsider = makeClient(another)
				.run(increment)
				.pipe(Effect.timeout('1 second'));
			expect(await Effect.runPromise(outsider)).toBe(1);
		});

		it('maps the SDK transaction’s slot responses with server timing', async () => {
			const signal = new AbortController().signal;
			const handle = await sdkTransport(engine.db).begin?.(signal);
			if (handle === undefined)
				throw new Error('missing SDK transaction method');
			try {
				const slots = await handle.send(
					{
						mode: 'query',
						sql: inspect.sql,
						bindings: {},
						parts: [requestPart(inspect, {}, 0, 1)],
					},
					signal,
				);
				expect(slots).toHaveLength(1);
				expect(slots[0]?.ok).toBe(true);
				expect(Duration.isDuration(slots[0]?.server)).toBe(true);
			} finally {
				await handle.cancel();
			}
		});
	},
);

describe.skipIf(!engineConfigured || interactiveTransactions)(
	'interactive transactions over HTTP',
	() => {
		it('returns StatementUnsupported without invoking the body', async () => {
			const engine = await startEngine();
			try {
				const result = await Effect.runPromise(
					Effect.flip(
						makeClient(engine.db).withTransaction(() =>
							Effect.die('HTTP invoked the transaction body'),
						),
					),
				);
				expect(result).toBeInstanceOf(StatementUnsupported);
				expect(result).toMatchObject({
					feature: 'interactive transaction',
					cause: expect.any(UnsupportedCapability),
				});
			} finally {
				await engine.stop();
			}
		});
	},
);
