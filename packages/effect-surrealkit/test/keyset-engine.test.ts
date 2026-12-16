import { mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Deferred, Effect, Fiber, Schema } from 'effect';
import { expect, it } from 'vitest';
import { run } from '../src/client/index.js';
import { Int, RecordIdFor, String as Text } from '../src/index.js';
import { and, eq, gt, lte, param, select } from '../src/statement/index.js';
import { expectKeyRange, explain } from '../src/testing/index.js';
import { startEngine } from './engine.js';
import { recordUserLayer } from './record-session.js';

// The writer seals a dense, immutable prefix per zone before advertising
// 'high'. Later inserts may run concurrently only above that bound.
const id = RecordIdFor('ledger', { key: Schema.Tuple([Text, Int]) });
const ledger = {
	name: 'ledger',
	id,
	select: Schema.Struct({ id, zone: Text, ordinal: Int, body: Text }),
} as const;
const statement = select(ledger)
	.where((row) =>
		and(
			eq(row.zone, param('zone', Text)),
			gt(row.ordinal, param('lower', Int)),
			lte(row.ordinal, param('high', Int)),
		),
	)
	.orderBy((row) => row.ordinal)
	.limit(3)
	.build('ledger page', { writes: false });

const Checkpoint = Schema.fromJsonString(
	Schema.Struct({
		version: Schema.Literal(1),
		scope: Text,
		zone: Text,
		lower: Int,
		high: Int,
	}),
);
type Cursor = typeof Checkpoint.Type;
const restore = (
	raw: string,
	scope: string,
	zone: string,
	high: number,
	applied: number,
) => {
	const cursor = Schema.decodeUnknownSync(Checkpoint)(raw, {
		onExcessProperty: 'error',
	});
	if (
		cursor.scope !== scope ||
		cursor.zone !== zone ||
		cursor.high !== high ||
		cursor.lower !== applied ||
		cursor.lower < 0 ||
		cursor.lower > high
	)
		throw new Error('Invalid checkpoint scope or bounds');
	return cursor;
};
const verify = (
	cursor: Cursor,
	rows: ReadonlyArray<typeof ledger.select.Type>,
) => {
	const expected = Math.min(3, cursor.high - cursor.lower);
	if (
		rows.length !== expected ||
		rows.some(
			(row, i) =>
				row.zone !== cursor.zone ||
				row.ordinal !== cursor.lower + i + 1 ||
				row.id.id[0] !== cursor.zone ||
				row.id.id[1] !== row.ordinal,
		)
	)
		throw new Error(
			'Duplicate or missing ledger entry, refetch from a verified boundary',
		);
	return { ...cursor, lower: cursor.lower + expected };
};

it('resumes a sealed key prefix after interruption and rejects gaps', async () => {
	const dir = await mkdtemp(join(tmpdir(), 'kit-pages-'));
	try {
		const engine = await startEngine();
		try {
			const { db, namespace } = engine;
			const layer = recordUserLayer(engine);
			await db.query(
				'DEFINE TABLE ledger SCHEMAFULL; ' +
					(engine.majorVersion >= 4
						? 'DEFINE FIELD id ON ledger TYPE [zone:string, ordinal:int];'
						: 'DEFINE FIELD id ON ledger TYPE [string,int]; DEFINE FIELD zone ON ledger TYPE string READONLY VALUE record::id(id)[0]; DEFINE FIELD ordinal ON ledger TYPE int READONLY VALUE record::id(id)[1];') +
					' DEFINE FIELD body ON ledger TYPE string;',
			);
			const write = (zone: string, n: number) =>
				db
					.query(
						"CREATE type::record('ledger',[$zone,$n]) SET body=$s",
						{ zone, n, s: `entry${n}` },
					)
					.collect();
			for (const n of [3, 1, 4, 9, 5, 6, 8, 7, 2]) await write('east', n);
			await write('west', 2);
			const zone = 'east',
				high = 9,
				scope = JSON.stringify([
					engine.version,
					namespace,
					namespace,
					'owner',
					'ledger-v1',
				]);
			const file = join(dir, 'checkpoint');
			const save = async (cursor: Cursor) => {
				await writeFile(
					`${file}.new`,
					Schema.encodeSync(Checkpoint)(cursor),
				);
				await rename(`${file}.new`, file);
			};
			// Compare with independent sink progress before trusting the checkpoint.
			const load = async (applied: number) =>
				restore(
					await readFile(file, 'utf8'),
					scope,
					zone,
					high,
					applied,
				);
			const page = ({ lower, zone, high }: Cursor) =>
				run(statement, { lower, zone, high }).pipe(
					Effect.provide(layer),
				);
			const enumerate = async () => {
				const [answer] = await db.query('SELECT * FROM ledger');
				return Schema.decodeUnknownSync(Schema.Array(ledger.select))(
					answer,
				)
					.filter((r) => r.zone === zone)
					.sort((a, b) => a.ordinal - b.ordinal);
			};
			const initial = {
				version: 1,
				scope,
				zone,
				lower: 0,
				high,
			} as const;
			const first = await Effect.runPromise(page(initial));
			const seen = [...first];
			await save(verify(initial, first));
			const saved = await load(seen.length);
			const params = { zone, lower: saved.lower, high };
			const plan = await Effect.runPromise(
				explain(statement, params).pipe(Effect.provide(layer)),
			);
			if (engine.majorVersion >= 4) {
				await Effect.runPromise(
					expectKeyRange(statement, params, 'ledger').pipe(
						Effect.provide(layer),
					),
				);
				expect(plan.keyRanges).toEqual([
					{
						table: 'ledger',
						key: "zone = 'east'",
						range: 'ordinal > 3 AND ordinal <= 9',
					},
				]);
			} else {
				expect(plan.keyRanges).toEqual([]);
				expect(JSON.stringify(plan.plan)).toContain('TableScan');
			}
			const raw = await readFile(file, 'utf8');
			for (const mismatch of [
				{ ...saved, zone: 'west' },
				{ ...saved, scope: `${scope}x` },
				{ ...saved, high: 12 },
				{ ...saved, lower: 10 },
				{ ...saved, lower: 4 },
				{ ...saved, lower: 2 },
				{ ...saved, version: 2 },
			])
				expect(() =>
					restore(
						JSON.stringify(mismatch),
						scope,
						zone,
						high,
						seen.length,
					),
				).toThrow();
			expect(() => verify(saved, first)).toThrow(/Duplicate/);
			// Stop after fetching a page but before committing it. No timer decides ordering.
			const fetched = Deferred.makeUnsafe<void>();
			const interrupted = Effect.runFork(
				page(saved).pipe(
					Effect.tap(() => Deferred.succeed(fetched, undefined)),
					Effect.tap(() => Effect.never),
					Effect.flatMap((rows) =>
						Effect.promise(() => save(verify(saved, rows))),
					),
				),
			);
			try {
				await Effect.runPromise(
					Deferred.await(fetched).pipe(Effect.timeout('5 seconds')),
				);
				await write('east', 10);
			} finally {
				await Effect.runPromise(Fiber.interrupt(interrupted));
			}
			expect(await readFile(file, 'utf8')).toBe(raw);
			let resumed = await load(seen.length);
			for (const n of [11, 12]) {
				const [rows] = await Promise.all([
					Effect.runPromise(page(resumed)),
					write('east', n),
				]);
				const next = verify(resumed, rows);
				seen.push(...rows);
				await save(next);
				resumed = await load(seen.length);
			}
			expect(resumed.lower).toBe(high);
			expect(await Effect.runPromise(page(resumed))).toEqual([]);
			const independent = await enumerate();
			expect(independent.map((r) => r.ordinal)).toEqual([
				1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
			]);
			expect(seen).toEqual(independent.slice(0, high));
			// Breaking the sealed-prefix assumption must not silently skip a missing key.
			await db.query("DELETE ledger:['east',5]");
			expect(() =>
				verify(
					saved,
					independent.slice(3, 6).filter((r) => r.ordinal !== 5),
				),
			).toThrow(/missing/);
			expect(() => verify(saved, [])).toThrow(/missing/);
			const broken = await Effect.runPromise(page(saved));
			expect(broken.map((row) => row.ordinal)).toEqual([4, 6, 7]);
			expect(() => verify(saved, broken)).toThrow(/missing/);
			await write('east', 5);
			expect((await enumerate()).slice(0, high)).toEqual(seen);
		} finally {
			await engine.stop();
		}
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
});
