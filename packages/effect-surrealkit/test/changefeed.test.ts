import { Effect } from 'effect';
import { AccessName, Database, Namespace, Surreal } from 'surrealdb';
import { expect, it } from 'vitest';
import {
	type Checkpoint,
	type CheckpointStore,
	type Commit,
	checkpoint,
	type Feed,
	poll,
} from '../src/changefeed/index.js';
import { connectUrl, type Engine, startEngine, startWriter } from './engine.js';
import { ViewerTable } from './golden/members/viewer.js';

type ViewerFeed = Feed<typeof ViewerTable>;
function fixture(engine: Engine): ViewerFeed {
	const scope = {
		endpoint: 'fixture',
		namespace: engine.namespace,
		database: engine.namespace,
		principal: 'reader',
		policy: 'v1',
		schemaDigest: 'synthetic',
		generation: 'first',
		consumer: 'example',
	};
	return {
		scope,
		table: ViewerTable,
		definition: {
			name: 'viewer',
			changefeed: { expiry: '1h', includeOriginal: true },
		},
		current: () => scope,
	};
}
async function seed(engine: Engine, feed: ViewerFeed) {
	await engine.db.query(
		'DEFINE TABLE viewer SCHEMAFULL CHANGEFEED 1h INCLUDE ORIGINAL PERMISSIONS NONE; DEFINE FIELD name ON viewer TYPE string;',
	);
	const [rows] = await engine.db.query<[{ versionstamp: bigint }[]]>(
		'SHOW CHANGES FOR TABLE viewer SINCE 0 LIMIT 1',
	);
	const stamp = rows[0]?.versionstamp;
	if (typeof stamp !== 'bigint') throw new Error('missing definition stamp');
	return Effect.runPromise(checkpoint(feed.scope, feed.table, stamp));
}
function journal(initial: Checkpoint) {
	let saved = JSON.stringify(initial);
	const batches: Commit<typeof ViewerTable>[] = [];
	const store: CheckpointStore<typeof ViewerTable> = {
		load: () => Effect.sync(() => JSON.parse(saved)),
		commit: (batch) =>
			Effect.sync(() => {
				if (saved !== JSON.stringify(batch.previous))
					return 'conflict' as const;
				batches.push(batch);
				saved = JSON.stringify(batch.next);
				return 'committed' as const;
			}),
	};
	return { store, batches };
}
it('resumes at complete table commits, detects missing anchors and never changes transport', async () => {
	const engine = await startEngine();
	try {
		const feed = fixture(engine);
		const { db } = engine;
		if (!/^(surrealdb-)?4\.0\.2$/u.test(engine.version)) {
			await expect(
				db.runEffect(
					Effect.flip(
						poll(feed, {
							load: () =>
								Effect.die(
									'unsupported reader reached storage',
								),
							commit: () => Effect.die('unexpected commit'),
						}),
					),
				),
			).resolves.toMatchObject({ reason: 'unsupported' });
			return;
		}
		const initial = await seed(engine, feed);
		if (engine.rpcUrl && engine.transport === 'ws')
			await checkRecordSession(engine, engine.rpcUrl, feed, initial);
		const { store, batches } = journal(initial);
		// Simulate the same endpoint reporting a different engine during storage.
		let loaded = false;
		const switched = Effect.gen(function* () {
			const connection = yield* Surreal;
			const reader = poll(feed, {
				...store,
				load: () =>
					Effect.sync(() => {
						loaded = true;
						return initial;
					}),
			});
			return yield* Effect.provideService(reader, Surreal, {
				...connection,
				version: Effect.suspend(() =>
					loaded
						? Effect.succeed('surrealdb-3.3.5')
						: connection.version,
				),
			});
		});
		await expect(
			db.runEffect(Effect.flip(switched)),
		).resolves.toMatchObject({
			reason: 'unsupported',
		});
		expect(batches).toHaveLength(0);
		// The final version read protects both idle and advancing polls.
		const changedAfterQuery = async () => {
			const check = Effect.gen(function* () {
				const connection = yield* Surreal;
				let reads = 0;
				return yield* Effect.provideService(
					poll(feed, store),
					Surreal,
					{
						...connection,
						version: Effect.suspend(() =>
							++reads === 3
								? Effect.succeed('surrealdb-3.3.5')
								: connection.version,
						),
					},
				);
			});
			await expect(
				db.runEffect(Effect.flip(check)),
			).resolves.toMatchObject({
				reason: 'unsupported',
			});
			expect(batches).toHaveLength(0);
		};
		await changedAfterQuery();
		const step = poll(feed, store);
		let active = true;
		const changed = poll(
			{ ...feed, current: () => (active ? feed.scope : undefined) },
			{
				...store,
				load: () =>
					Effect.sync(() => {
						active = false;
						return initial;
					}),
			},
		);
		await expect(db.runEffect(Effect.flip(changed))).resolves.toMatchObject(
			{ reason: 'scope' },
		);
		await db.query(
			"DEFINE TABLE aux CHANGEFEED 1h; BEGIN; CREATE viewer:a SET name='a'; CREATE aux:x; CREATE viewer:b SET name='b'; COMMIT; UPDATE viewer:a SET name='new'; DELETE viewer:b;",
		);
		await expect(
			db.runEffect(
				Effect.flip(
					poll(feed, {
						...store,
						commit: () => Effect.succeed('conflict' as const),
					}),
				),
			),
		).resolves.toMatchObject({ reason: 'conflict' });
		expect(batches).toHaveLength(0);
		await changedAfterQuery();
		const unavailable = poll(feed, {
			...store,
			commit: () => Effect.fail('offline' as const),
		});
		expect(await db.runEffect(Effect.flip(unavailable))).toBe('offline');
		expect(batches).toHaveLength(0);
		await expect(db.runEffect(step)).resolves.toMatchObject({
			state: 'advanced',
		});
		expect(batches[0]?.changes).toMatchObject([
			{ _tag: 'Upsert', row: { name: 'a' } },
			{ _tag: 'Upsert', row: { name: 'b' } },
		]);
		const replacement = await startWriter(engine);
		try {
			const resume = () =>
				replacement
					? replacement.runEffect(poll(feed, store))
					: db.runEffect(poll(feed, store));
			await resume();
			await resume();
			await expect(resume()).resolves.toMatchObject({ state: 'idle' });
		} finally {
			await replacement?.close();
		}
		expect(batches[1]?.changes).toMatchObject([
			{ _tag: 'Upsert', row: { name: 'new' } },
		]);
		expect(batches[2]?.changes).toMatchObject([
			{ _tag: 'Delete', original: { name: 'b' } },
		]);
		expect(batches).toHaveLength(3);
		for (const [saved, reason] of [
			[undefined, 'uninitialized'],
			[{ ...initial, stamp: '1' }, 'continuity'],
			[{ ...initial, stamp: '2; RETURN true' }, 'checkpoint'],
			[{ ...initial, partition: 'another' }, 'checkpoint'],
		] as const) {
			const attempt = poll(feed, {
				...store,
				load: () => Effect.succeed(saved),
			});
			await expect(
				db.runEffect(Effect.flip(attempt)),
			).resolves.toMatchObject({ reason });
		}
		await expect(
			db.runEffect(
				Effect.flip(poll({ ...feed, current: () => undefined }, store)),
			),
		).resolves.toMatchObject({ reason: 'scope' });
		await expect(
			db.runEffect(
				Effect.flip(
					poll({ ...feed, definition: { name: 'viewer' } }, store),
				),
			),
		).resolves.toMatchObject({ reason: 'schema' });
		await db.query(
			'REMOVE TABLE viewer; DEFINE TABLE viewer SCHEMAFULL CHANGEFEED 1h INCLUDE ORIGINAL',
		);
		await expect(db.runEffect(Effect.flip(step))).resolves.toMatchObject({
			reason: 'schema',
		});
		expect(batches).toHaveLength(3);
	} finally {
		await engine.stop();
	}
});

async function checkRecordSession(
	engine: Engine,
	rpc: string,
	feed: ViewerFeed,
	initial: Checkpoint,
) {
	const { store, batches } = journal(initial);
	await engine.db.query(`
    DEFINE TABLE reader SCHEMALESS;
    CREATE reader:one;
    DEFINE ACCESS synthetic ON DATABASE TYPE RECORD
      SIGNIN (SELECT * FROM reader:one WHERE $check='fixture')
      DURATION FOR SESSION 2s;

  `);
	const record = await connectUrl(rpc);
	try {
		const namespace = Namespace(engine.namespace),
			database = Database(engine.namespace);
		await record.sdk.signin({
			namespace,
			database,
			access: AccessName('synthetic'),
			variables: { check: 'fixture' },
		});
		await record.sdk.use({ namespace, database });
		expect(await record.query('RETURN $auth.id != NONE')).toEqual([true]);
		const attempt = () => record.runEffect(Effect.flip(poll(feed, store)));
		expect(await attempt()).toMatchObject({
			_tag: 'SurrealNotAllowedError',
		});
		await new Promise((resolve) => setTimeout(resolve, 4100));
		expect(await attempt()).toMatchObject({
			_tag: 'SurrealNotAllowedError',
			details: { kind: 'Auth', details: { kind: 'SessionExpired' } },
		});
		expect(batches).toHaveLength(0);
	} finally {
		await record.close();
	}
}
