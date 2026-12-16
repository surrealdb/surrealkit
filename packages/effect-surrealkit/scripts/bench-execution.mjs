// One fresh Node process per arm. The service and strict native codec are identical.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { getHeapStatistics } from 'node:v8';
import { Effect, Redacted, Schedule, Schema, Stream } from 'effect';
import * as Kit from 'effect-surrealkit';
import { make } from 'effect-surrealkit/client';
import { make as statement } from 'effect-surrealkit/statement';
import {
	Database,
	DateTime,
	Namespace,
	RecordId,
	Surreal,
	Uuid,
} from 'surrealdb';
import { SurrealClient } from 'surrealdb/promise';
import { localServer } from './server.mjs';

const quick = process.env.PILOT === '1';
const waits = quick ? [0, 10] : [0, 10, 40];
const sizes = quick ? [1, 128] : [1, 128, 1024];
const reps = quick ? 2 : 20,
	pairs = quick ? 1 : 5;
const schema = Schema.Struct({
	id: Kit.RecordIdFor('doc'),
	n: Kit.Int,
	at: Kit.DateTime,
	amount: Kit.Decimal,
	big: Kit.Int64,
	uuid: Kit.Uuid,
	bytes: Kit.Bytes,
});
const projected = Schema.Array(schema);
const decode = Schema.decodeUnknownEffect(projected);
const single = Schema.decodeUnknownEffect(schema);
const strict = { onExcessProperty: 'error' };
const sql =
	'SELECT id,n,at,amount,big,uuid,bytes FROM doc ORDER BY n ASC LIMIT $size;';
const read = statement({
	name: 'native projection',
	sql,
	params: { size: Kit.Int },
	result: projected,
	writes: false,
});
const rows = Array.from({ length: Math.max(...sizes) }, (_, n) => ({
	id: new RecordId('doc', n + 1),
	n,
	at: DateTime.fromEpochNanoseconds(1735689600123456789n + BigInt(n)),
	amount: Kit.decimalFromString('123456.1234567890123456789'),
	big: 2n ** 63n - 1n - BigInt(n),
	uuid: new Uuid('018f2c80-5b77-7a52-8f1a-4a3c8c1c5d11'),
	bytes: new Uint8Array([0, n % 256, 127, 255]),
}));
function verify(answer, n) {
	assert.equal(answer.length, n);
	for (let i = 0; i < n; i++) {
		const row = answer[i],
			source = rows[i];
		assert.equal(row.n, i);
		assert(
			row.id.equals(source.id) &&
				row.at.equals(source.at) &&
				row.uuid.equals(source.uuid),
		);
		assert.equal(row.big, source.big);
		assert.equal(row.amount.toString(), source.amount.toString());
		assert.deepEqual(row.bytes, source.bytes);
	}
}
const allocated = () => getHeapStatistics().total_allocated_bytes;
const rss = () => process.resourceUsage().maxRSS;
async function arm(ws, variant, mode, pair) {
	assert.match(ws, /^ws:\/\/127\.0\.0\.1:\d+$/);
	assert.equal(process.platform, 'linux');
	assert(['kit', 'sdk'].includes(variant));
	assert(['run', 'stream'].includes(mode));
	assert.match(pair, /^\d+(?:_(?:base|next))?$/u);
	assert(
		Number.isFinite(allocated()),
		'Use a Node release exposing V8 total_allocated_bytes',
	);
	assert.throws(() =>
		Schema.decodeUnknownSync(schema)({ ...rows[0], extra: 'no' }, strict),
	);
	let active;
	class TimedSocket extends WebSocket {
		send(data) {
			const trial = active;
			if (!trial) return super.send(data);
			trial.sends++;
			const start = performance.now();
			const send = () => {
				trial.observedDelayMs = performance.now() - start;
				super.send(data);
			};
			if (trial.delayMs === 0) send();
			else setTimeout(send, trial.delayMs);
		}
	}
	const db = await SurrealClient.connect(ws, {
		reconnect: Schedule.recurs(0),
		transport: {
			dial: (url, protocols) => new TimedSocket(url, [...protocols]),
			heartbeat: { interval: 0, timeout: 10000 },
		},
	});
	try {
		await db.signin({ username: 'root', password: Redacted.make('root') });
		const version = await db.version();
		assert.equal(version, `surrealdb-${process.env.EXPECTED_SERVER}`);
		const scope = `trial_${variant}_${mode}_${pair}`;
		await db.query(
			`DEFINE NAMESPACE ${scope}; USE NS ${scope}; DEFINE DATABASE bench;`,
		);
		await db.use({
			namespace: Namespace(scope),
			database: Database('bench'),
		});
		await db.query(
			'DEFINE TABLE doc TYPE NORMAL SCHEMALESS PERMISSIONS NONE',
		);
		await db.query('INSERT INTO doc $rows RETURN NONE', {
			bindings: { rows },
		});
		const kit = make(db);
		const records = [];
		async function run(size, delayMs, stage) {
			const trial = {
				stage,
				size,
				delayMs,
				sends: 0,
				observedDelayMs: 0,
			};
			let first;
			const before = allocated();
			active = trial;
			const start = performance.now();
			let answer;
			if (mode === 'run') {
				answer =
					variant === 'kit'
						? await Effect.runPromise(kit.run(read, { size }))
						: await db.runEffect(
								Effect.gen(function* () {
									const sdk = yield* Surreal;
									const [raw] = yield* sdk.query(sql, {
										bindings: { size },
									});
									return yield* decode(raw, strict);
								}),
							);
			} else {
				answer = [];
				const stream =
					variant === 'kit'
						? kit.stream(read, { size })
						: Stream.unwrap(
								Effect.map(Effect.service(Surreal), (sdk) =>
									Stream.mapEffect(
										sdk.queryRows(sql, {
											bindings: { size },
										}),
										(row) => single(row, strict),
									),
								),
							);
				const collect = Stream.runForEach(stream, (row) =>
					Effect.sync(() => {
						first ??= performance.now() - start;
						answer.push(row);
					}),
				);
				if (variant === 'kit') await Effect.runPromise(collect);
				else await db.runEffect(collect);
			}
			const elapsedMs = performance.now() - start;
			active = undefined;
			const allocationBytes = allocated() - before;
			assert(allocationBytes > 0);
			assert.equal(trial.sends, 1);
			verify(answer, size);
			if (stage !== 'warmup')
				records.push({
					...trial,
					elapsedMs,
					allocationBytes,
					firstMs: first ?? elapsedMs,
					peakRssKiB: rss(),
				});
		}
		globalThis.gc();
		await run(1, 0, 'cold');
		for (const size of sizes) {
			for (let w = 0; w < 3; w++) await run(size, 0, 'warmup');
			for (const delayMs of waits) {
				globalThis.gc();
				for (let i = 0; i < reps; i++) await run(size, delayMs, 'warm');
			}
		}
		return {
			variant,
			mode,
			pair,
			node: process.version,
			version,
			records,
			peakRssKiB: rss(),
		};
	} finally {
		await db.close();
	}
}
if (process.argv[2] === 'arm') {
	console.log(JSON.stringify(await arm(...process.argv.slice(3))));
} else
	await localServer(async ({ ws }) => {
		for (let pair = 0; pair < pairs; pair++)
			for (const mode of ['run', 'stream']) {
				for (const variant of pair % 2 === 0
					? ['sdk', 'kit']
					: ['kit', 'sdk']) {
					const result = spawnSync(
						process.execPath,
						[
							'--expose-gc',
							fileURLToPath(import.meta.url),
							'arm',
							ws,
							variant,
							mode,
							String(pair),
						],
						{
							encoding: 'utf8',
							timeout: 240000,
							maxBuffer: 2 ** 24,
						},
					);
					if (result.status !== 0)
						throw new Error(result.stderr || String(result.error));
					const data = JSON.parse(result.stdout);
					assert.equal(
						data.records.length,
						1 + sizes.length * waits.length * reps,
					);
					console.log(JSON.stringify(data));
				}
			}
	});
