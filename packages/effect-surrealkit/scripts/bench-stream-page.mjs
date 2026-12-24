// node scripts/bench-stream-page.mjs [other-built-package-root]
// Fresh process per arm and pair. No database, installation or build.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, realpathSync } from 'node:fs';
import { createRequire, findPackageJSON } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { getHeapStatistics } from 'node:v8';

const pageSize = 150_000;
const manifest = (file) => JSON.parse(readFileSync(file, 'utf8'));
const allocated = () => {
	const bytes = getHeapStatistics().total_allocated_bytes;
	assert(
		Number.isSafeInteger(bytes),
		'Requires V8 total_allocated_bytes (Node 26)',
	);
	return bytes;
};

async function measure(root) {
	const file = join(root, 'package.json');
	const pkg = manifest(file);
	assert.equal(pkg.name, 'effect-surrealkit');
	const resolve = createRequire(file).resolve;
	const peer = (name) => import(pathToFileURL(resolve(name)));
	const kit = (key) =>
		import(pathToFileURL(join(root, pkg.exports[key].import)));
	const { Effect, Layer, Schema, Stream } = await peer('effect');
	const { Capability, Surreal } = await peer('surrealdb');
	const { layer } = await peer('surrealdb/testing');
	const { Int } = await kit('.');
	const { fromSurreal } = await kit('./client');
	const { make } = await kit('./statement');
	const rows = make({
		name: 'native rows',
		sql: 'SELECT n FROM item;',
		params: {},
		result: Schema.Array(Schema.Struct({ n: Int })),
		writes: false,
	});

	async function read(one) {
		const batch = Array.from({ length: pageSize }, (_, n) => ({ n }));
		if (one)
			Object.defineProperty(batch, 1, {
				get: () => assert.fail('read past demand'),
			});
		let sent = 0,
			seen = 0,
			firstMs;
		const startBytes = allocated();
		const start = performance.now();
		await Effect.runPromise(
			Effect.gen(function* () {
				const cap = yield* Capability.Streaming;
				const client = yield* fromSurreal.pipe(
					Effect.provideService(Capability.Streaming, {
						...cap,
						stream: () => {
							sent++;
							return Stream.make(
								{
									kind: 'rows',
									statement: 0,
									batch: 0,
									rows: batch,
								},
								{ kind: 'finished', statement: 0, batch: 1 },
							);
						},
					}),
				);
				const source = client.stream(rows);
				yield* Stream.runForEach(
					one ? Stream.take(source, 1) : source,
					(row) =>
						Effect.sync(() => {
							firstMs ??= performance.now() - start;
							assert.equal(row.n, seen++);
						}),
				);
			}).pipe(
				Effect.provide(
					Surreal.layer().pipe(Layer.provideMerge(layer())),
				),
			),
		);
		const totalMs = performance.now() - start;
		const bytes = allocated() - startBytes;
		assert.equal(seen, one ? 1 : pageSize);
		assert.equal(sent, 1);
		return { firstMs, totalMs, bytes };
	}
	const version = (name) =>
		manifest(findPackageJSON(name, pathToFileURL(file))).version;
	return {
		kit: pkg.version,
		sdk: version('surrealdb'),
		effect: version('effect'),
		cold: await read(true),
		full: await read(false),
	};
}

function median(numbers) {
	numbers.sort((a, b) => a - b);
	const i = numbers.length / 2;
	return (numbers[i - 1] + numbers[i]) / 2;
}

if (process.argv[2] === '--sample') {
	console.log(JSON.stringify(await measure(process.argv[3])));
} else {
	assert(
		process.argv.length <= 3,
		'Expected at most one comparison package root',
	);
	const roots = { current: realpathSync(join(import.meta.dirname, '..')) };
	if (process.argv[2]) roots.baseline = realpathSync(process.argv[2]);
	const samples = [];
	for (let pair = 0; pair < 10; pair++) {
		const order = Object.keys(roots);
		if (pair % 2) order.reverse();
		for (const arm of order) {
			const result = execFileSync(
				process.execPath,
				[import.meta.filename, '--sample', roots[arm]],
				{ encoding: 'utf8', timeout: 120_000 },
			);
			samples.push({ pair, arm, ...JSON.parse(result) });
		}
	}
	const medians = {};
	for (const arm of Object.keys(roots)) {
		const runs = samples.filter((s) => s.arm === arm);
		for (const run of runs) {
			assert.equal(run.kit, runs[0].kit);
			assert.equal(run.sdk, samples[0].sdk);
			assert.equal(run.effect, samples[0].effect);
		}
		medians[arm] = {};
		for (const mode of ['cold', 'full']) {
			medians[arm][mode] = Object.fromEntries(
				['firstMs', 'totalMs', 'bytes'].map((key) => [
					key,
					median(runs.map((run) => run[mode][key])),
				]),
			);
		}
	}
	console.log(
		JSON.stringify(
			{ node: process.version, pageSize, medians, samples },
			null,
			2,
		),
	);
}
