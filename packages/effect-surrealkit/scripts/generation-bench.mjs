/** Linux CI. Count fs/promises calls in a separate preload pass, never
 * in timed processes. Side 0 is rc.8, side 1 is the current build. */
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import * as fs from 'node:fs';
import io from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

// Relative pilot MAD rounded up at the 75th percentile. Review noisy
// measurements separately from deterministic output and operation checks.
const limits = { wallMs: 20, cpuMs: 10, rssKiB: 5 };
const inputs = [
	[
		'test/fixtures/members/members.v2.json',
		'viewer.ts',
		7,
		'fe2bf631190082c65ede3790b3dea0660b8a9e07ce30c2d281a73ba5780377e2',
	],
	[
		'test/fixtures/scripts/schema.v2.json',
		'account.ts',
		11,
		'fa3837f0fcb0873cc441208e7f458f41f7727b8d366e37119f729611c0810dbc',
	],
	[
		'../../crates/surrealkit/tests/fixtures/typegen_corpus/compiled/corpus.v2.json',
		'reading.ts',
		34,
		'de0b2b9115a1ae60af3efe759d1b8635708ff239e367c5cce1dd95a013240bcf',
	],
];
const sha = (data) => createHash('sha256').update(data).digest('hex');
const text = (path) => fs.readFileSync(path, 'utf8');
const version = (name) =>
	JSON.parse(text(`node_modules/${name}/package.json`)).version;

function instrument() {
	const counts = { mkdir: 0, writeFile: 0, rename: 0, rm: 0 };
	for (const op of Object.keys(counts)) {
		const call = io[op];
		io[op] = (...args) => {
			counts[op]++;
			return call(...args);
		};
	}
	syncBuiltinESMExports();
	process.on('exit', () => fs.writeFileSync(1, JSON.stringify(counts)));
}

function snapshot(out, side) {
	const rows = [];
	for (const file of fs.readdirSync(out).sort()) {
		const bytes = fs.readFileSync(join(out, file));
		if (side === 1) rows.push([file, sha(bytes)]);
		else if (file !== 'manifest.ts') {
			// Only optional Create fields changed their codec in rc.9.
			const normalized = bytes
				.toString()
				.replace(
					/^export const [A-Za-z0-9_]+Create = Schema\.Struct[\s\S]*?^export type /gm,
					(block) =>
						block.replaceAll(
							'Schema.optionalKey(',
							'SurrealSchema.createKey(',
						),
				);
			rows.push([file, sha(normalized)]);
		} else {
			// Only the emitter release and advertised SDK peer may change.
			const normalized = bytes
				.toString()
				.replace('version: "1.0.0-rc.8"', 'version: "1.0.0-rc.10"')
				.replace(
					'surrealdb: "3.0.0-alpha.7"',
					'surrealdb: "3.0.0-alpha.11"',
				);
			rows.push([file, sha(normalized)]);
		}
	}
	return rows;
}

function measure(args, stats) {
	const cmd = ['-o', stats, '-f', '%U %S %M', process.execPath, ...args];
	const start = performance.now();
	execFileSync('/usr/bin/time', cmd, {
		env: { ...process.env, LC_ALL: 'C' },
		stdio: 'pipe',
	});
	const wallMs = performance.now() - start;
	const [user, sys, rssKiB] = text(stats).trim().split(' ').map(Number);
	const cpuMs = Math.round((user + sys) * 1000);
	assert(cpuMs > 0 && rssKiB > 0);
	return { wallMs, cpuMs, rssKiB };
}

function summarize(input, step, pairs) {
	for (const [metric, limit] of Object.entries(limits)) {
		const deltas = pairs
			.map(([a, b]) => 100 * (b[metric] / a[metric] - 1))
			.sort((a, b) => a - b);
		const median = (deltas[2] + deltas[3]) / 2;
		const [min, max] = [deltas[0], deltas[5]];
		const status =
			median > limit
				? 'review'
				: max >= limit
					? 'inconclusive'
					: 'within';
		console.log(input, step, metric, { median, min, max, limit, status });
	}
}

function compare(tmp, [input, edit, files, hash]) {
	assert.equal(sha(fs.readFileSync(input)), hash);
	const samples = { cold: [], check: [], repair: [] };
	let expected;
	// One counting pass, then six alternating AB/BA pairs.
	for (let pair = -1; pair < 6; pair++) {
		for (const side of pair % 2 === 1 ? [1, 0] : [0, 1]) {
			const out = join(tmp, `out-${files}-${pair}-${side}`);
			const cli = join(tmp, `${side}.mjs`);
			const args = [
				cli,
				'--input',
				input,
				'--store',
				'benchmark',
				'--out',
				out,
			];
			if (files === 34)
				args.push(
					'--acknowledge',
					'object-without-fields=The corpus deliberately contains an empty object on kinds.',
				);
			for (const [step, pairs] of Object.entries(samples)) {
				if (step === 'repair')
					fs.appendFileSync(join(out, edit), '// stale\n');
				const cmd = step === 'check' ? [...args, '--check'] : args;
				if (pair < 0) {
					const preload = ['--import', import.meta.url, ...cmd];
					const counts = JSON.parse(
						execFileSync(process.execPath, preload, {
							stdio: 'pipe',
						}),
					);
					const writes = { cold: files, check: 0, repair: 1 }[step];
					const mkdir = writes === 0 ? 0 : 1;
					console.log(input, step, side, counts);
					assert.deepEqual(counts, {
						mkdir,
						writeFile: writes,
						rename: writes,
						rm: 0,
					});
				} else {
					const row = measure(cmd, join(tmp, 'stats'));
					pairs[pair] ??= [];
					pairs[pair][side] = row;
					console.log(
						JSON.stringify({ input, step, pair, side, ...row }),
					);
				}
				const actual = snapshot(out, side);
				expected ??= actual;
				assert.equal(actual.length, files);
				assert.deepEqual(actual, expected);
			}
		}
	}
	for (const [step, pairs] of Object.entries(samples))
		summarize(input, step, pairs);
}

function benchmark(tmp) {
	const baseline = fs.readFileSync(process.argv[2]);
	const current = fs.readFileSync('dist/cli.js');
	assert.equal(
		sha(baseline),
		'd9b21730ae6cd7dd2c6a3a09dd592e3ea43b97ba198e24a65c1f5ed25ad3072d',
	);
	assert.equal(version('surrealdb'), '3.0.0-alpha.11');
	assert.equal(version('effect'), '4.2.1');
	console.log(process.version, sha(baseline), sha(current), limits);
	fs.symlinkSync(resolve('node_modules'), join(tmp, 'node_modules'), 'dir');
	fs.writeFileSync(join(tmp, '0.mjs'), baseline);
	fs.writeFileSync(join(tmp, '1.mjs'), current);
	for (const input of inputs) compare(tmp, input);
}
if (import.meta.filename !== process.argv[1]) instrument();
else {
	const tmp = fs.mkdtempSync(join(tmpdir(), 'kit-generation-'));
	try {
		benchmark(tmp);
	} finally {
		fs.rmSync(tmp, { recursive: true, force: true });
	}
}
