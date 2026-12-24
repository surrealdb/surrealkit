// Read complete bench-execution.mjs JSON lines from stdin. Never pool cold and warm runs.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const runs = readFileSync(0, 'utf8').trim().split('\n').map(JSON.parse);
const stats = (values) => {
	const ordered = values.toSorted((a, b) => a - b);
	assert(ordered.length > 0 && ordered.every(Number.isFinite));
	const mid = Math.floor(ordered.length / 2);
	return {
		n: ordered.length,
		median:
			ordered.length % 2 === 1
				? ordered[mid]
				: (ordered[mid] + ordered[mid - 1]) / 2,
		p95:
			ordered.length >= 20
				? ordered[Math.ceil(0.95 * ordered.length) - 1]
				: null,
		min: ordered[0],
		max: ordered.at(-1),
	};
};
const summaries = [];
const { version, node } = runs[0];
assert(runs.every((run) => run.version === version && run.node === node));
for (const variant of ['sdk', 'kit'])
	for (const mode of ['run', 'stream']) {
		const series = runs.filter(
			(run) => run.mode === mode && run.variant === variant,
		);
		assert.deepEqual(
			series.map((r) => r.pair),
			['0', '1', '2', '3', '4'],
		);
		const peakRssKiB = stats(series.map((run) => run.peakRssKiB));
		const cells = [];
		for (const stage of ['cold', 'warm']) {
			for (const size of stage === 'cold' ? [1] : [1, 128, 1024])
				for (const delayMs of stage === 'cold' ? [0] : [0, 10, 40]) {
					const paired = series.map((run) =>
						run.records.filter(
							(r) =>
								r.stage === stage &&
								r.size === size &&
								r.delayMs === delayMs,
						),
					);
					const raw = paired.flat();
					assert(
						paired.every(
							(rows) =>
								rows.length === (stage === 'cold' ? 1 : 20),
						),
					);
					assert(
						raw.every(
							(r) =>
								r.sends === 1 &&
								r.allocationBytes > 0 &&
								r.firstMs <= r.elapsedMs,
						),
					);
					const metrics = {};
					for (const key of [
						'firstMs',
						'elapsedMs',
						'observedDelayMs',
						'allocationBytes',
					]) {
						metrics[key] = {
							...stats(raw.map((r) => r[key])),
							processMedians: paired.map(
								(rows) =>
									stats(rows.map((row) => row[key])).median,
							),
						};
					}
					cells.push({ stage, size, delayMs, metrics });
				}
		}
		summaries.push({ variant, mode, peakRssKiB, cells });
	}
console.log(JSON.stringify({ version, node, summaries }, null, 2));
