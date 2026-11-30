import { describe, expect, it } from 'vitest';

import {
	isRefName,
	manifestProblems,
	parseArgs,
	refManifest,
	refNames,
} from '../scripts/package-ref.js';

const commit = '0123456789abcdef0123456789abcdef01234567';

describe('package-ref', () => {
	it('reads a commit and a tag, in any order', () => {
		expect(parseArgs(['HEAD'])).toEqual({
			ok: true,
			ref: 'HEAD',
			tag: undefined,
		});
		expect(parseArgs(['--tag', 'x', 'HEAD'])).toEqual({
			ok: true,
			ref: 'HEAD',
			tag: 'x',
		});
		expect(parseArgs([])).toEqual({
			ok: false,
			problem: 'a commit is needed',
		});
		expect(parseArgs(['HEAD', '--tag'])).toMatchObject({ ok: false });
		expect(parseArgs(['HEAD', 'main'])).toMatchObject({ ok: false });
		expect(parseArgs(['HEAD', '--push'])).toMatchObject({ ok: false });
	});

	it('names a released alpha and an unreleased commit', () => {
		expect(refNames('1.0.0-rc.3', commit)).toEqual({
			released: 'effect-surrealkit-1.0.0-rc.3',
			unreleased: 'effect-surrealkit-1.0.0-rc.3-0123456789ab',
		});
		expect(
			isRefName('effect-surrealkit-1.0.0-rc.3', '1.0.0-rc.3', commit),
		).toBe(true);
		expect(
			isRefName(
				'effect-surrealkit-1.0.0-rc.3-0123456789ab',
				'1.0.0-rc.3',
				commit,
			),
		).toBe(true);
		expect(
			isRefName('effect-surrealkit-1.0.0-alpha.1', '1.0.0-rc.3', commit),
		).toBe(false);
		expect(
			isRefName('effect-surrealkit-1.0.0-rc.3', '1.0.0-rc.3', 'HEAD'),
		).toBe(false);
	});

	it('refuses an install script and a dependency not from npm', () => {
		expect(
			manifestProblems({
				scripts: { prepare: 'tsup' },
				peerDependencies: { surrealdb: '^3.0.0-alpha.3' },
				dependencies: {
					a: 'workspace:^',
					b: 'github:benpsnyder/surrealdb.js#x',
					c: '../c',
				},
			}),
		).toEqual([
			'scripts.prepare runs on install',
			'dependencies.a is workspace:^, not from npm',
			'dependencies.b is github:benpsnyder/surrealdb.js#x, not from npm',
			'dependencies.c is ../c, not from npm',
		]);
	});

	it('packs the manifest without its scripts and development dependencies', () => {
		const packed = refManifest({
			name: 'effect-surrealkit',
			scripts: { prepare: 'tsup' },
			devDependencies: { surrealdb: 'github:benpsnyder/surrealdb.js#x' },
			peerDependencies: { surrealdb: '^3.0.0-alpha.3' },
		});
		expect(packed).toEqual({
			name: 'effect-surrealkit',
			peerDependencies: { surrealdb: '^3.0.0-alpha.3' },
		});
		expect(manifestProblems(packed)).toEqual([]);
	});
});
