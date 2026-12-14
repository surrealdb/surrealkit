/**
 * The Node floor in `engines` is exercised: the CI jobs that run the suite
 * and the content mapper each run on it. The server the engine job starts has
 * the transport goldens and skip lists its lanes compare with.
 */
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

import { describe, expect, it } from 'vitest';

const packageRoot = join(import.meta.dirname, '..');
const workflow = readFileSync(
	join(
		packageRoot,
		'..',
		'..',
		'.github',
		'workflows',
		'effect-surrealkit-ci.yml',
	),
	'utf8',
);
const floor = (
	JSON.parse(readFileSync(join(packageRoot, 'package.json'), 'utf8')) as {
		engines: { node: string };
	}
).engines.node.replace(/^>=/u, '');

/** The text of each job, by its key under `jobs:`. */
const jobs = new Map<string, string>();
{
	const lines = workflow.split('\n');
	let name: string | undefined;
	for (const line of lines) {
		const key = /^ {4}([\w-]+):\s*$/u.exec(line);
		if (key !== null) {
			name = key[1] as string;
			jobs.set(name, '');
		} else if (name !== undefined)
			jobs.set(name, `${jobs.get(name)}${line}\n`);
	}
}

/** The Node versions a job's matrix lists, or its single `node-version`. */
const nodeVersions = (job: string): ReadonlyArray<string> => {
	const matrix = /^\s+node: \[(.*)\]\s*$/mu.exec(job);
	if (matrix !== null)
		return (matrix[1] as string)
			.split(',')
			.map((v) => v.trim().replace(/^"|"$/gu, ''));
	const single = /^\s+node-version: (\S+)\s*$/mu.exec(job);
	return single === null ? [] : [single[1] as string];
};

describe('the CI workflow', () => {
	it(`states the floor ${floor} in engines`, () => {
		expect(floor).toMatch(/^\d+\.\d+\.\d+$/u);
	});

	it.each([
		'check',
		'mapper',
	])('runs the %s job on the Node floor and on Node 24', (name) => {
		const job = jobs.get(name);
		expect(job).toBeDefined();
		expect(nodeVersions(job as string)).toEqual([floor, '24']);
		expect(job).toMatch(/node-version: \$\{\{ matrix\.node \}\}/u);
	});

	/**
	 * The engine job runs the suite over WebSocket and HTTP RPC against the
	 * server its matrix names. The transport matrix test reads the golden
	 * named by that server's exact version, and skips where there is none;
	 * `test:skips` reads the lists named by its major and minor version.
	 */
	const engine = jobs.get('engine') ?? '';
	const servers = /^\s+surrealdb: \[(.*)\]\s*$/mu
		.exec(engine)?.[1]
		?.split(',')
		.map((v) => v.trim().replace(/^"|"$/gu, ''));

	it('starts a released SurrealDB in the engine job', () => {
		expect(engine).toMatch(
			/image: surrealdb\/surrealdb:\$\{\{ matrix\.surrealdb \}\}/u,
		);
		expect(servers).toBeDefined();
		expect(servers).toEqual(expect.arrayContaining(['v3.3.5', 'v4.0.2']));
		for (const server of servers ?? [])
			expect(server).toMatch(/^v\d+\.\d+\.\d+$/u);
	});

	it.each(
		(servers ?? []).flatMap((server) =>
			['ws', 'http'].map((transport) => [server, transport] as const),
		),
	)('has the transport golden and the skip list the engine job reads on %s over %s', (server, transport) => {
		const version = server.replace(/^v/u, '');
		const minor = version.split('.').slice(0, 2).join('.');
		expect(
			existsSync(
				join(
					packageRoot,
					'test',
					'golden',
					'transports',
					`${version}-${transport}.json`,
				),
			),
			`test/golden/transports/${version}-${transport}.json`,
		).toBe(true);
		const lane = `remote-${minor}${transport === 'http' ? '-http' : ''}`;
		expect(
			existsSync(join(packageRoot, 'test', 'skips', `${lane}.txt`)),
			`test/skips/${lane}.txt`,
		).toBe(true);
	});
});
