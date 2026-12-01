/**
 * Declaration emit of generated modules in a pnpm-style consumer. pnpm does not
 * hoist: `surrealdb` (a peer) is reachable from the consumer's own
 * node_modules, and from effect-surrealkit's directory in the virtual store,
 * never through a common ancestor. A declaration that needs an SDK type then
 * has a portable name for it only if the consumer's program resolves
 * `surrealdb` itself, so a fresh build (no tsbuildinfo) must report no TS2883.
 */
import {
	cpSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	realpathSync,
	rmSync,
	symlinkSync,
	writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import ts from 'typescript';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import { PEER_VERSIONS } from '../src/emitter/version.js';
import { runChild } from './child.js';
import { goldenDir } from './documents.js';

const pkg = join(import.meta.dirname, '..');
const modules = join(pkg, 'node_modules');
const link = (target: string, path: string) => {
	mkdirSync(join(path, '..'), { recursive: true });
	symlinkSync(target, path, 'junction');
};
const versionAt = (dir: string): string =>
	(
		JSON.parse(readFileSync(join(dir, 'package.json'), 'utf8')) as {
			version: string;
		}
	).version;

const statements = `import { Effect, Schema } from 'effect';
import * as SurrealSchema from 'effect-surrealkit';
import {
	analyze,
	fill,
	renderStatementModules,
	text,
} from 'effect-surrealkit/analyze';
import { bind, run, transaction } from 'effect-surrealkit/client';
import { math, string } from 'effect-surrealkit/functions';
import { expectIndex, fake, fakeLayer, memoryLayer, result } from 'effect-surrealkit/testing';
import {
	call,
	cast,
	codecOf,
	create,
	eq,
	param,
	part,
	readAs,
	select,
	sequence,
	update,
} from 'effect-surrealkit/statement';
import * as search from 'effect-surrealkit/statement';

import {
	DocTable,
	fn_greet,
	PersonCreate,
	PersonId,
	PersonMerge,
	PersonTable,
} from './index.js';

export const createPerson = create(PersonTable)
	.content(param('person', PersonCreate))
	.build();

export const listing = select(PersonTable)
	.where((row) => eq(row.email, param('email', SurrealSchema.String)))
	.project((row) => ({
		id: row.id,
		key: cast('string', row.id),
		city: row.address.city,
		greeting: call(fn_greet, row.name),
	}))
	.build();

const Email = SurrealSchema.String.pipe(Schema.brand('DirectoryEmail'));
const directory = readAs(PersonTable, Schema.Struct({ id: PersonId, email: Email }));
export const directoryLookup = select(directory)
    .where((row) => eq(row.email, param('email', codecOf(row.email))))
    .project((row) => ({ person: row.id, contact: row.email }))
    .build();

type Exact<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;
const exactBindings: Exact<typeof directoryLookup.params.email.Type, typeof Email.Type> = true;
const exactRows: Exact<typeof directoryLookup.result.Type, ReadonlyArray<{readonly person: typeof PersonId.Type; readonly contact: typeof Email.Type}>> = true;
void [exactBindings, exactRows];

const words = search.match(DocTable, 'body', param('terms', SurrealSchema.String), { ref: 1 });
const near = search.knn(DocTable, 'embedding', 'query', { k: 3, ef: 40 });
export const searched = search.evaluate(
	search.rrf(
		[
			select(DocTable).where(() => words).project((row) => ({ id: row.id, score: search.score(words) })).toExpr(),
			select(DocTable).where(() => near).project((row) => ({ id: row.id, distance: search.knnDistance(near) })).toExpr(),
		],
		{ limit: 10 },
	),
);

export const shouting = select(PersonTable)
	.where((row) => string.isEmail(row.email))
	.project((row) => ({
		loud: string.uppercase(row.name),
		size: string.len(row.name),
		tau: math.tau,
	}))
	.build();

export const rename = update(PersonTable, param('id', PersonId))
	.merge(param('changes', PersonMerge))
	.build();

export const guarded = sequence(
	part({
		sql: "IF $name = NONE { THROW 'No name' };",
		free: ['name'],
		throws: ['No name'],
	}),
).define({
	params: { name: SurrealSchema.String },
	result: Schema.Undefined,
});

export const filter = text({
	kind: 'part',
	sql: 'SELECT * FROM person WHERE __FILTER__;',
	holes: ['__FILTER__'],
	free: [],
	defines: [],
	provisional: true,
	slots: 1,
	throws: [],
});

export const filtered = fill(filter, { __FILTER__: 'name = $name' }).pipe(
	Effect.flatMap((sql) => analyze(sql)),
);

export const rendered = renderStatementModules({
	scopes: [{ name: 'people', files: [{ name: 'count', sql: 'RETURN 1;' }] }],
	importExtension: '.ts',
}).pipe(
	Effect.map(({ files, warnings }) => [files[0]?.path, warnings.length] as const),
	Effect.catchTag('StatementModulesError', (error) =>
		Effect.succeed([error.problems[0]?.text, 0] as const),
	),
);

// The testing subpath declares without \`@surrealdb/node\` installed.
export const scripted = fake({ 'select person': result([]) });
export const scriptedLayer = fakeLayer({});
export const memoryDatabase = memoryLayer({ schema: 'DEFINE TABLE person;' });
export const indexed = expectIndex(listing, { email: 'a@example.com' }, 'person_email');

export const program = (person: typeof PersonCreate.Type) =>
	Effect.gen(function* () {
		const rows = yield* run(listing, { email: person.email });
		const [made] = yield* transaction([
			bind(createPerson, { person }),
			bind(guarded, { name: person.name }),
		]);
		return { rows, made };
	});
`;

describe('declaration emit in a pnpm consumer', () => {
	let root = '';

	// The whole build, declarations included: about a minute on a loaded
	// runner, beyond the 60 s hookTimeout.
	beforeAll(async () => {
		const built = await runChild(
			process.execPath,
			[join(modules, 'tsup', 'dist', 'cli-default.js')],
			{ cwd: pkg },
		);
		expect(built.status, `${built.stdout}${built.stderr}`).toBe(0);

		root = mkdtempSync(
			join(realpathSync(tmpdir()), 'effect-surrealkit-pnpm-'),
		);
		// The virtual store: each package at
		// node_modules/.pnpm/<name>@<version>/node_modules/<name>, its
		// dependencies symlinked beside it. Each comes from the package's own
		// install, and must be the version its entry is named for: the peers
		// are the ones PEER_VERSIONS names (test/peer-versions.test.ts).
		const store = join(root, 'node_modules', '.pnpm');
		const entry = (name: string, version: string) =>
			join(store, `${name.replace('/', '+')}@${version}`, 'node_modules');
		const installed = (name: string, version: string) => {
			expect(versionAt(join(modules, name)), name).toBe(version);
			return join(modules, name);
		};
		const place = (
			name: string,
			version: string,
			deps: ReadonlyArray<readonly [string, string]>,
		) => {
			const dir = join(entry(name, version), name);
			cpSync(installed(name, version), dir, { recursive: true });
			for (const [dep, depVersion] of deps)
				link(
					join(entry(dep, depVersion), dep),
					join(entry(name, version), dep),
				);
		};
		place('uuidv7', '1.2.1', []);
		place('@surrealdb/cbor', '2.0.0-alpha.4', []);
		// effect is large and has no dependencies: link it in place.
		link(
			installed('effect', PEER_VERSIONS.effect),
			join(entry('effect', PEER_VERSIONS.effect), 'effect'),
		);
		// The SDK's dependencies, and effect, its peer, beside it.
		place('surrealdb', PEER_VERSIONS.surrealdb, [
			['@surrealdb/cbor', '2.0.0-alpha.4'],
			['uuidv7', '1.2.1'],
			['effect', PEER_VERSIONS.effect],
		]);
		const own = versionAt(pkg);
		const self = join(entry('effect-surrealkit', own), 'effect-surrealkit');
		mkdirSync(self, { recursive: true });
		cpSync(join(pkg, 'package.json'), join(self, 'package.json'));
		cpSync(join(pkg, 'dist'), join(self, 'dist'), { recursive: true });
		const consumer: Array<readonly [string, string]> = [
			['effect', PEER_VERSIONS.effect],
			['surrealdb', PEER_VERSIONS.surrealdb],
			['effect-surrealkit', own],
		];
		for (const [name, version] of consumer) {
			// The peers resolved beside effect-surrealkit, and every direct
			// dependency of the consumer (it declares the peers, as it must).
			if (name !== 'effect-surrealkit')
				link(
					join(entry(name, version), name),
					join(entry('effect-surrealkit', own), name),
				);
			link(
				join(entry(name, version), name),
				join(root, 'node_modules', name),
			);
		}

		cpSync(goldenDir('corpus'), join(root, 'src'), { recursive: true });
		// A consumer module that exports statements and an effect built from
		// them, through the package's `statement`, `functions`, `client`,
		// `analyze` and `testing` subpaths (with no `@surrealdb/node` installed).
		writeFileSync(join(root, 'src', 'statements.ts'), statements);
		writeFileSync(
			join(root, 'tsconfig.json'),
			JSON.stringify({
				compilerOptions: {
					target: 'ES2022',
					module: 'ESNext',
					moduleResolution: 'Bundler',
					lib: ['ES2022'],
					strict: true,
					exactOptionalPropertyTypes: true,
					noUnusedLocals: true,
					verbatimModuleSyntax: true,
					isolatedModules: true,
					declaration: true,
					emitDeclarationOnly: true,
					incremental: false,
					skipLibCheck: true,
					outDir: 'out',
					types: [],
				},
				include: ['src/**/*.ts'],
			}),
		);
	}, 300_000);

	afterAll(() => {
		if (root !== '' && process.env.KEEP_PNPM_ROOT !== '1')
			rmSync(root, { recursive: true, force: true });
		else console.log('kept', root);
	});

	it('the corpus modules, and statements built from them, emit declarations with no non-portable type', async () => {
		const result = await runChild(
			process.execPath,
			[join(modules, 'typescript', 'bin', 'tsc'), '-p', root],
			{ cwd: root },
		);
		const output = `${result.stdout}${result.stderr}`;
		expect(output).not.toMatch(/TS2883|TS2742/);
		expect(output).toBe('');
		expect(result.status).toBe(0);
	});
});

// The build above runs tsup, whose declaration pass reads the program of
// tsconfig.json while other test files write and delete `test/tmp-*`
// directories. A file listed and then deleted fails it with TS6053.
it('leaves the temporary directories tests write out of the package program', () => {
	const dir = mkdtempSync(join(import.meta.dirname, 'tmp-program-'));
	try {
		writeFileSync(join(dir, 'probe.ts'), 'export const probe = 1;\n');
		const parsed = ts.getParsedCommandLineOfConfigFile(
			join(pkg, 'tsconfig.json'),
			undefined,
			{
				...ts.sys,
				onUnRecoverableConfigFileDiagnostic: (diagnostic) => {
					throw new Error(
						ts.flattenDiagnosticMessageText(
							diagnostic.messageText,
							'\n',
						),
					);
				},
			},
		);
		const files = parsed?.fileNames ?? [];
		expect(files).toContain(join(pkg, 'test', 'declarations.test.ts'));
		expect(files.filter((file) => file.includes('/test/tmp-'))).toEqual([]);
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
});
