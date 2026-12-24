import { spawnSync } from 'node:child_process';
import {
	existsSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	statSync,
	writeFileSync,
} from 'node:fs';
import { join } from 'node:path';

import Ajv2020 from 'ajv/dist/2020.js';
import { Effect, Exit, Schema } from 'effect';
import { RecordId } from 'surrealdb';
import { describe, expect, it } from 'vitest';

import {
	decodeDocument,
	generate,
	PEER_VERSIONS,
	semanticDigest,
} from '../src/emitter/index.js';
import { unarySchema } from '../src/emitter/kinds.js';
import { refine, type TableDescriptor } from '../src/index.js';
import { runChild } from './child.js';
import {
	at,
	compiledPath,
	corpusOptions,
	examplePath,
	goldenDir,
	goldens,
	jsonSchemaPath,
	membersPath,
	readJson,
	sha256,
	withoutToolVersions,
} from './documents.js';

const run = <A, E>(effect: Effect.Effect<A, E>) => Effect.runPromise(effect);
const failure = async <A, E>(effect: Effect.Effect<A, E>): Promise<E> => {
	const exit = await Effect.runPromiseExit(effect);
	if (Exit.isSuccess(exit)) throw new Error('expected a failure');
	const error = exit.cause.reasons.find((reason) => reason._tag === 'Fail');
	if (error === undefined || error._tag !== 'Fail')
		throw new Error('expected a typed failure');
	return error.error;
};

describe('input documents', () => {
	const ajv = new Ajv2020({ allErrors: true, strict: false });
	const validate = ajv.compile(readJson(jsonSchemaPath));

	for (const [name, path] of [
		['example.v2.json', examplePath],
		['compiled corpus', compiledPath('corpus')],
		['compiled field-presence tables', compiledPath('field-presence')],
		['compiled members fixture', membersPath],
	] as const) {
		it(`${name} validates against the published JSON Schema`, () => {
			const valid = validate(readJson(path));
			expect(validate.errors ?? []).toEqual([]);
			expect(valid).toBe(true);
		});

		it(`${name} decodes strictly and its semanticDigest verifies`, async () => {
			const document = readJson(path);
			await run(decodeDocument(document));
			expect(semanticDigest(document, sha256)).toBe(
				document.semanticDigest,
			);
		});
	}

	it('accepts and generates from structure-4.0 documents', async () => {
		const original = readJson(examplePath);
		const document = {
			...original,
			provenance: {
				...(original.provenance as Record<string, unknown>),
				adapter: 'structure-4.0',
			},
		};
		expect((await run(decodeDocument(document))).provenance.adapter).toBe(
			'structure-4.0',
		);
		const generated = await run(
			generate(document, corpusOptions, { sha256 }),
		);
		expect(generated.files.some((file) => file.path === 'person.ts')).toBe(
			true,
		);
	});
});

describe('access authentication policy', () => {
	const withAuthenticate = (authenticate: unknown) => {
		const document = readJson(examplePath);
		return {
			...document,
			accesses: [
				{
					name: 'sample',
					method: 'record',
					signin: 'RETURN principal:one',
					authenticate,
					durations: { token: '15m', session: '1h' },
				},
			],
		};
	};

	it('accepts AUTHENTICATE and carries its distinction into the generated manifest', async () => {
		const digests: string[] = [];
		for (const expression of ['RETURN $auth', 'RETURN NONE']) {
			const input = withAuthenticate(expression);
			const document = {
				...input,
				semanticDigest: semanticDigest(input, sha256),
			};
			const decoded = await run(decodeDocument(document));
			expect(decoded.accesses[0]?.authenticate).toBe(expression);
			const generated = await run(
				generate(document, { ...corpusOptions }, { sha256 }),
			);
			// The manifest is the digest's only home in generated code, so a schema
			// change leaves every module whose own output did not change untouched.
			expect(
				generated.files
					.filter((file) =>
						file.content.includes(document.semanticDigest),
					)
					.map((file) => file.path),
			).toEqual(['manifest.ts']);
			digests.push(document.semanticDigest);
		}
		expect(digests[0]).not.toBe(digests[1]);
	});

	it('keeps legacy absent-field documents and their digests unchanged', async () => {
		const document = readJson(examplePath);
		const decoded = await run(decodeDocument(document));
		expect(
			decoded.accesses.every(
				(access) => access.authenticate === undefined,
			),
		).toBe(true);
		expect(decoded).toEqual(document);
		expect(semanticDigest(decoded, sha256)).toBe(document.semanticDigest);
	});

	it.each([
		null,
		1,
		true,
	])('rejects a malformed authenticate value: %s', async (value) => {
		const error = await failure(decodeDocument(withAuthenticate(value)));
		expect(error.message).toContain('authenticate');
	});
});

describe('golden generated output', () => {
	for (const golden of goldens) {
		it(`${golden.name} matches test/golden/${golden.name}`, async () => {
			const result = await run(
				generate(golden.document(), golden.options, { sha256 }),
			);
			const dir = goldenDir(golden.name);
			if (process.env.UPDATE_GOLDEN === '1') {
				rmSync(dir, { recursive: true, force: true });
				mkdirSync(dir, { recursive: true });
				for (const file of result.files)
					writeFileSync(join(dir, file.path), file.content);
			}
			const onDisk = readdirSync(dir).sort();
			expect(onDisk).toEqual(result.files.map((file) => file.path));
			for (const file of result.files) {
				expect(withoutToolVersions(file.content), file.path).toBe(
					withoutToolVersions(
						readFileSync(join(dir, file.path), 'utf8'),
					),
				);
			}
		});
	}

	it('the whole corpus in the bigint profile differs from the corpus golden only in its integers', async () => {
		const result = await run(
			generate(readJson(compiledPath('corpus')), {
				...corpusOptions,
				int: 'bigint',
			}),
		);
		const dir = goldenDir('corpus');
		expect(result.files.map((f) => f.path)).toEqual(
			readdirSync(dir).sort(),
		);
		let changed = 0;
		for (const file of result.files) {
			const big = withoutToolVersions(file.content).split('\n');
			const safe = withoutToolVersions(
				readFileSync(join(dir, file.path), 'utf8'),
			).split('\n');
			expect(big.length, file.path).toBe(safe.length);
			for (const [i, line] of big.entries()) {
				if (line === safe[i]) continue;
				changed++;
				// Back to the safe-number spelling of every integer position.
				const asSafe = line
					.replace(
						/SurrealSchema\.Int64FromJson\.pipe\(Schema\.decodeTo\(SurrealSchema\.Int64Literal\("(-?\d+)"\)\)\)/g,
						'Schema.Literal($1)',
					)
					.replace(
						/SurrealSchema\.Int64Literal\("(-?\d+)"\)/g,
						'Schema.Literal($1)',
					)
					.replace(
						/SurrealSchema\.Int64FromJson\b/g,
						'SurrealSchema.Int',
					)
					.replace(
						/Schema\.(is\w+?)BigInt\((-?\d+)n\)/g,
						'Schema.$1($2)',
					)
					.replace(/SurrealSchema\.Int64\b/g, 'SurrealSchema.Int')
					.replace('int: "bigint"', 'int: "safe-number"');
				expect(asSafe, `${file.path}:${i + 1}`).toBe(safe[i]);
			}
		}
		// Every integer position of the corpus: ids, fields, literals, checks,
		// function arguments and returns, and the manifest's profile (22), and
		// the fields of the JSON world (12). A named part of a record id that
		// is an integer counts three times: in the key, as the row's field and
		// in the JSON world.
		expect(changed).toBe(34);
	});

	it('ignores only tool versions when comparing goldens', () => {
		const manifest = readFileSync(
			join(goldenDir('example'), 'manifest.ts'),
			'utf8',
		);
		// The emitter version is whichever release last regenerated the golden.
		let bumped = manifest;
		for (const [from, to] of [
			[
				/name: "effect-surrealkit", version: "[^"]*"/,
				'name: "effect-surrealkit", version: "0.0.0-bumped"',
			],
			['surrealkit: "1.0.0-beta.6"', 'surrealkit: "1.0.0"'],
			['commit: "fd7b075"', 'commit: "0123456789abcdef"'],
			['engine: "3.3.0"', 'engine: "3.3.9"'],
		] as const) {
			const next = bumped.replace(from, to);
			expect(next, to).not.toBe(bumped);
			bumped = next;
		}
		expect(withoutToolVersions(bumped)).toBe(withoutToolVersions(manifest));
		const unpinnedCommit = manifest.replace(/\t\tcommit: "[^"]*",\n/, '');
		expect(withoutToolVersions(unpinnedCommit)).toBe(
			withoutToolVersions(manifest),
		);
		for (const [from, to] of [
			['name: "effect-surrealkit"', 'name: "other"'],
			['adapter: "structure-3.3"', 'adapter: "structure-3.2"'],
			['store: "corpus"', 'store: "other"'],
			[`effect: "${PEER_VERSIONS.effect}"`, 'effect: "0.0.0-other"'],
			[
				`surrealdb: "${PEER_VERSIONS.surrealdb}"`,
				'surrealdb: "0.0.0-other"',
			],
		] as const) {
			expect(
				withoutToolVersions(manifest.replace(from, to)),
				to,
			).not.toBe(withoutToolVersions(manifest));
		}
	});

	it('is deterministic: the same input twice gives identical bytes', async () => {
		const document = readJson(compiledPath('corpus'));
		const first = await run(generate(document, { ...corpusOptions }));
		const second = await run(
			generate(structuredClone(document), { ...corpusOptions }),
		);
		expect(second.files).toEqual(first.files);
	});
});

describe('generation rules', () => {
	it('opts into pipeable composition without changing default output', async () => {
		const document = readJson(compiledPath('corpus'));
		const normal = await run(generate(document, corpusOptions));
		const piped = await run(
			generate(document, { ...corpusOptions, pipeable: true }),
		);
		expect(piped.files.map((file) => file.path)).toEqual(
			normal.files.map((file) => file.path),
		);
		expect(piped.files.map((file) => file.content).join('\n')).toContain(
			'.pipe(Schema.optionalKey)',
		);
		expect(
			normal.files.map((file) => file.content).join('\n'),
		).not.toContain('.pipe(Schema.optionalKey)');
	});
	it('extends a trailing pipe instead of chaining another one', () => {
		expect(unarySchema('Schema.Array', 'SurrealSchema.String', true)).toBe(
			'Schema.Array(SurrealSchema.String)',
		);
		expect(
			unarySchema('Schema.optionalKey', 'Schema.Struct({ a: X })', true),
		).toBe('Schema.Struct({ a: X }).pipe(Schema.optionalKey)');
		expect(
			unarySchema(
				'Schema.optionalKey',
				'Schema.Struct({ a: X }).pipe(Schema.Array)',
				true,
			),
		).toBe(
			'Schema.Struct({ a: X }).pipe(Schema.Array, Schema.optionalKey)',
		);
		expect(
			unarySchema('Schema.optionalKey', 'Schema.Literals([")"])', true),
		).toBe('Schema.Literals([")"]).pipe(Schema.optionalKey)');
		expect(
			unarySchema(
				'Schema.optionalKey',
				'X.pipe(Schema.Array).check(c)',
				true,
			),
		).toBe('X.pipe(Schema.Array).check(c).pipe(Schema.optionalKey)');
		expect(
			unarySchema('Schema.optionalKey', 'Schema.Struct({})', false),
		).toBe('Schema.optionalKey(Schema.Struct({}))');
	});
	it('pipes nullable and optional wrappers around a call', () => {
		expect(
			unarySchema(
				'Schema.NullOr',
				'SurrealSchema.RecordIdFromJsonAs(SiteId)',
				true,
			),
		).toBe('SurrealSchema.RecordIdFromJsonAs(SiteId).pipe(Schema.NullOr)');
		expect(
			unarySchema(
				'Schema.optionalKey',
				unarySchema(
					'Schema.NullOr',
					'SurrealSchema.RecordIdFromJsonAs(SiteId)',
					true,
				),
				true,
			),
		).toBe(
			'SurrealSchema.RecordIdFromJsonAs(SiteId).pipe(Schema.NullOr, Schema.optionalKey)',
		);
	});
	it('never chains pipe calls in pipeable output', async () => {
		const document = readJson(compiledPath('corpus'));
		const piped = await run(
			generate(document, { ...corpusOptions, pipeable: true }),
		);
		for (const file of piped.files)
			expect(file.content, file.path).not.toMatch(
				/\)\.pipe\([^()]*\)\.pipe\(/,
			);
	});
	const example = () =>
		readJson(examplePath) as Record<string, unknown> & {
			tables: Array<Record<string, unknown>>;
			diagnostics: Array<Record<string, unknown>>;
		};
	const withDigest = (document: Record<string, unknown>) => ({
		...document,
		semanticDigest: semanticDigest(document, sha256),
	});

	it('orders id declarations after their dependencies and otherwise alphabetically', async () => {
		const document = example();
		const template = document.tables.find((table) => table.name === 'team');
		document.tables = [
			{
				...template,
				name: 'binding',
				fields: [],
				idKey: {
					kind: 'tuple',
					items: [
						{ kind: 'string' },
						{ kind: 'record', tables: ['principal'] },
					],
				},
			},
			{ ...template, name: 'org', fields: [] },
			{ ...template, name: 'principal', fields: [] },
			{ ...template, name: 'team', fields: [] },
		];
		document.functions = [];
		const result = await run(generate(withDigest(document), corpusOptions));
		const ids =
			result.files.find((file) => file.path === 'ids.ts')?.content ?? '';
		expect(
			[...ids.matchAll(/^export const (\w+)/gm)].map((match) => match[1]),
		).toEqual(['OrgId', 'PrincipalId', 'BindingId', 'TeamId']);
		expect(ids).toContain(
			'key: Schema.Tuple([SurrealSchema.String, PrincipalId])',
		);
	});

	it('prints open values and declared elements in the native and JSON worlds', async () => {
		const document = example();
		const team = document.tables.find((table) => table.name === 'team') as {
			schemafull: boolean;
			fields: Array<Record<string, unknown>>;
		};
		team.schemafull = false;
		const template = team.fields.find(
			(field) => (field.path as string[])[0] === 'name',
		);
		const field = (
			path: string[],
			kind: Record<string, unknown>,
			extra = {},
		) => ({ ...template, path, kind, ...extra });
		const any = { kind: 'any' };
		const string = { kind: 'string' };
		team.fields.push(
			field(['id'], string),
			field(['open'], any),
			field(['ratio'], { kind: 'float' }),
			field(['items'], { kind: 'array', item: any }),
			field(['members_set'], { kind: 'set', item: any, length: 3 }),
			field(['labels'], { kind: 'array', item: any, length: 2 }),
			field(['labels', '*'], string),
			field(['scores'], { kind: 'set', item: any }),
			field(['scores', '*'], { kind: 'float' }),
			field(['typed'], { kind: 'array', item: string }),
			field(['typed', '*'], { kind: 'float' }),
			field(['details'], { kind: 'object' }, { flexible: true }),
			field(['details', 'name'], string),
		);
		const result = await run(generate(withDigest(document), corpusOptions));
		const module =
			result.files.find((file) => file.path === 'team.ts')?.content ?? '';
		const [native, json] = module.split('export const TeamJsonFields = {');
		for (const [output, value, float] of [
			[native, 'SurrealSchema.SurrealValue', 'SurrealSchema.Float'],
			[json, 'SurrealSchema.SurrealJsonValue', 'Schema.Finite'],
		] as const) {
			expect(output).toContain(`ratio: ${float}`);
			expect(output).toContain(`items: Schema.Array(${value})`);
			expect(output).toContain(
				'labels: Schema.Array(SurrealSchema.String).check(Schema.isBetweenLength(2, 2))',
			);
			expect(output).toContain(
				'typed: Schema.Array(SurrealSchema.String)',
			);
			expect(output).toContain(
				`meta: Schema.Record(Schema.String, ${value})`,
			);
			expect(
				output?.split(`[Schema.Record(Schema.String, ${value})]`)
					.length,
			).toBeGreaterThanOrEqual(3);
		}
		expect(native).toContain(
			'open: Schema.UndefinedOr(SurrealSchema.SurrealValue)',
		);
		expect(native).toContain(
			'members_set: SurrealSchema.SetOf(SurrealSchema.SurrealValue, { length: 3 })',
		);
		expect(native).toContain(
			'scores: SurrealSchema.SetOf(SurrealSchema.Float)',
		);
		expect(json).toContain('open: SurrealSchema.SurrealJsonValue');
		expect(json).toContain(
			'members_set: SurrealSchema.SetFromJson(SurrealSchema.SurrealJsonValue, { length: 3 })',
		);
		expect(json).toContain(
			'scores: SurrealSchema.SetFromJson(Schema.Finite)',
		);
		expect(native?.match(/^\tid: TeamId,$/gm)).toHaveLength(2); // Select and descriptor
		expect(
			json?.match(
				/^\tid: SurrealSchema.RecordIdFromJsonAs\(TeamId\),$/gm,
			),
		).toHaveLength(1);
		expect(module).not.toMatch(
			/id: (?:SurrealSchema.String|TeamFields.id|TeamJsonFields.id)/,
		);
	});

	it('lists each relation once per endpoint, in name order and in both directions', async () => {
		const document = example();
		const edge = document.tables.find(({ name }) => name === 'member_of');
		const type = {
			kind: 'relation',
			in: ['team', 'team'],
			out: ['team'],
			enforced: true,
			lightweight: false,
		};
		document.tables.push(
			{ ...edge, name: 'z_link', type },
			{ ...edge, name: 'a_link', type },
		);
		const result = await run(generate(withDigest(document), corpusOptions));
		const team = result.files.find(({ path }) => path === 'team.ts');
		expect(team?.content).toContain(
			'relations: { in: ["a_link", "z_link"], out: ["a_link", "member_of", "z_link"] }',
		);
	});

	it('keeps declared id, in and out fields out of the relation field schemas', async () => {
		const document = example();
		const relation = document.tables.find(
			(table) => table.name === 'member_of',
		) as {
			fields: Array<Record<string, unknown>>;
		};
		const template = at(
			document.tables.find((table) => table.name === 'team')
				?.fields as Array<Record<string, unknown>>,
			0,
		);
		relation.fields.push(
			...['id', 'in', 'out'].map((key) => ({
				...template,
				path: [key],
				kind: { kind: 'string' },
			})),
		);
		const result = await run(generate(withDigest(document), corpusOptions));
		const module =
			result.files.find((file) => file.path === 'member-of.ts')
				?.content ?? '';
		expect(module).toContain(
			'id: MemberOfId,\n\tin: PersonId,\n\tout: OrgOrTeamId,',
		);
		expect(module).toContain(
			'id: SurrealSchema.RecordIdFromJsonAs(MemberOfId),\n\tin: SurrealSchema.RecordIdFromJsonAs(PersonId),\n\tout: SurrealSchema.RecordIdFromJsonAs(OrgOrTeamId),',
		);
		expect(module).not.toMatch(/\b(?:id|in|out): SurrealSchema.String/);
	});

	it('reports producer VALUE as excluded from all writes', async () => {
		const result = await run(
			generate(readJson(compiledPath('field-presence')), corpusOptions),
		);
		const module =
			result.files.find((file) => file.path === 'm.ts')?.content ?? '';
		expect(module).toContain(
			'vout: { select: "required", create: "excluded", merge: "excluded", content: "excluded" }',
		);
		expect(module.match(/^\tvout: MFields.vout,$/gm)).toHaveLength(1);
	});

	it('rejects unknown properties anywhere in the document', async () => {
		const document = example();
		at(
			at(document.tables, 0).fields as Array<Record<string, unknown>>,
			0,
		).surprise = true;
		const error = await failure(generate(document, { ...corpusOptions }));
		expect(error.message).toMatch(/Expected no excess property/);
		expect(error.message).toMatch(/surprise/);
	});

	it('rejects a document whose semanticDigest does not match its content', async () => {
		const document = example();
		at(document.tables, 0).comment = 'edited by hand';
		const error = await failure(
			generate(document, { ...corpusOptions }, { sha256 }),
		);
		expect(error.message).toMatch(/semanticDigest mismatch/);
	});

	it('refuses error diagnostics unless the code is acknowledged with a reason', async () => {
		const document = example();
		document.diagnostics.push({
			severity: 'error',
			code: 'kind-unrecognized',
			table: 'doc',
			field: ['body'],
			source: 'mystery',
			reason: 'A kind string could not be parsed.',
		});
		const error = await failure(generate(document, { ...corpusOptions }));
		expect(error.message).toMatch(/kind-unrecognized \(doc body\)/);
		const acknowledged = await run(
			generate(document, {
				...corpusOptions,
				acknowledge: { 'kind-unrecognized': 'tracked upstream' },
			}),
		);
		expect(acknowledged.files.length).toBeGreaterThan(0);
	});

	it('rejects unknown emitter options and a missing store', async () => {
		expect(
			(
				await failure(
					generate(example(), { ...corpusOptions, ints: 'bigint' }),
				)
			).message,
		).toMatch(/ints/);
		expect((await failure(generate(example(), {}))).message).toMatch(
			/store/,
		);
	});

	it('refuses names that would collide, and accepts an explicit rename', async () => {
		const document = example();
		const person = document.tables.find(
			(t) => t.name === 'person',
		) as Record<string, unknown>;
		document.tables.push({ ...structuredClone(person), name: 'Person' });
		document.tables.sort((a, b) =>
			(a.name as string) < (b.name as string) ? -1 : 1,
		);
		const error = await failure(
			generate(withDigest(document), { ...corpusOptions }),
		);
		expect(error.message).toMatch(/would be generated for both/);
		const renamed = await run(
			generate(withDigest(document), {
				...corpusOptions,
				names: { Person: 'PersonUpper' },
			}),
		);
		expect(renamed.files.map((f) => f.path)).toContain('person.ts');
	});

	it('applies per-field presence overrides', async () => {
		const result = await run(
			generate(example(), {
				...corpusOptions,
				fields: { 'person.email': { create: 'optional' } },
			}),
		);
		const person =
			result.files.find((f) => f.path === 'person.ts')?.content ?? '';
		expect(person).toMatch(
			/email: \{ select: "required", create: "optional"/,
		);
	});

	it('reports kinds without an SDK value representation, and document warnings', async () => {
		const result = await run(
			generate(readJson(compiledPath('corpus')), { ...corpusOptions }),
		);
		expect(result.warnings).toEqual([
			'document: definition-duplicate (person flagged): defined 2 times (schema/04_fields.surql, schema/04_fields.surql); SurrealKit applies every DEFINE but a sequence as OVERWRITE, so the last one wins, which raw SurrealQL would not do for IF NOT EXISTS',
			'document: definition-unsupported: CAPABILITIES is not carried by schema document v2',
			'document: definition-unsupported: DIGEST is not carried by schema document v2',
			'document: field-computed-kind-undeclared (person display): COMPUTED field has no TYPE clause; its value kind is unknown and is typed as `any`.',
			'document: field-computed-kind-undeclared (person referenced_by): COMPUTED field has no TYPE clause; its value kind is unknown and is typed as `any`.',
			'document: field-computed-kind-undeclared (team members): COMPUTED field has no TYPE clause; its value kind is unknown and is typed as `any`.',
			'document: function-optional-arg-not-trailing (fn::optional_first): Optional argument `$a` precedes the required argument `$b`; callers cannot omit it and must pass NONE explicitly.',
			'kinds.k_function: kind `function` has no SDK value representation; generated as SurrealSchema.Unsupported("function"), which rejects every value',
			'kinds.k_regex: kind `regex` has no SDK value representation; generated as SurrealSchema.Unsupported("regex"), which rejects every value',
		]);
	});

	it('refuses an id of a referenced table that collides with a defined table', async () => {
		// `org` is referenced by record<org | team> but not defined: its id
		// `OrgId` lives in ids.ts, and table `org_id` would export `OrgId` too.
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as Record<
			string,
			unknown
		>;
		document.tables.push({ ...structuredClone(team), name: 'org_id' });
		const error = await failure(
			generate(withDigest(document), { ...corpusOptions }),
		);
		expect(error.message).toMatch(
			/`OrgId` would be generated for both table `org_id` and the referenced table `org`/,
		);
		const renamed = await run(
			generate(withDigest(document), {
				...corpusOptions,
				names: { org_id: 'OrgKey' },
			}),
		);
		expect(renamed.files.map((f) => f.path)).toContain('org-key.ts');
	});

	it('fails with tagged errors', async () => {
		const document = example();
		at(document.tables, 0).surprise = true;
		expect(
			(await failure(generate(document, { ...corpusOptions })))._tag,
		).toBe('DocumentError');
		expect((await failure(generate(example(), {})))._tag).toBe(
			'OptionsError',
		);
		const edited = example();
		at(edited.tables, 0).comment = 'edited by hand';
		expect(
			(await failure(generate(edited, { ...corpusOptions }, { sha256 })))
				._tag,
		).toBe('GenerateError');
	});

	it('prints a parent without TYPE as the object its required children make it', async () => {
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as {
			fields: Array<Record<string, unknown>>;
		};
		const name = team.fields.find(
			(f) => (f.path as string[])[0] === 'name',
		) as Record<string, unknown>;
		const untyped: Record<string, unknown> = {
			...structuredClone(name),
			path: ['obj'],
		};
		delete untyped.kind;
		const child = {
			...structuredClone(name),
			path: ['obj', 'a'],
			kind: { kind: 'int' },
		};
		const loose = { ...structuredClone(untyped), path: ['loose'] };
		const looseChild = {
			...structuredClone(child),
			path: ['loose', 'b'],
			optional: true,
		};
		team.fields.push(untyped, child, loose, looseChild);
		team.fields.sort((x, y) =>
			JSON.stringify(x.path) < JSON.stringify(y.path) ? -1 : 1,
		);
		const result = await run(
			generate(withDigest(document), { ...corpusOptions }),
		);
		const module =
			result.files.find((f) => f.path === 'team.ts')?.content ?? '';
		// The engine rejects a missing or non-object `obj`, and `obj.b`.
		expect(module).toMatch(
			/obj: \{ select: "required", create: "required", merge: "optional", content: "required" \}/,
		);
		expect(module).toMatch(
			/obj: Schema\.Struct\(\{\n\t*a: SurrealSchema\.Int,/,
		);
		// Without a required child any value is accepted, and the engine
		// materialises it like an implicit parent.
		expect(module).toMatch(
			/loose: \{ select: "required", create: "optional", merge: "resettable", content: "optional" \}/,
		);
		expect(module).toMatch(/loose: Schema\.Unknown,/);
	});

	it('refuses a record<a | b> union name that collides with a table', async () => {
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as Record<
			string,
			unknown
		>;
		document.tables.push({ ...structuredClone(team), name: 'org_or_team' });
		const error = await failure(
			generate(withDigest(document), { ...corpusOptions }),
		);
		expect(error.message).toMatch(
			/`OrgOrTeamId` would be generated for both record<org \| team> and table `org_or_team`/,
		);
	});

	it('refuses two record unions that spell the same name', async () => {
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as Record<
			string,
			unknown
		>;
		const link = (name: string, tables: string[]) => ({
			path: [name],
			kind: { kind: 'record', tables },
			optional: false,
			flexible: false,
			readonly: false,
			inline: false,
			permissions: { select: true, create: true, update: true },
		});
		for (const name of ['a', 'a_or_b', 'b_or_c', 'c']) {
			document.tables.push({ ...structuredClone(team), name });
		}
		const a = document.tables.find((t) => t.name === 'a') as {
			fields: unknown[];
		};
		// AOrB + Or + C and A + Or + BOrC: both `AOrBOrCId`.
		a.fields.push(link('p', ['a_or_b', 'c']), link('q', ['a', 'b_or_c']));
		document.tables.sort((x, y) =>
			(x.name as string) < (y.name as string) ? -1 : 1,
		);
		const error = await failure(
			generate(withDigest(document), { ...corpusOptions }),
		);
		expect(error.message).toMatch(
			/`AOrBOrCId` would be generated for both record<a_or_b \| c> and record<a \| b_or_c>/,
		);
		expect(error.message).toMatch(/emitter options \(names\)/);
	});

	it('keeps datetimes in record keys as SDK values under the effect-datetime profile', async () => {
		const result = await run(
			generate(readJson(compiledPath('corpus')), {
				...corpusOptions,
				datetime: 'effect-datetime',
			}),
		);
		const ids =
			result.files.find((f) => f.path === 'ids.ts')?.content ?? '';
		expect(ids).toMatch(
			/IdArrayId = SurrealSchema\.RecordIdFor\("id_array", \{ key: Schema\.Tuple\(\[SurrealSchema\.String, SurrealSchema\.DateTime\]\) \}\)/,
		);
		expect(ids).not.toMatch(/DateTimeEffect/);
		// Fields still follow the profile.
		const modules = result.files.map((f) => f.content).join('\n');
		expect(modules).toMatch(/DateTimeEffect/);
	});

	describe('a record id that names its parts', () => {
		type Tables = Array<Record<string, unknown>>;
		const corpus = () =>
			readJson(compiledPath('corpus')) as Record<string, unknown> & {
				tables: Tables;
			};
		const table = (document: { tables: Tables }, name: string) =>
			document.tables.find((t) => t.name === name) as Record<
				string,
				unknown
			>;
		const fileOf = (
			result: { files: ReadonlyArray<{ path: string; content: string }> },
			path: string,
		) => result.files.find((f) => f.path === path)?.content ?? '';

		it('prints the names on the id, each part as a selected field only, and the names on the descriptor', async () => {
			const result = await run(generate(corpus(), { ...corpusOptions }));
			expect(fileOf(result, 'ids.ts')).toContain(
				'export const ReadingId = SurrealSchema.RecordIdFor("reading", { key: Schema.Tuple([SurrealSchema.String, SurrealSchema.DateTime]), parts: ["city", "at"] }).pipe(Schema.brand("corpus/reading"));',
			);
			const reading = fileOf(result, 'reading.ts');
			// The parts follow `id`, in the order the id declares them.
			expect(reading).toContain(
				[
					'export const Reading = Schema.Struct({',
					'\tid: ReadingId,',
					'\tcity: SurrealSchema.String,',
					'\tat: SurrealSchema.DateTime,',
					'\tcelsius: ReadingFields.celsius,',
					'});',
				].join('\n'),
			);
			// No write takes them, and `refine` cannot reach them.
			for (const variant of ['Create', 'Merge', 'Content']) {
				expect(reading).toMatch(
					new RegExp(
						`export const Reading${variant} = Schema\\.Struct\\(\\{\\n\\tcelsius: [^\\n]+\\n\\}\\);`,
					),
				);
			}
			expect(reading).toContain(
				'export const ReadingFields = {\n\tcelsius: SurrealSchema.Float,\n} as const;',
			);
			expect(reading).toContain('\tidParts: ["city", "at"],');
			for (const part of ['city', 'at']) {
				expect(reading).toContain(
					`\t\t${part}: { select: "required", create: "excluded", merge: "excluded", content: "excluded" },`,
				);
			}
			// An unnamed tuple key, and a relation, are as they always were.
			expect(fileOf(result, 'id-array.ts')).not.toContain('idParts');
			expect(fileOf(result, 'drawn-from.ts')).not.toContain('idParts');
			expect(fileOf(result, 'ids.ts')).toContain(
				'export const DrawnFromId = SurrealSchema.RecordIdFor("drawn_from", { key: Schema.Tuple([SurrealSchema.Uuid, SurrealSchema.Uuid]) }).pipe(Schema.brand("corpus/drawn_from"));',
			);
		});

		it('gives a part the integer profile of its id, in the key and in the row alike', async () => {
			// Only the id is switched: every other integer stays a number.
			const result = await run(
				generate(corpus(), {
					...corpusOptions,
					fields: { 'sample.id': { int: 'bigint' } },
				}),
			);
			expect(fileOf(result, 'ids.ts')).toContain(
				'RecordIdFor("sample", { key: Schema.Tuple([SurrealSchema.Uuid, SurrealSchema.Int64, SurrealSchema.DateTime]), parts: ["device", "channel", "at"] })',
			);
			const sample = fileOf(result, 'sample.ts');
			expect(sample).toContain('\tchannel: SurrealSchema.Int64,');
			expect(sample).toContain('\tchannel: SurrealSchema.Int64FromJson,');
			expect(fileOf(result, 'id-int.ts')).not.toContain('Int64');
			// And the other way round: a bigint store whose id stays a number.
			const mixed = await run(
				generate(corpus(), {
					...corpusOptions,
					int: 'bigint',
					fields: { 'sample.id': { int: 'safe-number' } },
				}),
			);
			expect(fileOf(mixed, 'ids.ts')).toContain(
				'RecordIdFor("sample", { key: Schema.Tuple([SurrealSchema.Uuid, SurrealSchema.Int, SurrealSchema.DateTime]), parts: ["device", "channel", "at"] })',
			);
			expect(fileOf(mixed, 'sample.ts')).toContain(
				'\tchannel: SurrealSchema.Int,',
			);
			expect(fileOf(mixed, 'sample.ts')).not.toContain('Int64');
		});

		it('keeps a datetime part an SDK value under the effect-datetime profile, as the key holds it', async () => {
			const result = await run(
				generate(corpus(), {
					...corpusOptions,
					datetime: 'effect-datetime',
				}),
			);
			expect(fileOf(result, 'reading.ts')).toContain(
				'\tat: SurrealSchema.DateTime,',
			);
			expect(fileOf(result, 'reading.ts')).not.toContain(
				'DateTimeEffect',
			);
		});

		it('refuses settings for a part: it is the part of the id, with the schema of the id', async () => {
			for (const settings of [
				{ int: 'bigint' },
				{ datetime: 'effect-datetime' },
				{ create: 'optional' },
			]) {
				const error = await failure(
					generate(corpus(), {
						...corpusOptions,
						fields: { 'sample.channel': settings },
					}),
				);
				expect(error._tag).toBe('GenerateError');
				expect(error.message).toContain(
					'  "sample.channel" (a part of "sample.id")',
				);
			}
		});

		it('refuses a document whose names do not fit the id or the fields', async () => {
			const cases: ReadonlyArray<
				readonly [string, (reading: Record<string, unknown>) => void]
			> = [
				[
					'names 1 part(s) of a record id that has 2',
					(reading) => {
						reading.idKeyNames = ['city'];
					},
				],
				[
					'names the parts of a record id whose kind (idKey) is not a tuple',
					(reading) => {
						reading.idKey = { kind: 'string' };
					},
				],
				[
					'names the part `city` twice',
					(reading) => {
						reading.idKeyNames = ['city', 'city'];
					},
				],
				[
					'names a part `id`, which every record already has',
					(reading) => {
						reading.idKeyNames = ['city', 'id'];
					},
				],
				[
					'names the part `celsius`, which is also a stored field',
					(reading) => {
						reading.idKeyNames = ['city', 'celsius'];
					},
				],
				[
					'names the parts of the record id of a view',
					(reading) => {
						reading.view = { select: 'SELECT * FROM sample' };
					},
				],
			];
			for (const [reason, change] of cases) {
				const document = corpus();
				change(table(document, 'reading'));
				const error = await failure(decodeDocument(document));
				expect(error._tag).toBe('DocumentError');
				expect(error.message).toContain(`table \`reading\` ${reason}`);
			}
			// A name that is not a plain identifier never decodes.
			const document = corpus();
			table(document, 'reading').idKeyNames = ['my city', 'at'];
			expect((await failure(decodeDocument(document))).message).toContain(
				'idKeyNames',
			);
			// A relation table has no named parts.
			const relation = corpus();
			table(relation, 'drawn_from').idKeyNames = ['a', 'b'];
			expect((await failure(decodeDocument(relation))).message).toContain(
				'table `drawn_from` names the parts of the record id of a relation table',
			);
		});

		it('leaves a document without named parts as it was, byte for byte', async () => {
			// `idKeyNames` is absent, not empty, when an id names nothing.
			const document = readJson(compiledPath('corpus')) as {
				tables: Tables;
			};
			const named = document.tables
				.filter((t) => t.idKeyNames !== undefined)
				.map((t) => t.name);
			expect(named).toEqual(['reading', 'sample']);
			const decoded = await run(decodeDocument(document));
			expect(decoded).toEqual(document);
			expect(
				'idKeyNames' in
					(decoded.tables.find((t) => t.name === 'id_array') ?? {}),
			).toBe(false);
		});
	});

	describe('the fields option', () => {
		it('refuses an entry that names nothing in the document', async () => {
			const error = await failure(
				generate(example(), {
					...corpusOptions,
					fields: {
						'person.emial': { create: 'optional' },
						'person.email': { create: 'optional' },
						'persn.email': { int: 'bigint' },
						'fn::nope': { int: 'bigint' },
					},
				}),
			);
			expect(error._tag).toBe('GenerateError');
			expect(error.message).toContain(
				'hold entries that name nothing in the schema document',
			);
			expect(error.message).toContain('`option-field-unknown`');
			// Each one, sorted, and not the entry that names a field.
			expect(error.message.split('\n').slice(1)).toEqual([
				'  "fn::nope"',
				'  "persn.email"',
				'  "person.emial"',
			]);
		});

		it('accepts a declared field, a parent of one, an element, a record id and a function', async () => {
			const document = readJson(compiledPath('corpus')) as {
				tables: Array<{
					name: string;
					fields: Array<{ path: Array<string> }>;
				}>;
				functions: Array<{ name: string }>;
			};
			const fields: Record<string, { int: 'bigint' }> = {};
			for (const table of document.tables) {
				fields[`${table.name}.id`] = { int: 'bigint' };
				for (const field of table.fields) {
					fields[`${table.name}.${field.path.join('.')}`] = {
						int: 'bigint',
					};
				}
			}
			for (const fn of document.functions) {
				fields[fn.name] = { int: 'bigint' };
			}
			expect(Object.keys(fields).length).toBeGreaterThan(100);
			expect(Object.keys(fields)).toContain('person.tags.*');
			const result = await run(
				generate(document, { ...corpusOptions, fields }),
			);
			expect(result.files.length).toBeGreaterThan(0);
		});

		it('lets an acknowledged entry through as a warning', async () => {
			const result = await run(
				generate(example(), {
					...corpusOptions,
					acknowledge: {
						'option-field-unknown':
							'the options are shared with another store',
					},
					fields: { 'elsewhere.total': { int: 'bigint' } },
				}),
			);
			expect(result.warnings).toContain(
				'options: option-field-unknown (elsewhere.total): the entry names nothing in the schema document and applies to nothing (acknowledged: the options are shared with another store)',
			);
		});
	});

	it('writes the store registry where no table module can be, so a table named `store` keeps its name', async () => {
		const document = example();
		const tables = document.tables as Array<Record<string, unknown>>;
		const team = tables.find((table) => table.name === 'team');
		tables.push({ ...team, name: 'store' });
		const result = await run(
			generate(withDigest(document), { store: 'shop' }),
		);
		const paths = result.files.map((f) => f.path);
		expect(paths).toContain('store.ts');
		expect(paths).toContain('_store.ts');
		const registry =
			result.files.find((f) => f.path === '_store.ts')?.content ?? '';
		expect(registry).toContain('\t\tstore: StoreTable,');
		expect(registry).toContain('import { StoreTable } from "./store.js";');
		expect(registry).toContain('\tname: "shop",');
		const index =
			result.files.find((f) => f.path === 'index.ts')?.content ?? '';
		expect(index).toContain('export { store } from "./_store.js";');
	});

	it('types the store registry by naming its descriptors, so a large store emits declarations', async () => {
		// Left to inference, the declaration of `store` copies the type of
		// every descriptor and fails with TS7056 on a store this size.
		const document = example();
		const person = document.tables.find((table) => table.name === 'person');
		for (let n = 0; n < 240; n += 1)
			document.tables.push({
				...person,
				name: `person_${String(n).padStart(3, '0')}`,
			});
		const result = await run(
			generate(withDigest(document), { store: 'wide' }),
		);
		const dir = mkdtempSync(join(import.meta.dirname, 'tmp-wide-'));
		try {
			for (const file of result.files)
				writeFileSync(join(dir, file.path), file.content);
			writeFileSync(
				join(dir, 'tsconfig.json'),
				JSON.stringify({
					extends: '../types/tsconfig.json',
					compilerOptions: {
						noEmit: false,
						declaration: true,
						emitDeclarationOnly: true,
						outDir: './out',
					},
					include: ['./*.ts'],
				}),
			);
			const tsc = join(
				import.meta.dirname,
				'..',
				'node_modules',
				'typescript',
				'bin',
				'tsc',
			);
			const compiled = await runChild(process.execPath, [tsc, '-p', dir]);
			expect(`${compiled.stdout}${compiled.stderr}`).toBe('');
			expect(compiled.status).toBe(0);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
		const registry =
			result.files.find((f) => f.path === '_store.ts')?.content ?? '';
		expect(registry).toContain('export interface Store {');
		expect(registry).toContain('\treadonly name: "wide";');
		expect(registry).toContain('\t\treadonly person: typeof PersonTable;');
		expect(registry).toContain(
			'\t\treadonly member_of: typeof MemberOfEdge;',
		);
		expect(registry).toContain(
			'export const store: Store = SurrealSchema.store({',
		);
	}, 120_000);

	it('generates a module set that type-checks for a schema without tables', async () => {
		const document = example();
		document.tables = [];
		document.functions = [];
		const result = await run(
			generate(withDigest(document), { store: 'empty' }),
		);
		const ids =
			result.files.find((f) => f.path === 'ids.ts')?.content ?? '';
		expect(ids.trimEnd().endsWith('export {};')).toBe(true);
		const dir = mkdtempSync(join(import.meta.dirname, 'tmp-empty-'));
		try {
			for (const file of result.files)
				writeFileSync(join(dir, file.path), file.content);
			writeFileSync(
				join(dir, 'tsconfig.json'),
				JSON.stringify({
					extends: '../types/tsconfig.json',
					include: ['./*.ts'],
				}),
			);
			const tsc = join(
				import.meta.dirname,
				'..',
				'node_modules',
				'typescript',
				'bin',
				'tsc',
			);
			const compiled = await runChild(process.execPath, [tsc, '-p', dir]);
			expect(`${compiled.stdout}${compiled.stderr}`).toBe('');
			expect(compiled.status).toBe(0);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it('keeps `.js` imports by default and writes `.ts` ones on request', async () => {
		const document = readJson(compiledPath('corpus'));
		const plain = await run(generate(document, { ...corpusOptions }));
		const explicit = await run(
			generate(document, { ...corpusOptions, importExtension: '.js' }),
		);
		expect(explicit.files).toEqual(plain.files);
		const ts = await run(
			generate(document, { ...corpusOptions, importExtension: '.ts' }),
		);
		const index =
			ts.files.find((f) => f.path === 'index.ts')?.content ?? '';
		expect(index).toMatch(/export \* from "\.\/ids\.ts";/);
		const relative = ts.files.flatMap((f) =>
			[...f.content.matchAll(/from "(\.\/[^"]+)"/g)].map((m) => m[1]),
		);
		expect(relative.length).toBeGreaterThan(0);
		expect(relative.every((s) => s?.endsWith('.ts'))).toBe(true);
		expect(
			(
				await failure(
					generate(document, {
						...corpusOptions,
						importExtension: '.mjs',
					}),
				)
			).message,
		).toMatch(/importExtension/);
	});

	it('`.ts` imports typecheck with allowImportingTsExtensions and load under Node type stripping', async () => {
		const document = readJson(compiledPath('corpus'));
		const tables = document.tables as Array<Record<string, unknown>>;
		const person = tables.find((table) => table.name === 'person');
		tables.push({
			...person,
			name: 'binding',
			fields: [],
			indexes: [],
			events: [],
			idKey: {
				kind: 'tuple',
				items: [
					{ kind: 'string' },
					{ kind: 'record', tables: ['person'] },
				],
			},
		});
		const result = await run(
			generate(withDigest(document), {
				...corpusOptions,
				importExtension: '.ts',
			}),
		);
		const dir = mkdtempSync(join(import.meta.dirname, 'tmp-ts-ext-'));
		try {
			mkdirSync(join(dir, 'generated'));
			for (const file of result.files)
				writeFileSync(join(dir, 'generated', file.path), file.content);
			writeFileSync(
				join(dir, 'tsconfig.json'),
				JSON.stringify({
					extends: '../types/tsconfig.json',
					compilerOptions: { allowImportingTsExtensions: true },
					include: ['./generated/*.ts'],
				}),
			);
			const tsc = join(
				import.meta.dirname,
				'..',
				'node_modules',
				'typescript',
				'bin',
				'tsc',
			);
			const compiled = await runChild('node', [tsc, '-p', dir]);
			expect(`${compiled.stdout}${compiled.stderr}`).toBe('');
			expect(compiled.status).toBe(0);

			const [major = 0, minor = 0] = spawnSync(
				'node',
				['-p', 'process.versions.node'],
				{ encoding: 'utf8' },
			)
				.stdout.trim()
				.split('.')
				.map(Number);
			if (major < 22 || (major === 22 && minor < 6)) {
				// Node below 22.6 has no type stripping; nothing to load.
				return;
			}
			// The generated modules import the package by name: resolve it, as a
			// consumer does, to its built entry point.
			const pkg = join(import.meta.dirname, '..');
			const built = join(pkg, 'dist', 'index.js');
			const newest = (dir: string): number =>
				Math.max(
					...readdirSync(dir, { withFileTypes: true }).map((entry) =>
						entry.isDirectory()
							? newest(join(dir, entry.name))
							: statSync(join(dir, entry.name)).mtimeMs,
					),
				);
			if (
				!existsSync(built) ||
				statSync(built).mtimeMs < newest(join(pkg, 'src'))
			) {
				const built = await runChild(
					'node',
					[
						join(
							pkg,
							'node_modules',
							'tsup',
							'dist',
							'cli-default.js',
						),
					],
					{ cwd: pkg },
				);
				expect(built.status, built.stderr).toBe(0);
			}
			writeFileSync(
				join(dir, 'load.ts'),
				[
					"import { Schema } from 'effect';",
					"import { RecordId } from 'surrealdb';",
					"import { BindingId, PersonId, manifest } from './generated/index.ts';",
					"const id: unknown = new RecordId('person', 'ann');",
					'Schema.decodeUnknownSync(PersonId)(id);',
					"Schema.decodeUnknownSync(BindingId)(new RecordId('binding', ['admin', id]));",
					'console.log(manifest.store);',
				].join('\n'),
			);
			const flags =
				major === 22 || (major === 23 && minor < 6)
					? ['--experimental-strip-types']
					: [];
			const loaded = spawnSync(
				'node',
				[...flags, '--no-warnings', join(dir, 'load.ts')],
				{ encoding: 'utf8' },
			);
			expect(loaded.stderr).toBe('');
			expect(loaded.stdout.trim()).toBe('corpus');
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
		// With a stale dist/ it builds the package first.
	}, 300_000);

	it('closes an object without declared children unless it is FLEXIBLE or its table SCHEMALESS', async () => {
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as {
			name: string;
			schemafull: boolean;
			fields: Array<Record<string, unknown>>;
		};
		const name = team.fields.find(
			(f) => (f.path as string[])[0] === 'name',
		) as Record<string, unknown>;
		team.fields.push(
			{
				...structuredClone(name),
				path: ['bare'],
				kind: { kind: 'object' },
			},
			{
				...structuredClone(name),
				path: ['flex'],
				kind: { kind: 'object' },
				flexible: true,
			},
		);
		team.fields.sort((x, y) =>
			JSON.stringify(x.path) < JSON.stringify(y.path) ? -1 : 1,
		);
		const loose = {
			...structuredClone(team),
			name: 'team_loose',
			schemafull: false,
		};
		document.tables.push(loose as unknown as Record<string, unknown>);
		document.tables.sort((x, y) =>
			(x.name as string) < (y.name as string) ? -1 : 1,
		);
		const result = await run(
			generate(withDigest(document), { ...corpusOptions }),
		);
		const module = (file: string) =>
			result.files.find((f) => f.path === file)?.content ?? '';
		expect(module('team.ts')).toMatch(
			/\tbare: Schema\.Record\(Schema\.String, Schema\.Never\),/,
		);
		expect(module('team.ts')).toMatch(
			/\tflex: Schema\.Record\(Schema\.String, SurrealSchema\.SurrealValue\),/,
		);
		expect(module('team.ts')).not.toMatch(
			/bare: Schema\.Record\(Schema\.String, SurrealSchema\.SurrealValue\)/,
		);
		expect(module('team-loose.ts')).toMatch(
			/\tbare: Schema\.Record\(Schema\.String, SurrealSchema\.SurrealValue\),/,
		);
		// The JSON world follows the same rule.
		expect(module('team.ts')).toMatch(
			/TeamJsonFields = \{[^}]*bare: Schema\.Record\(Schema\.String, Schema\.Never\)/,
		);
	});

	it('prints a closed object with no fields as SurrealSchema.EmptyObject, never Schema.Struct({})', async () => {
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as {
			fields: Array<Record<string, unknown>>;
		};
		const name = team.fields.find(
			(f) => (f.path as string[])[0] === 'name',
		) as Record<string, unknown>;
		team.fields.push({
			...structuredClone(name),
			path: ['nothing'],
			kind: { kind: 'objectLiteral', fields: [] },
		});
		team.fields.sort((x, y) =>
			JSON.stringify(x.path) < JSON.stringify(y.path) ? -1 : 1,
		);
		const result = await run(
			generate(withDigest(document), { ...corpusOptions }),
		);
		const team_ts =
			result.files.find((f) => f.path === 'team.ts')?.content ?? '';
		// The `{}` literal kind: SurrealDB 3.3 refuses `{ a: 1 }` for it.
		expect(team_ts).toMatch(/\tnothing: SurrealSchema\.EmptyObject,/);
		expect(team_ts).not.toContain('Schema.Struct({})');

		// The corpus: tables with only an id take exactly {} as their content;
		// open rows keep the empty base of their record rest.
		const corpus = await run(
			generate(readJson(compiledPath('corpus')), corpusOptions),
		);
		const sink =
			corpus.files.find((f) => f.path === 'sink.ts')?.content ?? '';
		for (const operation of ['Create', 'Merge', 'Content']) {
			expect(sink).toContain(
				`export const Sink${operation} = SurrealSchema.EmptyObject;`,
			);
		}
		for (const file of corpus.files) {
			for (const line of file.content.split('\n')) {
				if (!line.includes('Schema.Struct({})')) continue;
				expect(line, file.path).toMatch(
					/Schema\.StructWithRest\(Schema\.Struct\(\{\}\), \[Schema\.Record\(/,
				);
			}
		}
	});

	it('shares a nested object that is the same in every variant, and names the ones that are not', async () => {
		const document = example();
		const team = document.tables.find((t) => t.name === 'team') as {
			fields: Array<Record<string, unknown>>;
		};
		const name = team.fields.find(
			(f) => (f.path as string[])[0] === 'name',
		) as Record<string, unknown>;
		const field = (path: string[], extra: Record<string, unknown>) => ({
			...structuredClone(name),
			path,
			...extra,
		});
		team.fields.push(
			// READONLY: excluded from Merge and Content, so identical where used.
			field(['frozen'], { kind: { kind: 'object' }, readonly: true }),
			field(['frozen', 'kind'], { kind: { kind: 'string' } }),
			// Merge merges nested objects: its children are partial there.
			field(['after'], { kind: { kind: 'object' } }),
			field(['after', 'kind'], { kind: { kind: 'string' } }),
		);
		team.fields.sort((x, y) =>
			JSON.stringify(x.path) < JSON.stringify(y.path) ? -1 : 1,
		);
		const result = await run(
			generate(withDigest(document), { ...corpusOptions }),
		);
		const module =
			result.files.find((f) => f.path === 'team.ts')?.content ?? '';
		const fields = module.slice(
			module.indexOf('export const TeamFields'),
			module.indexOf('} as const;'),
		);
		expect(fields).toMatch(/frozen: Schema\.Struct\(\{/);
		expect(fields).not.toMatch(/after:/);
		expect(module).toMatch(
			/Not listed, because their schema differs by operation: `after` \(its children are partial in Merge\)\./,
		);

		// The shared nested object refines in every variant that uses it.
		const dir = mkdtempSync(join(import.meta.dirname, 'tmp-nested-'));
		try {
			for (const file of result.files)
				writeFileSync(join(dir, file.path), file.content);
			const { TeamTable } = (await import(join(dir, 'team.ts'))) as {
				TeamTable: TableDescriptor;
			};
			const Teams = refine(TeamTable, {
				frozen: (s: Schema.Top) =>
					(s as Schema.Struct<{ kind: Schema.String }>).check(
						Schema.makeFilter(({ kind }) => kind !== 'thawed'),
					),
			} as never) as TableDescriptor;
			const decodes = (schema: Schema.Top | undefined, value: unknown) =>
				Exit.isSuccess(
					Schema.decodeUnknownExit(
						schema as Schema.Codec<unknown, unknown>,
					)(value),
				);
			const create = (kind: string) => ({
				name: 'Core',
				frozen: { kind },
				after: { kind: 'x' },
			});
			const row = (kind: string) => ({
				id: new RecordId('team', 't'),
				...create(kind),
			});
			expect(decodes(Teams.select, row('frozen'))).toBe(true);
			expect(decodes(Teams.select, row('thawed'))).toBe(false);
			expect(decodes(Teams.create, create('thawed'))).toBe(false);
			expect(decodes(TeamTable.create, create('thawed'))).toBe(true);
			expect(() =>
				refine(TeamTable, { after: (s: Schema.Top) => s } as never),
			).toThrow(/`after` is not a shared field/);
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
