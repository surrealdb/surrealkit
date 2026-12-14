import { createHash } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { Effect, Layer, Schema } from 'effect';
import { Database, Namespace, Surreal } from 'surrealdb';
import { layer, TestTransport } from 'surrealdb/testing';
import { expect, it } from 'vitest';
import { checkStore, SurrealClient } from '../src/client/index.js';
import { keyAlias, Table } from '../src/emitter/document.js';
import {
	decodeDocument,
	generate,
	semanticDigest,
} from '../src/emitter/index.js';
import { storePin } from '../src/internal/store-pin.js';
import { create, createInput, insert, param } from '../src/statement/index.js';
import { type Db, startEngine } from './engine.js';
import {
	manifest,
	PairContent,
	PairCreate,
	PairMerge,
	store,
	storeLayer,
	TicketContent,
	TicketCreate,
	TicketMerge,
	TicketTable,
} from './golden/checked/index.js';

const read = (name: string) =>
	readFileSync(join(import.meta.dirname, 'fixtures/checked', name), 'utf8');
const document = Effect.runSync(
	decodeDocument(JSON.parse(read('schema.v2.json'))),
);
const sha256 = (text: string) =>
	createHash('sha256').update(text, 'utf8').digest('hex');
const options = { store: 'checked', layer: true };
const digest = `sha256:${sha256(storePin(manifest, document))}`;

it('emits the optional checked module deterministically from the same document', () => {
	const generateFiles = () =>
		Effect.runSync(generate(document, options, { sha256 })).files;
	const files = generateFiles();
	const folder = join(import.meta.dirname, 'golden/checked');
	expect(files.map((f) => f.path)).toEqual(readdirSync(folder).sort());
	for (const file of files)
		expect(file.content).toEqual(
			readFileSync(join(folder, file.path), 'utf8'),
		);
	expect(generateFiles()).toEqual(files);
	const customized = Effect.runSync(
		generate(
			document,
			{ ...options, fields: { 'pair.id': { int: 'bigint' } } },
			{ sha256 },
		),
	);
	expect(
		customized.files.find((file) => file.path === 'pair.ts')?.content,
	).toContain('serial: SurrealSchema.Int64,');
	// A different typed record key must never resolve to the same StoreService.
	for (const name of ['manifest.ts', '_layer.ts']) {
		const original = files.find((file) => file.path === name)?.content;
		const alternate = customized.files.find(
			(file) => file.path === name,
		)?.content;
		expect(alternate).toBeDefined();
		expect(alternate).not.toEqual(original);
	}
	expect(
		Effect.runSync(generate(document, { store: 'checked' })).files.some(
			(file) => file.path === '_layer.ts',
		),
	).toBe(false);
	expect(() => Effect.runSync(generate(document, options))).toThrow(
		/SHA-256/,
	);
	expect(() =>
		Effect.runSync(
			generate(
				{ ...document, semanticDigest: `sha256:${'f'.repeat(64)}` },
				options,
				{ sha256 },
			),
		),
	).toThrow(/semanticDigest mismatch/);
	expect(() =>
		Effect.runSync(
			generate(
				document,
				{
					...options,
					fields: { 'ticket.code': { create: 'optional' } },
				},
				{ sha256 },
			),
		),
	).toThrow(/alias/);
});

it('requires a static key expression with sufficient matching metadata', () => {
	const [pair, ticket] = document.tables;
	if (!ticket || !pair) throw new Error('missing fixture tables');
	const [code] = ticket.fields;
	const [city] = pair.fields;
	if (!code || !city) throw new Error('missing fixture fields');
	const { idKey: _, ...untyped } = ticket;
	expect(keyAlias(untyped, code)).toBeUndefined();
	expect(
		keyAlias({ ...pair, idKeyNames: ['place', 'number'] }, city),
	).toEqual({ kind: 'component', position: 0, name: 'place' });
	for (const field of [
		{ ...city, readonly: false },
		{ ...city, path: ['address', 'city'] },
		{ ...city, optional: true },
		{ ...city, kind: { kind: 'int' as const } },
		{ ...city, value: { expr: 'record::id(id)[0]', readsInput: true } },
		...[
			'city',
			'record::id(id)[2]',
			'record::id(id)[$part]',
			'<string>record::id(id)[0]',
		].map((expr) => ({ ...city, value: { expr, readsInput: false } })),
	])
		expect(keyAlias(pair, field)).toBeUndefined();
});

it('forbids alias inputs on each generated write codec and direct statement', async () => {
	expect(() =>
		// @ts-expect-error a mirror of the record key is never client input
		createInput(TicketTable, 'code'),
	).toThrow(/Unknown create field/);
	expect(TicketTable.idAliases).toEqual({
		code: { kind: 'key' },
		mirror: { kind: 'key' },
	});
	expect(store.tables.pair.idAliases).toEqual({
		city: { kind: 'component', position: 0 },
		serial: { kind: 'component', position: 1 },
	});
	for (const codec of [TicketCreate, TicketContent, TicketMerge]) {
		for (const key of ['code', 'mirror']) {
			for (const value of ['overwrite', undefined]) {
				expect(() =>
					Schema.encodeUnknownSync(codec)({
						other: 'x',
						[key]: value,
					}),
				).toThrow();
				expect(() =>
					Schema.decodeUnknownSync(codec)({
						other: 'x',
						[key]: value,
					}),
				).toThrow();
			}
		}
	}
	for (const codec of [PairCreate, PairContent, PairMerge]) {
		expect(() => Schema.encodeUnknownSync(codec)({ city: 'x' })).toThrow();
		expect(() => Schema.decodeUnknownSync(codec)({ serial: 1 })).toThrow();
	}
	const statement = create(TicketTable)
		.content(param('row', TicketCreate))
		.build();
	expect(
		await Effect.runPromise(statement.bind({ row: { other: 'ok' } })),
	).toEqual({ row: { other: 'ok' } });
	const raw = { other: 'x', code: 'wrong' };
	const outcome = await Effect.runPromise(
		Effect.flip(Reflect.apply(statement.bind, statement, [{ row: raw }])),
	);
	expect(outcome).toMatchObject({
		_tag: 'StatementEncodeError',
		binding: 'row',
	});
	const custom = param(
		'x',
		Schema.Struct({ code: Schema.String, other: Schema.String }),
	);
	expect(() =>
		Reflect.apply(create(TicketTable).content, undefined, [custom]),
	).toThrow(/alias/);
	expect(() =>
		Reflect.apply(insert, undefined, [
			TicketTable,
			param(
				'rows',
				Schema.Array(
					Schema.Struct({
						mirror: Schema.String,
						other: Schema.String,
					}),
				),
			),
		]),
	).toThrow(/alias/);
	for (const codec of [
		Schema.Unknown,
		Schema.Record(Schema.String, Schema.Unknown),
	]) {
		expect(() =>
			Reflect.apply(create(TicketTable).content, undefined, [
				param('unverified', codec),
			]),
		).toThrow(/alias/);
	}
	const rows = insert(TicketTable, param('row', TicketCreate));
	expect(() =>
		Reflect.apply(rows.onDuplicate, rows, [() => ({ code: 'overwrite' })]),
	).toThrow(/ON DUPLICATE/);
});

const supplied = Surreal.layer({
	namespace: Namespace('kit'),
	database: Database('checked'),
});
const dry = (result: unknown) =>
	supplied.pipe(
		Layer.provideMerge(
			layer({
				version: 'surrealdb-4.0.2',
				script: {
					query: () =>
						Effect.succeed([{ status: 'OK', time: '1ms', result }]),
				},
			}),
		),
	);
it('distinguishes absent or malformed evidence, scope, stale content and incompatible pins', async () => {
	const failure = <A, E>(program: Effect.Effect<A, E, Surreal>) =>
		Effect.runPromise(
			program.pipe(Effect.flip, Effect.provide(dry(undefined))),
		);
	expect(
		await failure(storeLayer.check(Effect.fail('no permission'))),
	).toMatchObject({ _tag: 'StoreMetadataUnavailable', reason: 'snapshot' });
	expect(
		await failure(storeLayer.check(Effect.succeed(manifest))),
	).toMatchObject({ _tag: 'StoreMetadataUnavailable', reason: 'snapshot' });
	const compiled = {
		...document,
		provenance: {
			...document.provenance,
			source: { kind: 'compile', modules: ['default'], files: [] },
		},
	};
	expect(
		await failure(storeLayer.check(Effect.succeed(compiled))),
	).toMatchObject({ _tag: 'StoreMetadataUnavailable', reason: 'snapshot' });
	const observe = Effect.succeed(document);
	expect(await failure(storeLayer.check(observe))).toMatchObject({
		_tag: 'StoreMetadataUnavailable',
		reason: 'catalog',
	});
	const source = {
		kind: 'introspect',
		namespace: 'kit',
		database: 'different',
	};
	expect(
		await failure(
			storeLayer.check(
				Effect.succeed({
					...document,
					provenance: { ...document.provenance, source },
				}),
			),
		),
	).toMatchObject({ _tag: 'StoreSchemaChanged', reason: 'scope' });
	const replaced = {
		...document,
		tables: document.tables.map((table) => ({
			...table,
			define: 'untrusted',
		})),
	};
	expect(
		await failure(storeLayer.check(Effect.succeed(replaced))),
	).toMatchObject({ _tag: 'StoreSchemaChanged', reason: 'pin' });
	const changed = {
		...document,
		tables: document.tables.map((table) => ({
			...table,
			schemafull: false,
		})),
	};
	for (const metadata of [
		changed,
		{ ...changed, semanticDigest: semanticDigest(changed, sha256) },
	]) {
		expect(
			await failure(storeLayer.check(Effect.succeed(metadata))),
		).toMatchObject({ _tag: 'StoreSchemaChanged', reason: 'digest' });
	}
	for (const invalid of [
		{ ...manifest, peers: { ...manifest.peers, effect: 'wrong' } },
		{ ...manifest, profile: { ...manifest.profile, int: 'bigint' } },
	]) {
		expect(
			await failure(checkStore(store, invalid, digest, observe)),
		).toMatchObject({ _tag: 'StoreSchemaChanged', reason: 'pin' });
	}
});

async function checkEvent(db: Db, namespace: string) {
	const events = Schema.decodeUnknownSync(Table.fields.events)(
		JSON.parse(read('events.json')),
	);
	const declared = {
		...document,
		provenance: {
			...document.provenance,
			source: { kind: 'introspect', namespace, database: namespace },
		},
		tables: document.tables.map((table) =>
			table.name === 'ticket' ? { ...table, events } : table,
		),
	} as const;
	const snapshot = {
		...declared,
		semanticDigest: semanticDigest(declared, sha256),
	};
	const contract = { ...manifest, semanticDigest: snapshot.semanticDigest };
	const check = checkStore(
		store,
		contract,
		`sha256:${sha256(storePin(contract, snapshot))}`,
		Effect.succeed(snapshot),
	);
	const write = (settings = 'ASYNC RETRY 3 MAXDEPTH 2', comment = 'audit') =>
		db.query(
			`DEFINE EVENT OVERWRITE review ON ticket ${settings} WHEN false THEN (RETURN true) COMMENT '${comment}';`,
		);
	await write();
	try {
		expect(await db.runEffect(check)).toBe(store);
		for (const change of [
			() => write('ASYNC RETRY 2 MAXDEPTH 2'),
			() => write('ASYNC RETRY 3 MAXDEPTH 1'),
			() => write(''),
			() => write(undefined, 'changed'),
		]) {
			await change();
			expect(await db.runEffect(Effect.flip(check))).toMatchObject({
				_tag: 'StoreSchemaChanged',
				reason: 'catalog',
			});
			await write();
			expect(await db.runEffect(check)).toBe(store);
		}
	} finally {
		await db.query('REMOVE EVENT review ON ticket;');
	}
}

// A captured observation is independent of subsequent live changes. The
// argument order, optionality, return type and permissions can change while
// the function's name and entire block remain the same.
async function checkFunction(db: Db, namespace: string) {
	const declared = {
		...document,
		provenance: {
			...document.provenance,
			source: { kind: 'introspect', namespace, database: namespace },
		},
		functions: [
			{
				name: 'fn::counter',
				args: [
					{
						name: 'x',
						kind: { kind: 'int' },
						optional: false,
						omittable: false,
					},
					{
						name: 'y',
						kind: { kind: 'int' },
						optional: false,
						omittable: false,
					},
					{
						name: 'z',
						kind: { kind: 'int' },
						optional: true,
						omittable: true,
					},
				],
				returns: { kind: 'option', item: { kind: 'int' } },
				block: '{ RETURN $x }',
				permissions: true,
			},
		],
	} as const;
	const snapshot = {
		...declared,
		semanticDigest: semanticDigest(declared, sha256),
	};
	const contract = { ...manifest, semanticDigest: snapshot.semanticDigest };
	const pin = `sha256:${sha256(storePin(contract, snapshot))}`;
	const check = checkStore(store, contract, pin, Effect.succeed(snapshot));
	const args = '$x: int, $y: int, $z: option<int>';
	const returned = 'option<int>';
	const define = (params = args, kind = returned, grants = 'FULL') =>
		db.query(
			`DEFINE FUNCTION OVERWRITE fn::counter(${params}) -> ${kind} { RETURN $x } PERMISSIONS ${grants};`,
		);
	await define();
	expect(await db.runEffect(check)).toBe(store);
	for (const change of [
		() => define('$x: string, $y: int, $z: option<int>'),
		() => define('$y: int, $x: int, $z: option<int>'),
		() => define('$x: int, $y: int, $z: int'),
		() => define(args, 'int'),
		() => define(args, returned, 'NONE'),
	]) {
		await change();
		expect(await db.runEffect(Effect.flip(check))).toMatchObject({
			_tag: 'StoreSchemaChanged',
			reason: 'catalog',
		});
		await define();
		expect(await db.runEffect(check)).toBe(store);
	}
}

it('uses the supplied session and the Kit client Layer, with only INFO calls and no DDL', async () => {
	const engine = await startEngine();
	try {
		const { db, namespace, version } = engine;
		await db.query(read('schema.surql'));
		// A synced database contains bookkeeping tables absent from compilation.
		await db.query(
			'DEFINE TABLE __entity SCHEMAFULL; DEFINE TABLE __rollout SCHEMAFULL; DEFINE TABLE __seed SCHEMAFULL;',
		);
		const scope = {
			...document,
			provenance: {
				...document.provenance,
				source: { kind: 'introspect', namespace, database: namespace },
			},
		};
		const evidence = Effect.succeed(scope);
		const program = Effect.gen(function* () {
			const service = yield* storeLayer.StoreService;
			const kit = yield* SurrealClient;
			expect(typeof kit.run).toBe('function');
			return service;
		}).pipe(Effect.provide(storeLayer.layer(evidence)));
		const [ticket, pair] = await db.query(
			'CREATE ticket:hello SET other="ok"; CREATE pair:["city",42];',
		);
		expect(ticket).toMatchObject([{ code: 'hello', mirror: 'hello' }]);
		expect(pair).toMatchObject([{ city: 'city', serial: 42 }]);
		if (!version.match(/^(?:surrealdb-)?4\.0\.2(?:\+|$)/)) {
			expect(await db.runEffect(Effect.flip(program))).toMatchObject({
				_tag: 'StoreSchemaChanged',
				reason: 'engine',
			});
			return;
		}
		const ignored = {
			...scope,
			diagnostics: [
				{
					severity: 'warning',
					code: 'field-id-clauses-ignored',
					source: 'id',
					table: 'ticket',
					field: ['id'],
					reason: 'Only the key kind is represented in v2.',
				},
			],
		};
		expect(
			await db.runEffect(
				Effect.flip(storeLayer.check(Effect.succeed(ignored))),
			),
		).toMatchObject({
			_tag: 'StoreMetadataUnavailable',
			reason: 'catalog',
		});
		const before = await db.query(
			'INFO FOR DB; INFO FOR TABLE ticket; INFO FOR TABLE pair;',
		);
		expect(await db.runEffect(program)).toBe(store);
		expect(
			await db.query(
				'INFO FOR DB; INFO FOR TABLE ticket; INFO FOR TABLE pair;',
			),
		).toEqual(before);
		const responses = new Map<string, unknown>();
		for (const name of ['DB', 'TABLE ⟨ticket⟩', 'TABLE ⟨pair⟩']) {
			for (const suffix of ['', ' STRUCTURE']) {
				const sql = `INFO FOR ${name}${suffix};`;
				const [value] = await db.query(sql);
				responses.set(sql, value);
			}
		}
		const transport = layer({
			version: 'surrealdb-4.0.2',
			script: {
				query: (call) =>
					Effect.succeed([
						{
							status: 'OK',
							time: '1ms',
							result: responses.get(String(call.params[0])),
						},
					]),
			},
		});
		const calls = await Effect.runPromise(
			Effect.gen(function* () {
				const controls = yield* TestTransport;
				const start = (yield* controls.received).length;
				yield* Effect.gen(function* () {
					expect(yield* storeLayer.StoreService).toBe(store);
					yield* SurrealClient;
				}).pipe(
					Effect.provide(storeLayer.layer(Effect.succeed(document))),
				);
				return (yield* controls.received)
					.slice(start)
					.map((r) => r.call);
			}).pipe(
				Effect.provide(supplied.pipe(Layer.provideMerge(transport))),
			),
		);
		expect(
			calls
				.filter((c) => c.method === 'query')
				.map((c) => String(c.params[0]))
				.sort(),
		).toEqual([...responses.keys()].sort());
		expect(
			calls.every((c) => c.method === 'query' || c.method === 'version'),
		).toBe(true);
		// Check each change against the same captured document. Restoring the
		// original definition must make the check pass again before the next.
		await db.query('DELETE pair');
		for (const [change, restore] of [
			['DEFINE TABLE extra SCHEMAFULL', 'REMOVE TABLE extra'],
			[
				'DEFINE FIELD OVERWRITE id ON ticket TYPE string PERMISSIONS FOR select NONE',
				'DEFINE FIELD OVERWRITE id ON ticket TYPE string',
			],
			[
				"DEFINE FIELD OVERWRITE id ON ticket TYPE string DEFAULT 'fallback'",
				'DEFINE FIELD OVERWRITE id ON ticket TYPE string',
			],
			[
				'DEFINE FIELD extra ON ticket TYPE option<string>',
				'REMOVE FIELD extra ON ticket',
			],
			[
				'DEFINE FIELD OVERWRITE serial ON pair COMPUTED record::id(id)[0]',
				'DEFINE FIELD OVERWRITE serial ON pair COMPUTED record::id(id)[1]',
			],
			[
				'DEFINE FIELD OVERWRITE id ON pair TYPE [string, string]',
				'DEFINE FIELD OVERWRITE id ON pair TYPE [string, int]',
			],
			[
				"DEFINE INDEX OVERWRITE by_other ON ticket FIELDS other UNIQUE COMMENT 'changed'",
				'DEFINE INDEX OVERWRITE by_other ON ticket FIELDS other UNIQUE',
			],
			[
				'REMOVE INDEX by_other ON ticket',
				'DEFINE INDEX by_other ON ticket FIELDS other UNIQUE',
			],
		] as const) {
			await db.query(change);
			expect(await db.runEffect(Effect.flip(program))).toMatchObject({
				_tag: 'StoreSchemaChanged',
				reason: 'catalog',
			});
			await db.query(restore);
			expect(await db.runEffect(program)).toBe(store);
		}
		await checkEvent(db, namespace);
		await checkFunction(db, namespace);
	} finally {
		await engine.stop();
	}
});
