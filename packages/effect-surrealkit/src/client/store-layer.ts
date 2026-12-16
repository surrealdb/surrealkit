/** Check an independently introspected v2 document against the supplied
 * Surreal connection. This module never opens a database or applies DDL. */

import { Data, Effect, Option, Schema, Stream } from 'effect';
import { Digest } from 'effect/crypto';
import { Surreal } from 'surrealdb';
import { canonicalJson, semanticProjection } from '../emitter/canonical.js';
import {
	decodeDocument,
	FieldPermissions,
	type Kind,
	kindText,
	Permission,
	type SchemaDocument,
	type Table,
} from '../emitter/document.js';
import { EMITTER_VERSION, PEER_VERSIONS } from '../emitter/version.js';
import { compareStore } from '../internal/schema-drift.js';
import { type StoreManifest, storePin } from '../internal/store-pin.js';
import { tableName } from '../statement/table.js';
import type { StoreDescriptor } from '../table.js';

/** The source is readable and disagrees with the generated contract. */
export class StoreSchemaChanged extends Data.TaggedError('StoreSchemaChanged')<{
	readonly reason: 'pin' | 'scope' | 'engine' | 'digest' | 'catalog';
}> {}
/** The supplied observation or the current session cannot establish compatibility. */
export class StoreMetadataUnavailable extends Data.TaggedError(
	'StoreMetadataUnavailable',
)<{
	readonly reason: 'snapshot' | 'scope' | 'engine' | 'digest' | 'catalog';
}> {}
const changed = (reason: StoreSchemaChanged['reason']) =>
	new StoreSchemaChanged({ reason });
const missing = (reason: StoreMetadataUnavailable['reason']) =>
	new StoreMetadataUnavailable({ reason });

const hash = (render: () => string) =>
	Effect.gen(function* () {
		const text = yield* Effect.try({
			try: render,
			catch: () => missing('digest'),
		});
		const bytes = yield* Stream.make(text).pipe(
			Stream.encodeText,
			Stream.runHead,
		);
		if (Option.isNone(bytes)) return yield* Effect.fail(missing('digest'));
		const service = yield* Digest.Digest;
		const hex = yield* service.digestHex(Digest.sha256, bytes.value);
		return `sha256:${hex}`;
	}).pipe(
		Effect.provide(Digest.layerWebCrypto),
		Effect.catchDefect(() => Effect.fail(missing('digest'))),
	);

const database = Schema.Struct({
	functions: Schema.Array(
		Schema.Struct({
			name: Schema.String,
			args: Schema.Array(Schema.Tuple([Schema.String, Schema.String])),
			returns: Schema.optionalKey(Schema.String),
			block: Schema.String,
			permissions: Permission,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	tables: Schema.Array(
		Schema.Struct({
			name: Schema.String,
			kind: Schema.Struct({
				kind: Schema.String,
				in: Schema.optionalKey(Schema.Array(Schema.Unknown)),
				out: Schema.optionalKey(Schema.Array(Schema.Unknown)),
				enforced: Schema.optionalKey(Schema.Boolean),
			}),
		}),
	),
});
// Retain additional clauses to distinguish a plain id from one carrying a
// default, assertion or another constraint that v2 cannot represent.
const liveField = Schema.StructWithRest(
	Schema.Struct({
		name: Schema.String,
		kind: Schema.optionalKey(Schema.String),
		permissions: Schema.optionalKey(FieldPermissions),
		readonly: Schema.optionalKey(Schema.Boolean),
		components: Schema.optionalKey(
			Schema.Array(
				Schema.Struct({
					name: Schema.String,
					kind: Schema.String,
					position: Schema.Number,
				}),
			),
		),
	}),
	[Schema.Record(Schema.String, Schema.Unknown)],
);
const tableStructure = Schema.Struct({
	events: Schema.Array(
		Schema.Struct({
			name: Schema.String,
			when: Schema.String,
			body: Schema.Array(Schema.String),
			async: Schema.optionalKey(Schema.Boolean),
			retry: Schema.optionalKey(Schema.Number),
			maxdepth: Schema.optionalKey(Schema.Number),
			comment: Schema.optionalKey(Schema.String),
		}).pipe(Schema.encodeKeys({ body: 'then' })),
	),
	fields: Schema.Array(liveField),
	indexes: Schema.Array(
		Schema.Struct({
			name: Schema.String,
			cols: Schema.optionalKey(Schema.Array(Schema.String)),
			index: Schema.optionalKey(Schema.String),
			comment: Schema.optionalKey(Schema.String),
		}),
	),
});
const definitions = Schema.Record(Schema.String, Schema.String);
const dbText = Schema.Struct({ tables: definitions });
const tableText = Schema.Struct({ fields: definitions });

const read = <S extends Schema.Codec<unknown, unknown>>(
	db: Surreal['Service'],
	text: string,
	schema: S,
) =>
	db.query(text).pipe(
		Effect.flatMap(([value]) => Schema.decodeUnknownEffect(schema)(value)),
		Effect.mapError(() => missing('catalog')),
	);

// STRUCTURE writes options as unions with NONE, even in a collection.
function catalogKind(kind: Kind): Kind {
	switch (kind.kind) {
		case 'option':
			return {
				kind: 'union',
				variants: [{ kind: 'none' }, catalogKind(kind.item)],
			};
		case 'array':
		case 'set':
			return { ...kind, item: catalogKind(kind.item) };
		case 'tuple':
			return { ...kind, items: kind.items.map(catalogKind) };
		case 'union':
			return { ...kind, variants: kind.variants.map(catalogKind) };
		case 'objectLiteral':
			return {
				...kind,
				fields: kind.fields.map((field) => ({
					...field,
					kind: catalogKind(field.kind),
				})),
			};
		default:
			return kind;
	}
}

function matchesFunction(
	fn: SchemaDocument['functions'][number],
	live: (typeof database.Type.functions)[number],
) {
	const args = fn.args.map((arg) => [
		arg.name,
		kindText(
			catalogKind(
				arg.optional && arg.kind.kind !== 'none'
					? { kind: 'option', item: arg.kind }
					: arg.kind,
			),
		),
	]);
	return (
		live.block === fn.block &&
		live.permissions === fn.permissions &&
		live.comment === fn.comment &&
		live.returns ===
			(fn.returns ? kindText(catalogKind(fn.returns)) : undefined) &&
		canonicalJson(live.args) === canonicalJson(args)
	);
}

const keyProperties = new Set([
	'name',
	'table',
	'kind',
	'readonly',
	'permissions',
	'components',
]);
function checkId(table: Table, id: typeof liveField.Type | undefined) {
	const key = table.idKey;
	if (!key) return id ? changed('catalog') : undefined;
	if (!id?.kind || !id.permissions || id.readonly === undefined)
		return missing('catalog');
	if (
		id.kind !== kindText(catalogKind(key)) ||
		id.readonly ||
		Object.values(id.permissions).some((rule) => rule !== true) ||
		Object.keys(id).some((name) => !keyProperties.has(name))
	)
		return changed('catalog');
	if (
		id.components?.some((component, position) => {
			const item = key.kind === 'tuple' ? key.items[position] : undefined;
			return (
				!item ||
				component.position !== position ||
				component.kind !== kindText(catalogKind(item))
			);
		})
	)
		return changed('catalog');
	return undefined;
}

const checkFields = (db: Surreal['Service'], table: Table) =>
	Effect.gen(function* () {
		const name = tableName(table);
		const actual = yield* read(db, `INFO FOR TABLE ${name};`, tableText);
		const wanted = table.fields.map((field) => field.define);
		if (wanted.some((text) => !text))
			return yield* Effect.fail(missing('catalog'));
		const found = Object.entries(actual.fields)
			.filter(([name]) => name !== 'id')
			.map(([, text]) => text);
		if (canonicalJson(found.sort()) !== canonicalJson(wanted.sort()))
			return yield* Effect.fail(changed('catalog'));
		const structure = yield* read(
			db,
			`INFO FOR TABLE ${name} STRUCTURE;`,
			tableStructure,
		);
		const issue = checkId(
			table,
			structure.fields.find((field) => field.name === 'id'),
		);
		if (issue) return yield* Effect.fail(issue);
		if (structure.events.length !== table.events.length)
			return yield* Effect.fail(changed('catalog'));
		for (const event of table.events) {
			const actual = structure.events.find(
				(other) => other.name === event.name,
			);
			if (
				!actual ||
				actual.when !== event.when ||
				(actual.async ?? false) !== event.async ||
				actual.retry !== event.retry ||
				actual.maxdepth !== event.maxDepth ||
				actual.comment !== event.comment ||
				canonicalJson(actual.body) !== canonicalJson(event.then)
			)
				return yield* Effect.fail(changed('catalog'));
		}
		if (structure.indexes.length !== table.indexes.length)
			return yield* Effect.fail(changed('catalog'));
		for (const index of table.indexes) {
			const live = structure.indexes.find(
				(entry) => entry.name === index.name,
			);
			if (
				!live ||
				(live.index ?? '') !== index.clause ||
				live.comment !== index.comment
			)
				return yield* Effect.fail(changed('catalog'));
		}
		return structure;
	});

const checkCatalog = (
	db: Surreal['Service'],
	store: StoreDescriptor,
	doc: SchemaDocument,
) =>
	Effect.gen(function* () {
		// build_id_key deliberately omits these clauses from a v2 document.
		if (
			doc.diagnostics.some(
				(diagnostic) => diagnostic.code === 'field-id-clauses-ignored',
			)
		)
			return yield* Effect.fail(missing('catalog'));
		const info = yield* read(db, 'INFO FOR DB STRUCTURE;', database);
		if (
			info.functions.length !== doc.functions.length ||
			doc.functions.some(
				(fn) =>
					!info.functions.some(
						(other) =>
							`fn::${other.name}` === fn.name &&
							matchesFunction(fn, other),
					),
			)
		)
			return yield* Effect.fail(changed('catalog'));
		const listed = yield* read(db, 'INFO FOR DB;', dbText);
		// Mirror is_surrealkit_metadata in the v2 compiler. A sync adds its
		// own bookkeeping to the live database outside the application schema.
		const tables = Object.keys(listed.tables).filter(
			(name) => !name.startsWith('__'),
		);
		if (tables.length !== doc.tables.length)
			return yield* Effect.fail(changed('catalog'));
		const structures = new Map<string, typeof tableStructure.Type>();
		for (const table of doc.tables) {
			if (!table.define) return yield* Effect.fail(missing('catalog'));
			if (listed.tables[table.name] !== table.define)
				return yield* Effect.fail(changed('catalog'));
			structures.set(tableName(table), yield* checkFields(db, table));
		}
		const differences = yield* compareStore(store, info.tables, (name) => {
			const value = structures.get(name);
			return value === undefined
				? Effect.fail(changed('catalog'))
				: Effect.succeed(value);
		});
		if (differences.length) return yield* Effect.fail(changed('catalog'));
	});

function verifyProfile(
	manifest: StoreManifest,
	doc: SchemaDocument,
	live: string,
) {
	if (
		manifest.emitter.version !== EMITTER_VERSION ||
		manifest.peers.surrealdb !== PEER_VERSIONS.surrealdb ||
		manifest.peers.effect !== PEER_VERSIONS.effect
	)
		return changed('pin');
	const version = /^(?:surrealdb-)?((\d+\.\d+)\.\d+)(?:\+[^ ]+)?$/u.exec(
		live,
	);
	if (!version) return missing('engine');
	const { engine, adapter } = doc.provenance;
	if (
		engine.version !== version[1] ||
		engine.version !== manifest.source.engine ||
		adapter !== `structure-${version[2]}` ||
		adapter !== manifest.source.adapter
	)
		return changed('engine');
	return undefined;
}

/** The observation must come from a trusted independent reader of the selected
 * database. A generated manifest, a compile document or a bare digest does not
 * establish what is deployed. A failed reader exposes no SQL or credentials. */
export const checkStore = <S extends StoreDescriptor, E, R>(
	store: S,
	manifest: StoreManifest,
	pin: string,
	observation: Effect.Effect<unknown, E, R>,
): Effect.Effect<
	S,
	StoreSchemaChanged | StoreMetadataUnavailable,
	R | Surreal
> =>
	Effect.gen(function* () {
		const db = yield* Surreal;
		const doc = yield* observation.pipe(
			Effect.flatMap(decodeDocument),
			Effect.mapError(() => missing('snapshot')),
		);
		const { source } = doc.provenance;
		if (source.kind !== 'introspect')
			return yield* Effect.fail(missing('snapshot'));
		const namespace = yield* db.namespace;
		const database = yield* db.database;
		if (!namespace || !database)
			return yield* Effect.fail(missing('scope'));
		if (namespace !== source.namespace || database !== source.database)
			return yield* Effect.fail(changed('scope'));
		const live = yield* db.version.pipe(
			Effect.mapError(() => missing('engine')),
		);
		const problem = verifyProfile(manifest, doc, live);
		if (problem) return yield* Effect.fail(problem);
		const digest = yield* hash(() =>
			canonicalJson(semanticProjection({ ...doc })),
		);
		if (digest !== doc.semanticDigest || digest !== manifest.semanticDigest)
			return yield* Effect.fail(changed('digest'));
		if (
			store.name !== manifest.store ||
			(yield* hash(() => storePin(manifest, doc))) !== pin
		)
			return yield* Effect.fail(changed('pin'));
		yield* checkCatalog(db, store, doc);
		if (
			(yield* db.namespace) !== namespace ||
			(yield* db.database) !== database
		)
			return yield* Effect.fail(changed('scope'));
		return store;
	});
