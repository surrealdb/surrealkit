/**
 * Schema document v2 (docs/typegen/schema-document-v2.md), decoded strictly:
 * every property the contract requires must be present, nothing else may be,
 * and every closed vocabulary is checked. A document that does not decode is
 * rejected before anything is generated.
 */
import { Data, Effect, Schema, SchemaIssue } from 'effect';
import type { DeclaredNames } from '../analyze/render.js';
import type { IdAlias } from '../table.js';
import { canonicalJson } from './canonical.js';

const Name = Schema.String.check(Schema.isMinLength(1));
const Expr = Schema.String;
const Path = Schema.Array(Name).check(Schema.isMinLength(1));
const Names = Schema.Array(Name);
const NonNegativeInt = Schema.Number.check(
	Schema.isInt(),
	Schema.isGreaterThanOrEqualTo(0),
);

export const Permission = Schema.Union([Schema.Boolean, Expr]);
export type Permission = typeof Permission.Type;

export const TablePermissions = Schema.Struct({
	select: Permission,
	create: Permission,
	update: Permission,
	delete: Permission,
});
export type TablePermissions = typeof TablePermissions.Type;

export const FieldPermissions = Schema.Struct({
	select: Permission,
	create: Permission,
	update: Permission,
});
export type FieldPermissions = typeof FieldPermissions.Type;

const PrimitiveKindName = Schema.Literals([
	'any',
	'none',
	'null',
	'bool',
	'int',
	'float',
	'decimal',
	'number',
	'string',
	'datetime',
	'duration',
	'uuid',
	'bytes',
	'regex',
	'range',
	'function',
	'object',
]);
export type PrimitiveKindName = typeof PrimitiveKindName.Type;

export const GeometryType = Schema.Literals([
	'collection',
	'line',
	'multiline',
	'multipoint',
	'multipolygon',
	'point',
	'polygon',
]);

export const LiteralType = Schema.Literals([
	'string',
	'int',
	'float',
	'decimal',
	'bool',
	'duration',
]);

export interface LiteralKind {
	readonly kind: 'literal';
	readonly type: typeof LiteralType.Type;
	readonly value: string | boolean;
}

export type Kind =
	| { readonly kind: PrimitiveKindName }
	| { readonly kind: 'record'; readonly tables: ReadonlyArray<string> }
	| { readonly kind: 'table'; readonly tables: ReadonlyArray<string> }
	| { readonly kind: 'file'; readonly buckets: ReadonlyArray<string> }
	| {
			readonly kind: 'geometry';
			readonly types: ReadonlyArray<typeof GeometryType.Type>;
	  }
	| { readonly kind: 'array'; readonly item: Kind; readonly length?: number }
	| { readonly kind: 'set'; readonly item: Kind; readonly length?: number }
	| { readonly kind: 'tuple'; readonly items: ReadonlyArray<Kind> }
	| {
			readonly kind: 'objectLiteral';
			readonly fields: ReadonlyArray<{
				readonly name: string;
				readonly kind: Kind;
				readonly optional: boolean;
			}>;
	  }
	| LiteralKind
	| { readonly kind: 'option'; readonly item: Kind }
	| { readonly kind: 'union'; readonly variants: ReadonlyArray<Kind> }
	| { readonly kind: 'unknown'; readonly source: string };

const KindRef = Schema.suspend((): Schema.Codec<Kind> => KindSchema);

const LiteralKindSchema = Schema.Struct({
	kind: Schema.Literal('literal'),
	type: LiteralType,
	value: Schema.Union([Schema.String, Schema.Boolean]),
}).check(
	Schema.makeFilter(
		(literal) =>
			(literal.type === 'bool') ===
				(typeof literal.value === 'boolean') ||
			'a bool literal has a boolean value; every other literal a string',
	),
);

export const KindSchema: Schema.Codec<Kind> = Schema.Union([
	Schema.Struct({ kind: PrimitiveKindName }),
	Schema.Struct({ kind: Schema.Literal('record'), tables: Names }),
	Schema.Struct({ kind: Schema.Literal('table'), tables: Names }),
	Schema.Struct({ kind: Schema.Literal('file'), buckets: Names }),
	Schema.Struct({
		kind: Schema.Literal('geometry'),
		types: Schema.Array(GeometryType),
	}),
	Schema.Struct({
		kind: Schema.Literal('array'),
		item: KindRef,
		length: Schema.optionalKey(NonNegativeInt),
	}),
	Schema.Struct({
		kind: Schema.Literal('set'),
		item: KindRef,
		length: Schema.optionalKey(NonNegativeInt),
	}),
	Schema.Struct({
		kind: Schema.Literal('tuple'),
		items: Schema.Array(KindRef),
	}),
	Schema.Struct({
		kind: Schema.Literal('objectLiteral'),
		fields: Schema.Array(
			Schema.Struct({
				name: Name,
				kind: KindRef,
				optional: Schema.Boolean,
			}),
		),
	}),
	LiteralKindSchema,
	Schema.Struct({ kind: Schema.Literal('option'), item: KindRef }),
	Schema.Struct({
		kind: Schema.Literal('union'),
		variants: Schema.Array(KindRef).check(Schema.isMinLength(2)),
	}),
	Schema.Struct({ kind: Schema.Literal('unknown'), source: Schema.String }),
]);

const Bound = Schema.Struct({
	value: Schema.String.check(Schema.isMinLength(1)),
	inclusive: Schema.Boolean,
});

export const Refinement = Schema.Union([
	Schema.Struct({
		type: Schema.Literal('literals'),
		values: Schema.Array(LiteralKindSchema).check(Schema.isMinLength(1)),
	}),
	Schema.Struct({
		type: Schema.Literal('range'),
		valueKind: Schema.Literals(['int', 'float', 'decimal', 'duration']),
		min: Schema.optionalKey(Bound),
		max: Schema.optionalKey(Bound),
	}),
	Schema.Struct({
		type: Schema.Literal('length'),
		target: Schema.Literals(['string', 'array']),
		min: Schema.optionalKey(NonNegativeInt),
		max: Schema.optionalKey(NonNegativeInt),
	}),
	Schema.Struct({ type: Schema.Literal('email') }),
]);
export type Refinement = typeof Refinement.Type;

export const Field = Schema.Struct({
	path: Path,
	kind: Schema.optionalKey(KindSchema),
	optional: Schema.Boolean,
	flexible: Schema.Boolean,
	readonly: Schema.Boolean,
	inline: Schema.Boolean,
	default: Schema.optionalKey(
		Schema.Struct({
			mode: Schema.Literals(['create', 'always']),
			expr: Expr,
		}),
	),
	value: Schema.optionalKey(
		Schema.Struct({ expr: Expr, readsInput: Schema.Boolean }),
	),
	computed: Schema.optionalKey(Schema.Struct({ expr: Expr })),
	assert: Schema.optionalKey(
		Schema.Struct({
			expr: Expr,
			recognized: Schema.optionalKey(
				Schema.Array(Refinement).check(Schema.isMinLength(1)),
			),
		}),
	),
	reference: Schema.optionalKey(
		Schema.Union([
			Schema.Struct({
				onDelete: Schema.Literals([
					'reject',
					'ignore',
					'cascade',
					'unset',
				]),
			}),
			Schema.Struct({ onDelete: Schema.Literal('then'), expr: Expr }),
		]),
	),
	permissions: FieldPermissions,
	comment: Schema.optionalKey(Schema.String),
	define: Schema.optionalKey(Schema.String),
});
export type Field = typeof Field.Type;

const Index = Schema.Struct({
	name: Name,
	columns: Schema.Array(Path),
	type: Schema.Literals([
		'standard',
		'unique',
		'fulltext',
		'hnsw',
		'diskann',
		'count',
	]),
	clause: Schema.String,
	fulltext: Schema.optionalKey(
		Schema.Struct({ analyzer: Name, highlights: Schema.Boolean }),
	),
	vector: Schema.optionalKey(
		Schema.Struct({
			dimension: Schema.Number.check(
				Schema.isInt(),
				Schema.isGreaterThanOrEqualTo(1),
			),
			distance: Name,
			elementType: Name,
		}),
	),
	where: Schema.optionalKey(Expr),
	comment: Schema.optionalKey(Schema.String),
});

const Event = Schema.Struct({
	name: Name,
	when: Expr,
	// biome-ignore lint/suspicious/noThenProperty: the contract names the event body `then`
	then: Schema.Array(Expr).check(Schema.isMinLength(1)),
	async: Schema.Boolean,
	retry: Schema.optionalKey(NonNegativeInt),
	maxDepth: Schema.optionalKey(NonNegativeInt),
	comment: Schema.optionalKey(Schema.String),
});

export const TableType = Schema.Union([
	Schema.Struct({ kind: Schema.Literals(['normal', 'any']) }),
	Schema.Struct({
		kind: Schema.Literal('relation'),
		in: Names,
		out: Names,
		enforced: Schema.Boolean,
		lightweight: Schema.Boolean,
	}),
]);
export type TableType = typeof TableType.Type;

export const Table = Schema.Struct({
	name: Name,
	type: TableType,
	schemafull: Schema.Boolean,
	drop: Schema.Boolean,
	view: Schema.optionalKey(Schema.Struct({ select: Expr })),
	changefeed: Schema.optionalKey(
		Schema.Struct({
			expiry: Schema.String.check(Schema.isMinLength(1)),
			includeOriginal: Schema.Boolean,
		}),
	),
	permissions: TablePermissions,
	idKey: Schema.optionalKey(KindSchema),
	/**
	 * The names of the parts of the record id, in position order, when
	 * `DEFINE FIELD id` names them (`TYPE [city: string, at: datetime]`,
	 * SurrealDB 4.0): `idKey` is then a tuple with one item for each name.
	 */
	idKeyNames: Schema.optionalKey(
		Schema.Array(
			Schema.String.check(Schema.isPattern(/^[A-Za-z_][A-Za-z0-9_]*$/)),
		).check(Schema.isMinLength(1)),
	),
	comment: Schema.optionalKey(Schema.String),
	fields: Schema.Array(Field),
	indexes: Schema.Array(Index),
	events: Schema.Array(Event),
	define: Schema.optionalKey(Schema.String),
});
export type Table = typeof Table.Type;

export const FunctionArg = Schema.Struct({
	name: Name,
	kind: KindSchema,
	optional: Schema.Boolean,
	omittable: Schema.Boolean,
});

export const SurrealFunction = Schema.Struct({
	name: Schema.String.check(Schema.isPattern(/^fn::/)),
	args: Schema.Array(FunctionArg),
	returns: Schema.optionalKey(KindSchema),
	block: Expr,
	permissions: Permission,
	comment: Schema.optionalKey(Schema.String),
});
export type SurrealFunction = typeof SurrealFunction.Type;

const Durations = Schema.Struct({
	grant: Schema.optionalKey(Schema.String),
	token: Schema.optionalKey(Schema.String),
	session: Schema.optionalKey(Schema.String),
});

const Middleware = Schema.Array(
	Schema.Struct({ name: Name, args: Schema.Array(Schema.String) }),
);

const Sha256Hex = Schema.String.check(Schema.isPattern(/^[0-9a-f]{64}$/));

export const Provenance = Schema.Struct({
	generator: Schema.Struct({
		name: Schema.Literal('surrealkit'),
		version: Schema.String.check(Schema.isMinLength(1)),
		commit: Schema.optionalKey(
			Schema.String.check(Schema.isPattern(/^[0-9a-f]{7,40}$/)),
		),
	}),
	engine: Schema.Struct({
		version: Schema.String.check(
			Schema.isPattern(/^[0-9]+\.[0-9]+\.[0-9]+$/),
		),
		build: Schema.optionalKey(Schema.String.check(Schema.isMinLength(1))),
		mode: Schema.Literals(['embedded', 'remote']),
	}),
	adapter: Schema.Literals([
		'structure-3.2',
		'structure-3.3',
		'structure-4.0',
	]),
	source: Schema.Union([
		Schema.Struct({
			kind: Schema.Literal('compile'),
			modules: Names,
			files: Schema.Array(
				Schema.Struct({
					path: Schema.String.check(Schema.isPattern(/^[^\\]+$/)),
					sha256: Sha256Hex,
				}),
			),
		}),
		Schema.Struct({
			kind: Schema.Literal('introspect'),
			namespace: Schema.String,
			database: Schema.String,
		}),
	]),
	capabilities: Schema.optionalKey(
		Schema.Struct({
			experimental: Names,
			network: Schema.Boolean,
		}),
	),
});
export type Provenance = typeof Provenance.Type;

export const Diagnostic = Schema.Struct({
	severity: Schema.Literals(['error', 'warning', 'info']),
	code: Schema.String.check(
		Schema.isPattern(/^[a-z][a-z0-9]*(-[a-z0-9]+)*$/),
	),
	table: Schema.optionalKey(Name),
	field: Schema.optionalKey(Path),
	function: Schema.optionalKey(
		Schema.String.check(Schema.isPattern(/^fn::/)),
	),
	source: Schema.String,
	span: Schema.optionalKey(
		Schema.Struct({ start: NonNegativeInt, end: NonNegativeInt }),
	),
	reason: Schema.String.check(Schema.isMinLength(1)),
});
export type Diagnostic = typeof Diagnostic.Type;

const verify = Schema.Struct({ alg: Schema.String });
const verifyUrl = Schema.Struct({ url: Schema.String });

export const SchemaDocument = Schema.Struct({
	version: Schema.Literal(2),
	semanticDigest: Schema.String.check(
		Schema.isPattern(/^sha256:[0-9a-f]{64}$/),
	),
	provenance: Provenance,
	tables: Schema.Array(Table),
	functions: Schema.Array(SurrealFunction),
	params: Schema.Array(
		Schema.Struct({
			name: Schema.String.check(Schema.isPattern(/^[^$]/)),
			value: Schema.String,
			permissions: Permission,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	accesses: Schema.Array(
		Schema.Struct({
			name: Name,
			method: Schema.Literals(['record', 'jwt', 'bearer']),
			signup: Schema.optionalKey(Expr),
			signin: Schema.optionalKey(Expr),
			authenticate: Schema.optionalKey(Expr),
			refresh: Schema.optionalKey(Schema.Boolean),
			verify: Schema.optionalKey(Schema.Union([verify, verifyUrl])),
			subject: Schema.optionalKey(Schema.Literals(['record', 'user'])),
			durations: Durations,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	analyzers: Schema.Array(
		Schema.Struct({
			name: Name,
			function: Schema.optionalKey(
				Schema.String.check(Schema.isPattern(/^fn::/)),
			),
			tokenizers: Schema.Array(Schema.String),
			filters: Schema.Array(Schema.String),
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	sequences: Schema.Array(
		Schema.Struct({
			name: Name,
			batch: Schema.String.check(Schema.isPattern(/^[0-9]+$/)),
			start: Schema.String.check(Schema.isPattern(/^-?[0-9]+$/)),
			timeout: Schema.optionalKey(Schema.String),
		}),
	),
	buckets: Schema.Array(
		Schema.Struct({
			name: Name,
			backend: Schema.String,
			readonly: Schema.Boolean,
			permissions: Permission,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	apis: Schema.Array(
		Schema.Struct({
			path: Schema.String.check(Schema.isPattern(/^\//)),
			actions: Schema.Array(
				Schema.Struct({
					methods: Schema.Array(
						Schema.Literals([
							'delete',
							'get',
							'patch',
							'post',
							'put',
							'trace',
						]),
					).check(Schema.isMinLength(1)),
					middleware: Middleware,
					permissions: Permission,
					action: Expr,
				}),
			),
			middleware: Middleware,
			permissions: Permission,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	modules: Schema.Array(
		Schema.Struct({
			name: Schema.String.check(Schema.isPattern(/^mod::/)),
			executable: Schema.Struct({
				type: Schema.String,
				bucket: Schema.optionalKey(Schema.String),
				key: Schema.optionalKey(Schema.String),
			}),
			permissions: Permission,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	configs: Schema.Array(
		Schema.Union([
			Schema.Struct({
				type: Schema.Literal('graphql'),
				tables: Schema.String,
				functions: Schema.String,
			}),
			Schema.Struct({
				type: Schema.Literal('api'),
				middleware: Middleware,
				permissions: Permission,
			}),
		]),
	),
	users: Schema.Array(
		Schema.Struct({
			name: Name,
			roles: Schema.Array(Schema.String),
			durations: Durations,
			comment: Schema.optionalKey(Schema.String),
		}),
	),
	diagnostics: Schema.Array(Diagnostic),
});
export type SchemaDocument = typeof SchemaDocument.Type;

/** One named part of a record id: its name, its position and its kind. */
export interface KeyPart {
	readonly name: string;
	readonly position: number;
	readonly kind: Kind;
}

/** The field names every record has, which no part of a record id may take. */
const RESERVED_PART_NAMES: ReadonlyArray<string> = ['id', 'in', 'out'];

/**
 * Why the named parts of a table's record id (`idKeyNames`) do not fit the
 * rest of the table, or `undefined`. SurrealDB 4.0 names the parts of a
 * tuple key only: each name once, none of them `id`, `in` or `out`, none a
 * stored field's, and never on a relation table or a view.
 */
export const keyPartsProblem = (table: Table): string | undefined => {
	const names = table.idKeyNames;
	if (names === undefined) return undefined;
	const key = table.idKey;
	if (key === undefined || key.kind !== 'tuple')
		return 'names the parts of a record id whose kind (idKey) is not a tuple';
	if (key.items.length !== names.length)
		return `names ${names.length} part(s) of a record id that has ${key.items.length}`;
	const repeated = names.find((name, index) => names.indexOf(name) < index);
	if (repeated !== undefined) return `names the part \`${repeated}\` twice`;
	const reserved = names.find((name) => RESERVED_PART_NAMES.includes(name));
	if (reserved !== undefined)
		return `names a part \`${reserved}\`, which every record already has`;
	const stored = names.find((name) =>
		table.fields.some((field) => field.path[0] === name),
	);
	if (stored !== undefined)
		return `names the part \`${stored}\`, which is also a stored field`;
	if (table.type.kind === 'relation')
		return 'names the parts of the record id of a relation table';
	if (table.view !== undefined)
		return 'names the parts of the record id of a view';
	return undefined;
};

/**
 * The named parts of a table's record id, in position order: each is a
 * derived, read-only field of the table's rows whose kind is the key's item
 * at that position. `undefined` when the id names no part.
 */
export const keyParts = (table: Table): ReadonlyArray<KeyPart> | undefined => {
	const names = table.idKeyNames;
	const key = table.idKey;
	if (names === undefined || key === undefined || key.kind !== 'tuple')
		return undefined;
	return names.map((name, position) => ({
		name,
		position,
		kind: key.items[position] as Kind,
	}));
};

/** Recognize only the complete, canonical expressions emitted by the v2
 * compiler. A field's spelling, a cast or a dynamic subscript proves nothing. */
export function keyAlias(table: Table, field: Field): IdAlias | undefined {
	if (
		field.path.length !== 1 ||
		!table.idKey ||
		table.view ||
		field.optional ||
		field.inline ||
		field.flexible ||
		(field.computed && field.value)
	)
		return;
	const expr =
		field.computed?.expr ??
		(field.readonly && field.value?.readsInput === false
			? field.value.expr
			: undefined);
	if (!expr) return;
	const matches = (kind: Kind) =>
		!field.kind || canonicalJson(field.kind) === canonicalJson(kind);
	if (expr === 'record::id(id)' && matches(table.idKey))
		return { kind: 'key' };
	const match = /^record::id\(id\)\[(0|[1-9][0-9]*)\]$/u.exec(expr);
	if (!match || table.idKey.kind !== 'tuple') return;
	const position = Number(match[1]);
	const item = table.idKey.items[position];
	if (!item || !matches(item)) return;
	const name = table.idKeyNames?.[position];
	return { kind: 'component', position, ...(name !== undefined && { name }) };
}

/**
 * The SurrealQL text of a kind, printed from the document's structure:
 * `string`, `record<person | team>`, `option<int>`, `array<string, 3>`, …
 */
export const kindText = (kind: Kind): string => {
	const params = (names: ReadonlyArray<string>, word: string) =>
		names.length === 0 ? word : `${word}<${names.join(' | ')}>`;
	switch (kind.kind) {
		case 'record':
		case 'table':
			return params(kind.tables, kind.kind);
		case 'file':
			return params(kind.buckets, 'file');
		case 'geometry':
			return params(kind.types, 'geometry');
		case 'array':
		case 'set':
			return kind.length === undefined
				? `${kind.kind}<${kindText(kind.item)}>`
				: `${kind.kind}<${kindText(kind.item)}, ${kind.length}>`;
		case 'tuple':
			return `[${kind.items.map(kindText).join(', ')}]`;
		case 'objectLiteral':
			return `{ ${kind.fields
				.map(
					(field) =>
						`${field.name}${field.optional ? '?' : ''}: ${kindText(field.kind)}`,
				)
				.join(', ')} }`;
		case 'literal':
			return kind.type === 'string'
				? JSON.stringify(kind.value)
				: String(kind.value);
		case 'option':
			return `option<${kindText(kind.item)}>`;
		case 'union':
			return kind.variants.map(kindText).join(' | ');
		case 'unknown':
			return kind.source;
		default:
			return kind.kind;
	}
};

/**
 * The kind text of a value whose kind is `kind` and that the document
 * records as `optional` (the engine's `option<K>`, its `none` variant
 * removed): `option<K>`. A kind that already is `option<…>`, or `none`
 * itself, is printed as it is, and so is any kind that is not optional.
 */
const optionalKindText = (kind: Kind, optional: boolean): string =>
	optional && kind.kind !== 'option' && kind.kind !== 'none'
		? `option<${kindText(kind)}>`
		: kindText(kind);

/**
 * Whether a value of `kind` can never be NONE: every kind but `any`,
 * `none`, `option<…>` and those whose NONE handling is not established
 * (`regex`, `function`, `file`, `table` and kinds the document does not
 * recognise). A union qualifies when each variant does.
 */
const excludesNone = (kind: Kind): boolean => {
	switch (kind.kind) {
		case 'any':
		case 'none':
		case 'option':
		case 'unknown':
		case 'regex':
		case 'function':
		case 'file':
		case 'table':
			return false;
		case 'union':
			return kind.variants.every(excludesNone);
		default:
			return true;
	}
};

/**
 * Whether the engine rejects NONE assigned to `field` (`SET field = NONE`)
 * in every statement that can assign it: `CREATE`, `UPDATE` and `UPSERT`,
 * creating or updating. That holds for a top-level field that declares a
 * kind without NONE and no clause that supplies a value: no `DEFAULT`
 * (applied when a record is created), no `VALUE` (its expression may
 * accept NONE) and not `COMPUTED`. `READONLY`, `ASSERT` and a schemaless
 * table do not change it. The `id`, a relation's `in` and `out`, and the
 * fields of a view, a `DROP` table or a lightweight relation are never
 * stored as written, so they do not qualify.
 */
const rejectsNone = (table: Table, field: Field): boolean => {
	const [name, ...rest] = field.path;
	return (
		rest.length === 0 &&
		name !== 'id' &&
		!(
			table.type.kind === 'relation' &&
			(name === 'in' || name === 'out')
		) &&
		!(table.type.kind === 'relation' && table.type.lightweight) &&
		table.view === undefined &&
		!table.drop &&
		field.kind !== undefined &&
		!field.optional &&
		excludesNone(field.kind) &&
		field.default === undefined &&
		field.value === undefined &&
		field.computed === undefined
	);
};

/**
 * The tables (edge tables included) and custom functions a schema document
 * declares, each sorted: the `declared` names of a statement scope. Its
 * `detail` holds, for each table, its declared fields (each path joined
 * with `.`) with each field's kind text (`option<K>` for a field the
 * document records as optional) and whether the engine rejects
 * NONE assigned to it (see `DeclaredTable`), whether it accepts undeclared
 * fields (it is not schemafull, or it is a view) and the kind text of its
 * id key; and for
 * each function the kind texts of its arguments, in order (`option<K>`
 * for an optional one). An id key has no optional flag. A field or key
 * the document gives no kind has none.
 *
 * The named parts of a record id (`idKeyNames`) are fields too: each has
 * the kind of its position in the key, and the engine refuses NONE
 * assigned to it, as it refuses any value that is not the id's.
 */
export const declaredNames = (document: SchemaDocument): DeclaredNames => ({
	tables: [...new Set(document.tables.map((table) => table.name))].sort(),
	functions: [...new Set(document.functions.map((fn) => fn.name))].sort(),
	detail: {
		tables: Object.fromEntries(
			[...document.tables]
				.sort((a, b) =>
					a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
				)
				.map((table) => [
					table.name,
					{
						fields: Object.fromEntries([
							...(keyParts(table) ?? []).map(
								(part) =>
									[
										part.name,
										{
											kind: kindText(part.kind),
											write: 'derived' as const,
											rejectsNone: true as const,
										},
									] as const,
							),
							...table.fields.map(
								(field) =>
									[
										field.path.join('.'),
										{
											...(field.kind !== undefined && {
												kind: optionalKindText(
													field.kind,
													field.optional,
												),
											}),
											...(field.computed ||
											(field.value &&
												!field.value.readsInput)
												? { write: 'derived' as const }
												: field.readonly
													? {
															write: 'create' as const,
														}
													: {}),
											...(rejectsNone(table, field) && {
												rejectsNone: true as const,
											}),
										},
									] as const,
							),
						]),
						// A view's fields come from its SELECT, not from
						// declarations, so it accepts any name, SCHEMAFULL or not.
						acceptsUndeclared:
							!table.schemafull || table.view !== undefined,
						...(table.idKey !== undefined && {
							idKey: kindText(table.idKey),
						}),
					},
				]),
		),
		functions: Object.fromEntries(
			[...document.functions]
				.sort((a, b) =>
					a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
				)
				.map((fn) => [
					fn.name,
					fn.args.map((arg) =>
						optionalKindText(arg.kind, arg.optional),
					),
				]),
		),
	},
});

/** A document that failed strict decoding. */
export class DocumentError extends Data.TaggedError('DocumentError')<{
	readonly message: string;
}> {}

const formatter = SchemaIssue.makeFormatterDefault();

/**
 * Decodes an unknown value (parsed JSON) as a schema document v2, rejecting
 * unknown properties anywhere in the tree, and a table whose named id parts
 * (`idKeyNames`) do not fit its id kind or its fields.
 */
export const decodeDocument = (
	input: unknown,
): Effect.Effect<SchemaDocument, DocumentError> =>
	Schema.decodeUnknownEffect(SchemaDocument)(input, {
		onExcessProperty: 'error',
		errors: 'all',
	}).pipe(
		Effect.mapError(
			(error) =>
				new DocumentError({
					message: `not a valid schema document v2:\n${formatter(error.issue)}`,
				}),
		),
		Effect.flatMap((document) => {
			const problems = document.tables.flatMap((table) => {
				const problem = keyPartsProblem(table);
				return problem === undefined
					? []
					: [`table \`${table.name}\` ${problem}`];
			});
			return problems.length === 0
				? Effect.succeed(document)
				: Effect.fail(
						new DocumentError({
							message: `not a valid schema document v2:\n${problems.join('\n')}`,
						}),
					);
		}),
	);
