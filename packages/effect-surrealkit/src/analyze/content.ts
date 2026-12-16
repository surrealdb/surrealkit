import { Schema, SchemaAST } from 'effect';

import type { Diagnostic } from './analyze.js';
import type { DeclaredDetail, DeclaredTable } from './check.js';
import type { Token } from './lexer.js';
import { closingOf } from './statements.js';

type At = Pick<Token, 'line' | 'column' | 'start'>;
interface ContentField {
	readonly name: string;
	readonly optional?: boolean;
	readonly at: At;
	readonly kind?: string;
	readonly parameter?: string;
	readonly nested?: readonly ContentField[];
}
export interface ContentWrite {
	readonly at: At;
	readonly operation: string;
	readonly table?: string;
	readonly fields?: readonly ContentField[];
	readonly parameter?: string;
}

const location = ({ line, column, start }: Token): At => ({
	line,
	column,
	start,
});

const punctuation = (token: Token | undefined, symbol: string) =>
	token?.kind === 'punct' && token.value === symbol;

const literal = (tokens: readonly Token[]): string | undefined => {
	const [first] = tokens;
	if (!first) return;
	if (tokens.length === 1 && first.kind === 'string') {
		switch (first.prefix) {
			case undefined:
			case 's':
				return 'string';
			case 'd':
				return 'datetime';
			case 'u':
				return 'uuid';
			case 'b':
				return 'bytes';
			default:
				return;
		}
	}
	if (tokens.length === 1 && first.kind === 'word') {
		switch (first.value.toUpperCase()) {
			case 'FALSE':
			case 'TRUE':
				return 'bool';
			case 'NONE':
				return 'none';
			case 'NULL':
				return 'null';
		}
	}
	if (
		tokens.length === 3 &&
		(first.kind === 'word' || first.kind === 'ident') &&
		punctuation(tokens[1], ':') &&
		tokens[2]?.kind === 'word'
	)
		return `record<${first.value}>`;
	if (
		tokens.length > 5 ||
		tokens.some((t, i) => i > 0 && tokens[i - 1]?.end !== t.start)
	)
		return;
	const number = tokens.map((t) => t.text).join('');
	if (/^-?\d+$/u.test(number)) return 'int';
	if (/^-?\d+(?:\.\d+)?dec$/u.test(number)) return 'decimal';
	if (/^-?\d+(?:\.\d+f?|f)$/u.test(number)) return 'float';
	return;
};

/** Split only at commas belonging to this object. Keep an expression as
 * one unknown value even when it contains a call, block or nested query. */
function entries(
	tokens: readonly Token[],
	start: number,
	end: number,
): readonly ContentField[] | undefined {
	const fields: ContentField[] = [];
	let i = start;
	while (i < end) {
		const key = tokens[i];
		if (
			!key ||
			!['word', 'ident', 'string'].includes(key.kind) ||
			!punctuation(tokens[i + 1], ':')
		)
			return;
		const from = i + 2;
		let stop = from;
		while (stop < end && !punctuation(tokens[stop], ',')) {
			const token = tokens[stop];
			if (
				token?.kind === 'punct' &&
				['(', '[', '{'].includes(token.value)
			)
				stop = closingOf(tokens, stop);
			stop++;
		}
		const value = tokens[from];
		if (!value || from >= stop || stop > end) return;
		const kind = literal(tokens.slice(from, stop));
		const nested =
			punctuation(value, '{') && closingOf(tokens, from) === stop - 1
				? entries(tokens, from + 1, stop - 1)
				: undefined;
		fields.push({
			name: key.value,
			at: location(key),
			...(kind && { kind }),
			...(nested && { kind: 'object', nested }),
			...(value.kind === 'param' &&
				from + 1 === stop && { parameter: value.value }),
		});
		i = stop + 1;
	}
	return fields;
}

export function readContent(
	keyword: Token,
	tokens: readonly Token[],
	at: number,
	end: number,
	operation: string,
	table: string | undefined,
): ContentWrite {
	const first = tokens[at + 1];
	const base = {
		at: location(keyword),
		operation,
		...(table !== undefined && { table }),
	};
	const endValue = punctuation(first, '{')
		? closingOf(tokens, at + 1) + 1
		: at + 2;
	const next = tokens[endValue];
	if (
		endValue > end ||
		(endValue !== end &&
			!(
				next?.kind === 'word' &&
				['WHERE', 'RETURN', 'TIMEOUT', 'PARALLEL', 'VERSION'].includes(
					next.value.toUpperCase(),
				)
			))
	)
		return base;
	if (first?.kind === 'param') return { ...base, parameter: first.value };
	if (!punctuation(first, '{')) return base;
	const fields = entries(tokens, at + 2, endValue - 1);
	return fields ? { ...base, fields } : base;
}

type Codecs = Readonly<Record<string, Schema.Top>>;
const declaredKinds: Readonly<Record<string, string>> = {
	String: 'string',
	Int: 'int',
	Int64: 'int',
	Float: 'float',
	Decimal: 'decimal',
	DateTime: 'datetime',
	Uuid: 'uuid',
	Duration: 'duration',
	SurrealNumber: 'number',
};

function kindOf(ast: SchemaAST.AST): string | undefined {
	if (SchemaAST.isUnion(ast)) {
		const kinds = new Set(ast.types.map(kindOf));
		if (kinds.size === 1) return [...kinds][0];
		return;
	}
	if (SchemaAST.isString(ast)) return 'string';
	if (SchemaAST.isBoolean(ast)) return 'bool';
	if (SchemaAST.isNumber(ast)) return 'number';
	if (SchemaAST.isBigInt(ast)) return 'int';
	if (SchemaAST.isNull(ast)) return 'null';
	if (SchemaAST.isUndefined(ast)) return 'none';
	if (SchemaAST.isObjects(ast)) return 'object';
	if (SchemaAST.isLiteral(ast)) {
		if (typeof ast.literal === 'string') return 'string';
		if (typeof ast.literal === 'boolean') return 'bool';
		if (typeof ast.literal === 'number')
			return Number.isInteger(ast.literal) ? 'int' : 'float';
	}
	if (SchemaAST.isDeclaration(ast)) {
		const repr = ast.annotations?.representation;
		const id =
			typeof repr === 'object' && repr !== null && 'id' in repr
				? repr.id
				: undefined;
		if (typeof id === 'string' && id.startsWith('effect-surrealkit/'))
			return declaredKinds[id.slice('effect-surrealkit/'.length)];
	}
	return;
}

const primitive =
	/^(?:string|bool|int|float|decimal|number|uuid|datetime|duration|bytes|object|null|record<[^<>|,\s]+>)$/u;

/** A mismatch is reported only for disjoint, known storage kinds. */
function compatible(expected: string, actual: string): boolean | undefined {
	const unwrapped = /^option<(.+)>$/u.exec(expected)?.[1];
	const variants = (unwrapped ?? expected).split(' | ');
	if (actual === 'none' && unwrapped) return true;
	if (variants.includes(actual)) return true;
	if (!variants.every((kind) => primitive.test(kind))) return;
	if (
		['number', 'int', 'float', 'decimal'].includes(actual) &&
		variants.some((v) => ['number', 'int', 'float', 'decimal'].includes(v))
	) {
		if (variants.includes('number')) return true;
		return;
	}
	return false;
}

const encoded = (params: Codecs | undefined, key: string) => {
	const codec =
		params && Object.hasOwn(params, key) ? params[key] : undefined;
	return codec === undefined ? undefined : Schema.toEncoded(codec).ast;
};

function properties(
	ast: SchemaAST.AST | undefined,
	at: At,
): readonly ContentField[] | undefined {
	if (!ast || !SchemaAST.isObjects(ast) || ast.indexSignatures.length) return;
	return ast.propertySignatures.map((p) => {
		const kind = kindOf(p.type);
		const nested = properties(p.type, at);
		return {
			name: String(p.name),
			optional: SchemaAST.isOptional(p.type),
			at,
			...(kind && { kind }),
			...(nested && { nested }),
		};
	});
}

export function checkContent(
	writes: readonly ContentWrite[],
	detail: DeclaredDetail | undefined,
	params?: Codecs,
) {
	const findings: Diagnostic[] = [];
	const report = (at: At, code: string, message: string) => {
		findings.push({
			severity: code === 'unverifiedContent' ? 'warning' : 'error',
			code,
			message,
			line: at.line,
			column: at.column,
			offset: at.start,
		});
	};
	const unknown = (at: At) =>
		report(
			at,
			'unverifiedContent',
			'CONTENT is not fully verified. Supply an explicit result codec and verify the statement on a disposable engine.',
		);
	function checkObject(
		write: ContentWrite,
		table: DeclaredTable,
		fields: readonly ContentField[],
		path: string,
	) {
		const seen = new Set<string>();
		for (const field of fields) {
			const key = path + field.name;
			if (seen.has(key))
				report(
					field.at,
					'duplicateContentKey',
					'CONTENT repeats a field',
				);
			seen.add(key);
			const target = Object.hasOwn(table.fields, key)
				? table.fields[key]
				: undefined;
			if (!target) {
				if (
					!table.acceptsUndeclared &&
					!path &&
					key !== 'id' &&
					!Object.keys(table.fields).some((name) =>
						name.startsWith(`${key}.`),
					)
				)
					report(
						field.at,
						'undeclaredField',
						`CONTENT assigns ${JSON.stringify(key)} of ${JSON.stringify(write.table)}, which declares no such field`,
					);
				else unknown(field.at);
				continue;
			}
			if (
				target.write === 'derived' ||
				(target.write === 'create' && write.operation !== 'CREATE')
			) {
				report(
					field.at,
					'excludedContentField',
					`CONTENT supplies a derived or read-only field ${JSON.stringify(key)}`,
				);
				continue;
			}
			if (field.optional && target.rejectsNone)
				report(
					field.at,
					'missingContentField',
					`CONTENT codec may omit required field ${JSON.stringify(key)}`,
				);
			if (field.nested)
				checkObject(write, table, field.nested, `${key}.`);
			const codec = field.parameter
				? encoded(params, field.parameter)
				: undefined;
			if (field.parameter && !params) {
				unknown(field.at);
				continue;
			}
			const actual = codec ? kindOf(codec) : field.kind;
			const fits =
				actual === 'none'
					? target.rejectsNone
						? false
						: target.kind?.startsWith('option<')
							? true
							: undefined
					: actual && target.kind
						? compatible(target.kind, actual)
						: undefined;
			if (fits === false)
				report(
					field.at,
					'contentKind',
					`CONTENT field ${JSON.stringify(key)} expects ${target.kind}, received ${actual}`,
				);
			if (fits === undefined) unknown(field.at);
		}
		if (!path)
			for (const [name, target] of Object.entries(table.fields)) {
				if (
					target.rejectsNone &&
					(target.write === undefined ||
						(target.write === 'create' &&
							write.operation === 'CREATE')) &&
					!seen.has(name)
				)
					report(
						write.at,
						'missingContentField',
						`CONTENT omits required field ${JSON.stringify(name)} of ${JSON.stringify(write.table)}`,
					);
			}
	}
	for (const write of writes) {
		const table =
			detail && write.table && Object.hasOwn(detail.tables, write.table)
				? detail.tables[write.table]
				: undefined;
		const fields = write.parameter
			? properties(encoded(params, write.parameter), write.at)
			: write.fields;
		if (!table || !fields) unknown(write.at);
		else checkObject(write, table, fields, '');
	}
	return findings;
}
