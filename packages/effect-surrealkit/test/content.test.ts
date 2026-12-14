import { join } from 'node:path';
import { Effect, Schema } from 'effect';
import { describe, expect, it } from 'vitest';
import {
	analyzeSync,
	renderStatementModulesSync,
	schemaProblems,
} from '../src/analyze/index.js';
import { declaredNames, decodeDocument } from '../src/emitter/index.js';
import * as S from '../src/index.js';
import { readJson } from './documents.js';

const declared = declaredNames(
	await Effect.runPromise(
		decodeDocument(
			readJson(join(import.meta.dirname, 'fixtures', 'binds.v2.json')),
		),
	),
);
const check = (sql: string, params?: Readonly<Record<string, Schema.Top>>) =>
	schemaProblems(
		[{ name: 'write', sql, ...(params && { params }) }],
		declared,
		{ requireVerifiedContent: true },
	);
const codes = (sql: string, params?: Readonly<Record<string, Schema.Top>>) =>
	check(sql, params).map((p) => p.code);

describe('offline CONTENT checks', () => {
	it('checks a closed object, including the source line of the field, without reflecting its value', () => {
		expect(
			check("CREATE ONLY site CONTENT {label:'ok'} RETURN AFTER;"),
		).toEqual([]);
		const mismatched = check('CREATE site CONTENT {\n label:12345 };');
		expect(mismatched).toMatchObject([{ line: 2, code: 'contentKind' }]);
		expect(JSON.stringify(mismatched)).not.toContain('12345');
		expect(codes('UPDATE site:x CONTENT {label:false};')).toEqual([
			'contentKind',
		]);
		expect(codes('UPSERT site:x CONTENT {label:NONE};')).toEqual([
			'contentKind',
		]);
		expect(codes('CREATE site CONTENT {label:NULL};')).toEqual([
			'contentKind',
		]);
		expect(codes("CREATE site CONTENT {lable:'x'};").sort()).toEqual([
			'missingContentField',
			'undeclaredField',
		]);
		expect(codes("CREATE site CONTENT {label:'one',label:'two'};")).toEqual(
			['duplicateContentKey'],
		);
	});
	it('checks the encoded side of parameter codecs, including a whole object', () => {
		const sql = 'CREATE site CONTENT {label:$name};';
		expect(check(sql, { name: Schema.NumberFromString })).toEqual([]);
		expect(codes(sql, { name: Schema.Number })).toEqual(['contentKind']);
		expect(
			codes('CREATE site CONTENT $payload;', {
				payload: Schema.Struct({ label: S.String }),
			}),
		).toEqual([]);
		expect(
			codes('CREATE site CONTENT $payload;', {
				payload: Schema.Struct({ label: Schema.Boolean }),
			}),
		).toEqual(['contentKind']);
		expect(
			codes('CREATE site CONTENT $payload;', {
				payload: Schema.Struct({
					label: Schema.optionalKey(Schema.String),
				}),
			}),
		).toContain('missingContentField');
		expect(
			codes('CREATE site CONTENT $payload;', {
				payload: Schema.Struct({ label: S.String, extra: S.Int }),
			}),
		).toEqual(['undeclaredField']);
	});
	it('keeps opaque obligations visible and records free assignments for the generated contract', () => {
		const sql = 'CREATE site CONTENT {label:$name};';
		expect(analyzeSync(sql).uses.name).toEqual([
			{
				kind: 'field',
				role: 'assign',
				table: 'site',
				field: 'label',
				line: 1,
			},
		]);
		const generated = renderStatementModulesSync({
			scopes: [{ name: 'app', declared, files: [{ name: 'save', sql }] }],
		});
		expect(generated.warnings.map((w) => w.code)).toContain(
			'unverifiedContent',
		);
		expect(JSON.stringify(generated.files)).toContain('rejectsNone');
		expect(
			codes('CREATE site CONTENT {label:string::concat($a, $b)};'),
		).toEqual(['unverifiedContent']);
		expect(codes('UPDATE $row CONTENT $data;')).toEqual([
			'unverifiedContent',
		]);
		expect(
			codes("RETURN 'CREATE site CONTENT { bad: false }'; -- CONTENT\n"),
		).toEqual([]);
	});
	it('reports a nested write without treating guarded variables as unconditional assignments', () => {
		const sql = 'IF $allowed { CREATE site CONTENT {label:$x}; };';
		expect(analyzeSync(sql).uses.x).toBeUndefined();
		expect(codes(sql)).toContain('unverifiedContent');
		expect(codes('RETURN (CREATE site CONTENT { label:1 });')).toEqual([
			'contentKind',
		]);
	});
});
