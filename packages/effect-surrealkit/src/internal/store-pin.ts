import { canonicalJson } from '../emitter/canonical.js';
import type { SchemaDocument } from '../emitter/document.js';

/** Only the runtime contract. Do not embed the database coordinates or schema text in a Layer. */
export interface StoreManifest {
	readonly store: string;
	readonly semanticDigest: string;
	readonly profile: {
		readonly int: string;
		readonly datetime: string;
		readonly fieldsDigest?: string;
	};
	readonly peers: { readonly effect: string; readonly surrealdb: string };
	readonly emitter: { readonly name: string; readonly version: string };
	readonly source: { readonly engine: string; readonly adapter: string };
}

/** The v2 semantic projection intentionally excludes DEFINE text. Pin that
 * separate evidence too, so a modified snapshot cannot substitute new DDL. */
export function storePin(
	manifest: StoreManifest,
	document: SchemaDocument,
): string {
	const {
		store,
		semanticDigest,
		profile,
		peers,
		emitter,
		source: { adapter, engine },
	} = manifest;
	return canonicalJson({
		store,
		semanticDigest,
		profile,
		peers,
		emitter,
		adapter,
		engine,
		declarations: document.tables.map((table) => ({
			table: table.define,
			fields: table.fields.map((field) => field.define ?? null),
		})),
	});
}
