import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import { Schema } from 'effect';

export const sdkVersion = () => {
	const entry = pathToFileURL(
		createRequire(import.meta.url).resolve('surrealdb'),
	);
	return Schema.decodeUnknownSync(
		Schema.Struct({
			name: Schema.Literal('surrealdb'),
			version: Schema.String,
		}),
	)(JSON.parse(readFileSync(new URL('../package.json', entry), 'utf8')))
		.version;
};
