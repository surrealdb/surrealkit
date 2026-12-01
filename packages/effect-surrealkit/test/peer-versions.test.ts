/**
 * Every generated module set records `PEER_VERSIONS` in its manifest
 * (`peers`): the versions of `effect` and `surrealdb` the generated code is
 * written and tested against. The suites run against what is installed in
 * node_modules, so `PEER_VERSIONS` names exactly those versions, and a bump of
 * either dependency that leaves it behind fails here.
 */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { expect, it } from 'vitest';

import { PEER_VERSIONS } from '../src/emitter/version.js';

const modules = join(import.meta.dirname, '..', 'node_modules');
const installed = (name: string): string =>
	(
		JSON.parse(
			readFileSync(join(modules, name, 'package.json'), 'utf8'),
		) as {
			version: string;
		}
	).version;

it('PEER_VERSIONS names the effect and surrealdb installed in node_modules', () => {
	expect(PEER_VERSIONS).toEqual({
		effect: installed('effect'),
		surrealdb: installed('surrealdb'),
	});
});
