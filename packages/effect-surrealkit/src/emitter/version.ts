/** The emitter's own version, recorded in every generated manifest. */
export const EMITTER_VERSION = '1.0.0-rc.13';

/**
 * The exact peer versions generated code is written and tested against: the
 * versions installed for the package's own tests (`test/peer-versions.test.ts`
 * fails when they differ).
 */
export const PEER_VERSIONS = {
	effect: '4.2.1',
	surrealdb: '3.0.0-alpha.14',
} as const;
