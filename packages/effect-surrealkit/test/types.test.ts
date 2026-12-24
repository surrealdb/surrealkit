/**
 * Compiles the golden generated modules with the positive and negative type
 * fixtures (test/types) under strict + exactOptionalPropertyTypes. A negative
 * fixture that stops failing is an "Unused '@ts-expect-error'" error.
 */
import { join } from 'node:path';

import { describe, expect, it } from 'vitest';

import { runChild } from './child.js';

const root = join(import.meta.dirname, '..');

describe('generated modules type-check', () => {
	it('tsc -p test/types reports no errors', async () => {
		const tsc = join(root, 'node_modules', 'typescript', 'bin', 'tsc');
		const result = await runChild(
			process.execPath,
			[tsc, '-p', join(root, 'test', 'types')],
			{ cwd: root },
		);
		expect(`${result.stdout}${result.stderr}`).toBe('');
		expect(result.status).toBe(0);
	});
});
