/**
 * A statement of effect-surrealkit is a typed statement of the SDK's
 * protocol, version 1, so the SDK's own `execute` runs it with no adapter:
 * on the embedded engine of `@surrealdb/node`, under `Surreal.layer`, with
 * no effect-surrealkit client in between. `bind` encodes the input through
 * the codecs, `decode` decodes the result at `valueSlot`, and `classify`
 * turns a `THROW` into the statement's own error.
 */

import { NodeEngine } from '@surrealdb/node';
import { Effect, Exit, Layer, Schema } from 'effect';
import { Database, Namespace, Surreal } from 'surrealdb';
import { describe, expect, it } from 'vitest';

import {
	StatementEncodeError,
	StatementThrown,
	StatementUnexpectedThrow,
} from '../src/client/index.js';
import { make, SdkStatementKey } from '../src/statement/statement.js';
import { engineConfigured, engineSkipReason } from './engine.js';

if (!engineConfigured) {
	console.warn(
		`[effect-surrealkit] SDK statement suite skipped: ${engineSkipReason}`,
	);
}

const layer = Surreal.layer({
	namespace: Namespace('sdk'),
	database: Database('sdk'),
}).pipe(Layer.provideMerge(NodeEngine.layer({ storage: 'memory' })));

const execute = <A, E>(
	program: (db: Surreal['Service']) => Effect.Effect<A, E>,
) =>
	Effect.runPromiseExit(
		Effect.flatMap(Effect.service(Surreal), program).pipe(
			Effect.provide(layer),
		),
	);

const doubled = make({
	name: 'doubled',
	sql: 'RETURN $n * 2',
	params: { n: Schema.Int },
	result: Schema.Int,
});

const guarded = make({
	name: 'guarded',
	sql: "IF $n < 0 { THROW 'negative' }; RETURN $n",
	params: { n: Schema.Int },
	result: Schema.Int,
	slots: 2,
	throws: ['negative'],
});

const undeclared = make({
	name: 'undeclared',
	sql: "THROW 'surprise'",
	params: {},
	result: Schema.Unknown,
});

describe.skipIf(!engineConfigured)('the SDK runs a statement', () => {
	it('is a statement of the protocol, version 1', () => {
		expect(doubled[SdkStatementKey]).toBe(1);
		expect(doubled.text).toBe(doubled.sql);
		// The protocol's members do not change how a statement compares.
		expect(Object.keys(doubled)).not.toContain('bind');
	});

	it('binds through the codecs and decodes the result', async () => {
		const exit = await execute((db) => db.execute(doubled, { n: 21 }));
		expect(exit).toStrictEqual(Exit.succeed(42));
	});

	it('takes the input the statement binds, and nothing else', () => {
		const wrong = (db: Surreal['Service']) =>
			// @ts-expect-error: `n` is an integer
			db.execute(doubled, { n: 'x' });
		expect(typeof wrong).toBe('function');
	});

	it('refuses an input the codecs refuse, before sending', async () => {
		const exit = await execute((db) =>
			db.execute(doubled, { n: 1.5 } as never),
		);
		expect(Exit.isFailure(exit)).toBe(true);
		if (Exit.isFailure(exit)) {
			const error = exit.cause.reasons[0];
			expect(error?._tag).toBe('Fail');
			expect(error?._tag === 'Fail' && error.error).toBeInstanceOf(
				StatementEncodeError,
			);
		}
	});

	it('classifies a declared THROW as the statement declares it', async () => {
		const ok = await execute((db) => db.execute(guarded, { n: 3 }));
		expect(ok).toStrictEqual(Exit.succeed(3));
		const exit = await execute((db) =>
			db.execute(guarded, { n: -1 }).pipe(Effect.flip),
		);
		expect(Exit.isSuccess(exit)).toBe(true);
		if (Exit.isSuccess(exit)) {
			const error = exit.value;
			expect(error).toBeInstanceOf(StatementThrown);
			expect(error).toMatchObject({
				_tag: 'StatementThrown',
				reason: 'negative',
				statement: 'guarded',
			});
		}
	});

	it('classifies a THROW the statement does not declare', async () => {
		const exit = await execute((db) =>
			db.execute(undeclared, {}).pipe(Effect.flip),
		);
		expect(Exit.isSuccess(exit)).toBe(true);
		if (Exit.isSuccess(exit)) {
			expect(exit.value).toBeInstanceOf(StatementUnexpectedThrow);
			expect(exit.value).toMatchObject({ reason: 'surprise' });
		}
	});
});
