import { Effect } from 'effect';
import {
	compareStore,
	type DeclaredStore,
	type LiveStructure,
	type LiveTable,
	type SchemaDifference,
} from '../internal/schema-drift.js';

export type {
	DeclaredStore,
	DeclaredTable,
	SchemaDifference,
} from '../internal/schema-drift.js';

import { TestDatabase } from './database.js';
import { TestingError } from './errors.js';

const messageOf = (cause: unknown): string =>
	cause instanceof Error ? cause.message : String(cause);

/**
 * The query's last result, as `INFO` answers it.
 */
const info = <A>(sql: string): Effect.Effect<A, TestingError, TestDatabase> =>
	Effect.flatMap(Effect.service(TestDatabase), (database) =>
		Effect.tryPromise({
			try: async () => {
				const results = (await database.connection.query(
					sql,
				)) as ReadonlyArray<unknown>;
				return results[results.length - 1] as A;
			},
			catch: (cause) =>
				new TestingError({
					message: `\`${sql}\` failed: ${messageOf(cause)}`,
					cause,
				}),
		}),
	);

/**
 * The differences between what `store` declares and what the
 * {@link TestDatabase} in context defines, in the store's table order: a
 * declared table the database lacks, a table of another kind, a relation
 * whose `ENFORCED` flag or endpoint tables differ, a record id whose named
 * parts differ, and a declared index that is missing, of another kind or
 * over other fields. Definitions the store does not declare are not
 * differences. An empty list is a match.
 *
 * @example
 * const differences = yield* schemaDrift(store);
 * expect(differences).toEqual([]);
 */
export const schemaDrift = (
	store: DeclaredStore,
): Effect.Effect<ReadonlyArray<SchemaDifference>, TestingError, TestDatabase> =>
	Effect.gen(function* () {
		const db = yield* info<{ readonly tables?: ReadonlyArray<LiveTable> }>(
			'INFO FOR DB STRUCTURE;',
		);
		return yield* compareStore(store, db?.tables ?? [], (name) =>
			info<LiveStructure>(`INFO FOR TABLE ${name} STRUCTURE;`),
		);
	});
