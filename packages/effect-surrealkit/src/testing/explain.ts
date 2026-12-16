/**
 * Whether the engine plans a `SELECT` through an index, read from its own
 * plan: the statement runs with `EXPLAIN` appended, through the client in
 * context, and nothing it would read is returned.
 *
 * SurrealDB 3.3 and 4.0 answer `SELECT … EXPLAIN` with the same plan
 * format: one root of a tree of `{ operator, attributes, children }` nodes
 * (`SelectProject`, `ProjectValue`, `UnwrapExactlyOne` for `ONLY`), where a node
 * that reads an index (`IndexScan` for `=` and ranges, `ORDER BY` and
 * `LIMIT` pushed into it) names it as `attributes.index`, and a table scan
 * names none. The prefix form `EXPLAIN SELECT …` returns text instead, so
 * it is not used. The plan of each builder shape (projection, `VALUE`,
 * `ONLY`, a condition with an indexed and an unindexed side) is pinned in
 * `test/testing.test.ts` on both engines.
 *
 * SurrealDB 4.0 can also read a table whose record id names its parts
 * (`DEFINE FIELD id ON reading TYPE [city: string, at: datetime]`) by a
 * range of its record ids, with no index: a condition that fixes the
 * leading parts plans as a `KeyRangeScan` node, which names the table as
 * `attributes.table`, the fixed parts as `attributes.key` and the bounds on
 * the part after them as `attributes.range`. {@link keyRangesOf} and
 * {@link expectKeyRange} read that node. The names are those of the
 * planner of SurrealDB 4.0.1, pinned in `test/testing.test.ts` ("key
 * ranges"). A plan is not a stable interface: another engine version may
 * name the node or its attributes differently, and SurrealDB 3.3 has no
 * such node, so there the expectation fails rather than passes.
 */
import { Effect, Schema } from 'effect';

import { run, type SurrealClient } from '../client/client.js';
import type { StatementError } from '../client/errors.js';
import {
	type Codec,
	type Input,
	make,
	type Params,
	type Statement,
} from '../statement/statement.js';
import { IndexExpectationError, KeyRangeExpectationError } from './errors.js';

/**
 * The names of the indexes a plan reads: every `attributes.index` in the
 * tree, and `detail.plan.index` of an older planner's
 * `{ operation, detail }` rows, in the order the plan lists them.
 */
export const indexesOf = (plan: unknown): ReadonlyArray<string> => {
	const found: Array<string> = [];
	const visit = (node: unknown): void => {
		if (Array.isArray(node)) {
			for (const item of node) visit(item);
			return;
		}
		if (typeof node !== 'object' || node === null) return;
		const { attributes, children, detail } = node as {
			readonly attributes?: { readonly index?: unknown };
			readonly children?: unknown;
			readonly detail?: { readonly plan?: { readonly index?: unknown } };
		};
		for (const index of [attributes?.index, detail?.plan?.index]) {
			if (typeof index === 'string' && !found.includes(index)) {
				found.push(index);
			}
		}
		visit(children);
	};
	visit(plan);
	return found;
};

/** A read of a table by a range of its record ids, as a plan names it. */
export interface KeyRange {
	/** The table whose records are read. */
	readonly table: string;
	/**
	 * The leading parts of the record id the conditions fix, as the engine
	 * writes them: `city = 'London'`. Absent when none is fixed.
	 */
	readonly key?: string;
	/**
	 * The bounds on the part after them, as the engine writes them:
	 * `at >= d'2026-01-01T00:00:00Z'`. Absent when there is none.
	 */
	readonly range?: string;
}

interface PlanNode {
	readonly operator?: unknown;
	readonly attributes?: Readonly<Record<string, unknown>>;
	readonly children?: unknown;
}

/** Calls `visit` with every node of a plan, parents first. */
const walk = (plan: unknown, visit: (node: PlanNode) => void): void => {
	if (Array.isArray(plan)) {
		for (const item of plan) walk(item, visit);
		return;
	}
	if (typeof plan !== 'object' || plan === null) return;
	visit(plan as PlanNode);
	walk((plan as PlanNode).children, visit);
};

/**
 * The key ranges a plan reads: every `KeyRangeScan` node of the tree, in
 * the order the plan lists them. That is how SurrealDB 4.0.1 plans a
 * condition on the leading named parts of a record id; see the note on
 * engine versions at the top of this file.
 *
 * A record-id range given as the subject (`FROM reading:[…]..[…]`, or an
 * `idRange`) is not listed. The planner chooses nothing there: the range
 * is the subject, and the plan shows it as a `RecordIdScan` node, or as a
 * `Values` node for the `type::record(…)` call that `idRange` and
 * `recordId` build, whose value is known only when the statement runs.
 */
export const keyRangesOf = (plan: unknown): ReadonlyArray<KeyRange> => {
	const found: Array<KeyRange> = [];
	walk(plan, ({ operator, attributes }) => {
		const table = attributes?.table;
		if (operator !== 'KeyRangeScan' || typeof table !== 'string') return;
		const { key, range } = attributes ?? {};
		found.push({
			table,
			...(typeof key === 'string' && { key }),
			...(typeof range === 'string' && { range }),
		});
	});
	return found;
};

/** The operators of the nodes a plan reads rows from: those with no child. */
const sourcesOf = (plan: unknown): ReadonlyArray<string> => {
	const found: Array<string> = [];
	walk(plan, ({ operator, children }) => {
		if (typeof operator !== 'string') return;
		if (Array.isArray(children) && children.length > 0) return;
		if (!found.includes(operator)) found.push(operator);
	});
	return found;
};

export const canExplain = (
	statement: Statement<Params, Codec, string, string>,
): boolean => statement.slots === 1 && /^SELECT\s/iu.test(statement.sql.trim());

const explainable = (
	statement: Statement<Params, Codec, string, string>,
): string => {
	const text = statement.sql.trim();
	if (!canExplain(statement)) {
		throw new TypeError(
			`\`${statement.name}\` is not a single SELECT, so the engine has no plan of it to read`,
		);
	}
	return `${text.slice(0, -1).trimEnd()} EXPLAIN;`;
};

/** What {@link explain} returns. */
export interface Explained {
	/** The plan, as the engine returned it. */
	readonly plan: unknown;
	/** The indexes the plan reads ({@link indexesOf}). */
	readonly indexes: ReadonlyArray<string>;
	/** The key ranges the plan reads ({@link keyRangesOf}). */
	readonly keyRanges: ReadonlyArray<KeyRange>;
}

/**
 * The plan of `statement` for `input`, with the indexes and the key ranges
 * it reads.
 */
export const explain = <
	P extends Params,
	R extends Codec,
	T extends string,
	U extends string = never,
>(
	statement: Statement<P, R, T, U>,
	input: Input<P>,
): Effect.Effect<Explained, StatementError<T, U>, SurrealClient> =>
	Effect.suspend(() => {
		const plan = make({
			name: `explain ${statement.name}`,
			sql: explainable(statement),
			params: statement.params,
			result: Schema.Unknown,
			// EXPLAIN plans the statement without running it.
			writes: false,
		});
		return run(plan, input as never).pipe(
			Effect.map((tree) => ({
				plan: tree,
				indexes: indexesOf(tree),
				keyRanges: keyRangesOf(tree),
			})),
		) as Effect.Effect<Explained, StatementError<T, U>, SurrealClient>;
	});

const expecting =
	(expected: 'used' | 'unused') =>
	<
		P extends Params,
		R extends Codec,
		T extends string,
		U extends string = never,
	>(
		statement: Statement<P, R, T, U>,
		input: Input<P>,
		index: string,
	): Effect.Effect<
		void,
		IndexExpectationError | StatementError<T, U>,
		SurrealClient
	> =>
		Effect.flatMap(explain(statement, input), ({ indexes, plan }) =>
			indexes.includes(index) === (expected === 'used')
				? Effect.void
				: Effect.fail(
						new IndexExpectationError({
							statement: statement.name,
							index,
							expected,
							used: indexes,
							plan,
							message:
								expected === 'used'
									? `\`${statement.name}\` does not read the index \`${index}\`; its plan reads ${indexes.length === 0 ? 'no index' : indexes.map((name) => `\`${name}\``).join(', ')}`
									: `\`${statement.name}\` reads the index \`${index}\``,
						}),
					),
		);

/**
 * Succeeds when the engine plans `statement` with `input` through the index
 * `index`; fails with an {@link IndexExpectationError} naming the indexes
 * it does read. The statement must be one `SELECT`.
 */
export const expectIndex = expecting('used');

/** Succeeds when the engine's plan of `statement` does not read `index`. */
export const expectNoIndex = expecting('unused');

/**
 * Succeeds when the engine plans `statement` with `input` as a read of
 * `table` by a range of its record ids (a `KeyRangeScan` of it); fails with
 * a {@link KeyRangeExpectationError} that says what the plan reads rows
 * from instead, a `TableScan` when the conditions do not fix the leading
 * parts of the id. The statement must be one `SELECT`.
 *
 * It reads the plan of SurrealDB 4.0.1 and is specific to the engine
 * version, as the note at the top of this file says: after an engine
 * upgrade, a failure may mean the plan's names changed, not the plan.
 *
 * @example
 * const inCity = select(ReadingTable)
 *   .where((row) => eq(row.city, param('city', SurrealSchema.String)))
 *   .build('readings of a city');
 * yield* expectKeyRange(inCity, { city: 'London' }, 'reading');
 */
export const expectKeyRange = <
	P extends Params,
	R extends Codec,
	T extends string,
	U extends string = never,
>(
	statement: Statement<P, R, T, U>,
	input: Input<P>,
	table: string,
): Effect.Effect<
	void,
	KeyRangeExpectationError | StatementError<T, U>,
	SurrealClient
> =>
	Effect.flatMap(explain(statement, input), ({ keyRanges, plan }) => {
		if (keyRanges.some((range) => range.table === table)) {
			return Effect.void;
		}
		const sources = sourcesOf(plan);
		return Effect.fail(
			new KeyRangeExpectationError({
				statement: statement.name,
				table,
				keyRanges,
				sources,
				plan,
				message: `\`${statement.name}\` does not read \`${table}\` by a range of its record ids; its plan reads rows from ${sources.length === 0 ? 'no node it names' : sources.map((name) => `\`${name}\``).join(', ')}`,
			}),
		);
	});
