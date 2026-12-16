/** Typed examples for authored statements on a caller-owned disposable engine. */
import { Data, Effect, Schema } from 'effect';

import {
	type Bound,
	run,
	type SurrealClient,
	withTransaction,
} from '../client/client.js';
import type { StatementError } from '../client/errors.js';
import type { TransactionError } from '../client/interactive.js';
import type { Codec } from '../statement/statement.js';
import type { IndexExpectationError } from './errors.js';
import { canExplain, expectIndex, expectNoIndex } from './explain.js';

/** Never include a binding, expected value or database row in the error. */
export class OperationExpectationError extends Data.TaggedError(
	'OperationExpectationError',
)<{
	readonly statement: string;
	readonly phase:
		| 'result'
		| 'plan'
		| 'before'
		| 'during'
		| 'after'
		| 'fixture';
	readonly message: string;
}> {}

const mismatch = (op: Bound, phase: OperationExpectationError['phase']) =>
	Effect.fail(
		new OperationExpectationError({
			statement: op.statement.name,
			phase,
			message: `Operation ${op.statement.name} failed its ${phase} check`,
		}),
	);

const check = <R extends Codec, T extends string, U extends string>(
	op: Bound<R, T, U>,
	expected: NoInfer<R['Type']>,
	phase: 'result' | 'before' | 'during' | 'after',
) =>
	Effect.gen(function* () {
		const actual = yield* run(op.statement, op.input);
		if (!Schema.toEquivalence(op.statement.result)(actual, expected))
			return yield* mismatch(op, phase);
		return actual;
	});

/**
 * Check a bound statement with its own result codec. The optional index
 * assertion plans the same input on the same session before execution.
 * Writes execute normally. Use expectRollback for provisional writes.
 */
export const expectOperation = <
	R extends Codec,
	T extends string,
	U extends string,
>(
	op: Bound<R, T, U>,
	expected: NoInfer<R['Type']>,
	plan?: { readonly index: string; readonly expected: 'used' | 'unused' },
): Effect.Effect<
	R['Type'],
	StatementError<T, U> | IndexExpectationError | OperationExpectationError,
	SurrealClient
> =>
	Effect.gen(function* () {
		if (plan !== undefined) {
			if (!canExplain(op.statement)) return yield* mismatch(op, 'plan');
			const assertIndex =
				plan.expected === 'used' ? expectIndex : expectNoIndex;
			yield* assertIndex(op.statement, op.input, plan.index);
		}
		return yield* check(op, expected, 'result');
	});

class CancelProbe extends Data.TaggedError('CancelProbe') {}

/**
 * Check a mutation, its visible effect inside a transaction and the original
 * state after intentional cancellation. The read must be declared read-only.
 * This checks observed state, not a server acknowledgement of cancellation.
 */
export const expectRollback = <
	R extends Codec,
	T extends string,
	U extends string,
	A extends Codec,
	V extends string,
	W extends string,
>(
	write: Bound<R, T, U>,
	expected: NoInfer<R['Type']>,
	observe: Bound<A, V, W>,
	state: {
		readonly before: NoInfer<A['Type']>;
		readonly during: NoInfer<A['Type']>;
	},
): Effect.Effect<
	void,
	| StatementError<T, U>
	| StatementError<V, W>
	| TransactionError
	| OperationExpectationError,
	SurrealClient
> =>
	Effect.gen(function* () {
		if (
			write.statement.writes !== true ||
			write.statement.transactional ||
			observe.statement.writes !== false ||
			observe.statement.transactional ||
			Schema.toEquivalence(observe.statement.result)(
				state.before,
				state.during,
			)
		)
			return yield* mismatch(write, 'fixture');
		yield* check(observe, state.before, 'before');
		yield* withTransaction(
			Effect.gen(function* () {
				yield* check(write, expected, 'result');
				yield* check(observe, state.during, 'during');
				return yield* Effect.fail(new CancelProbe());
			}),
		).pipe(
			Effect.catchIf(
				(e): e is CancelProbe => e instanceof CancelProbe,
				() => Effect.void,
			),
		);
		yield* check(observe, state.before, 'after');
	});
