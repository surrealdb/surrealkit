import { Context, Effect, Schema, type Types } from 'effect';
import {
	type Capability,
	type Connection,
	type ExecuteFailure,
	type Surreal,
	statement,
	type Transaction,
	type TransactionFailure,
	type TransactionHandle,
} from 'surrealdb';
import {
	runOnTransaction,
	type StatementScopeError,
	type StatementUnsupported,
	withScopedTransaction,
} from '../../src/client/index.js';
import { make } from '../../src/statement/index.js';

class Bind extends Context.Service<Bind, string>()('check/Bind') {}
class Decode extends Context.Service<Decode, number>()('check/Decode') {}
class Body extends Context.Service<Body, boolean>()('check/Body') {}
const bind = (input: string, index: number) =>
	Effect.flatMap(Bind, (prefix) =>
		index < 0
			? Effect.fail({ _tag: 'BadInput' } as const)
			: Effect.succeed({ value: prefix + input, index }),
	);
const decode = (results: readonly unknown[]) =>
	Effect.flatMap(Decode, (n) =>
		typeof results[0] === 'string'
			? Effect.succeed(results[0].length + n)
			: Effect.fail({ _tag: 'BadResult' } as const),
	);
const classify = () => ({ _tag: 'ForeignProblem' }) as const;
const foreign = statement({ text: 'RETURN $value', bind, decode, classify });
function exact<T extends true>(value: T) {
	return value;
}
type Expected = ExecuteFailure<
	ReturnType<typeof bind>,
	ReturnType<typeof decode>,
	typeof classify
>;
const program = withScopedTransaction((tx) =>
	Effect.gen(function* () {
		const ready = yield* Body;
		if (!ready) return yield* Effect.fail({ _tag: 'BodyStopped' } as const);
		const execute = tx.execute;
		const action = execute(foreign, 'ok', 1);
		exact<Types.Equals<Effect.Error<typeof action>, Expected>>(true);
		return yield* action;
	}),
);
exact<Types.Equals<Effect.Success<typeof program>, number>>(true);
exact<
	Types.Equals<
		Effect.Services<typeof program>,
		Surreal | Capability.Transactions | Bind | Decode | Body
	>
>(true);
exact<
	Types.Equals<
		Effect.Error<typeof program>,
		| TransactionFailure
		| StatementScopeError
		| StatementUnsupported
		| Expected
		| { readonly _tag: 'BodyStopped' }
	>
>(true);
// @ts-expect-error [scoped-transaction/handle-escape] a typed handle cannot escape its owning scope
withScopedTransaction((tx) => Effect.succeed(tx));
// @ts-expect-error [scoped-transaction/executor-escape] detached execution cannot escape either
withScopedTransaction((tx) => Effect.succeed(tx.execute));
// @ts-expect-error [scoped-transaction/operation-escape] a deferred statement belongs to the transaction
withScopedTransaction((tx) => Effect.succeed(tx.execute(foreign, 'ok', 1)));
withScopedTransaction((tx) =>
	// @ts-expect-error [scoped-transaction/closure-escape] a captured operation cannot be returned as a closure
	Effect.succeed(() => tx.execute(foreign, 'ok', 1)),
);
withScopedTransaction((tx) => {
	// @ts-expect-error [scoped-transaction/missing-argument] the binder's second argument is required
	tx.execute(foreign, 'ok');
	// @ts-expect-error [scoped-transaction/argument-types] both input positions have exact types
	tx.execute(foreign, 1, 'ok');
	// @ts-expect-error [scoped-transaction/retry-option] execution accepts no extra retry controls
	tx.execute(foreign, 'ok', 1, { retryConflicts: true });
	// @ts-expect-error [scoped-transaction/commit] commit belongs only to the owner
	tx.commit();
	// @ts-expect-error [scoped-transaction/nested] nesting is unavailable
	tx.withTransaction(() => Effect.void);
	// @ts-expect-error [scoped-transaction/session] session selection cannot be changed through this executor
	tx.use({});
	return Effect.void;
});

const read = make({
	name: 'read',
	sql: 'RETURN $n',
	params: { n: Schema.Number },
	result: Schema.Number,
	writes: false,
});

export function check<Region>(tx: TransactionHandle<Region>, db: Connection) {
	const result = runOnTransaction(tx, read, { n: 42 });
	exact<Types.Equals<Effect.Success<typeof result>, number>>(true);
	exact<Types.Equals<Effect.Services<typeof result>, Transaction<Region>>>(
		true,
	);
	// @ts-expect-error [scoped-transaction/borrow-missing] required input
	runOnTransaction(tx, read);
	// @ts-expect-error [scoped-transaction/borrow-type] input type is the codec's
	runOnTransaction(tx, read, { n: '42' });
	// @ts-expect-error [scoped-transaction/borrow-retry] retry authority belongs to the opener
	runOnTransaction(tx, read, { n: 42 }, { retryConflicts: true });
	// @ts-expect-error [scoped-transaction/borrow-root] a root connection is not an issued transaction handle
	runOnTransaction(db, read, { n: 42 });
	return result;
}
