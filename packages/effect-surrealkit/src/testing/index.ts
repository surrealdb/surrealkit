/**
 * Helpers for testing code built on `effect-surrealkit/statement` and
 * `effect-surrealkit/client`: an in-memory database (from `@surrealdb/node`,
 * an optional peer dependency imported only when one starts), record users,
 * index expectations read from the engine's plan, a check of a store's
 * declarations against a live database, and a scripted client.
 *
 * Nothing else in the package imports this module, so the main entry points
 * stay host-neutral and installable without `@surrealdb/node`.
 */

export { checkConstraintErrors } from './constraints.js';
export {
	type Connection,
	type Database,
	fromConnection,
	layerFrom,
	loadSchema,
	type MemoryOptions,
	memory,
	memoryLayer,
	type RecordUser,
	type RecordUserOptions,
	recordUser,
	TestDatabase,
} from './database.js';
export {
	type DeclaredStore,
	type DeclaredTable,
	type SchemaDifference,
	schemaDrift,
} from './drift.js';
export {
	IndexExpectationError,
	KeyRangeExpectationError,
	TestingError,
} from './errors.js';
export {
	type Explained,
	expectIndex,
	expectKeyRange,
	expectNoIndex,
	explain,
	indexesOf,
	type KeyRange,
	keyRangesOf,
} from './explain.js';
export {
	type Call,
	conflict,
	events,
	type FakeClient,
	failure,
	fake,
	fakeLayer,
	indexConflict,
	type Reply,
	recordExists,
	result,
	type Script,
	thrown,
	unsupported,
} from './fake.js';
export {
	expectOperation,
	expectRollback,
	OperationExpectationError,
} from './operation.js';
export { conflictingSession } from './session.js';
export {
	StatementVerificationError,
	type Verification,
	type VerifyFile,
	type VerifyInput,
	type VerifyProblem,
	type VerifyProblemKind,
	verifyStatements,
} from './verify.js';
