/**
 * A database for tests: an in-memory engine (`@surrealdb/node`'s
 * `NodeEngine.layer`, imported only when one is started, under the SDK's
 * `Surreal.layer`), or any Promise client a test already has, with schema
 * text to load and record users to sign up.
 */
import { Context, Effect, Layer, type Scope } from 'effect';
import {
	AccessName,
	Database as DatabaseName,
	Namespace,
	Surreal,
} from 'surrealdb';
import { SurrealClient as PromiseClient } from 'surrealdb/promise';

import {
	type Client,
	make,
	type Queryable,
	SurrealClient,
} from '../client/client.js';
import { TestingError } from './errors.js';

/** A second session of a {@link Connection}, as `newSession` gives it. */
export interface SessionHandle extends Queryable {
	readonly query: (text: string) => PromiseLike<ReadonlyArray<unknown>>;
	readonly use: (target: {
		readonly namespace?: Namespace;
		readonly database?: DatabaseName;
	}) => PromiseLike<void>;
	readonly signup: (credentials: {
		readonly access: AccessName;
		readonly namespace: Namespace;
		readonly database: DatabaseName;
		readonly variables: Readonly<Record<string, unknown>>;
	}) => PromiseLike<unknown>;
	readonly close: () => PromiseLike<void>;
}

/**
 * What the helpers need from a Promise client of `surrealdb/promise`:
 * `runEffect` for the client, queries, and new sessions for record users.
 */
export interface Connection extends Queryable {
	readonly query: (text: string) => PromiseLike<ReadonlyArray<unknown>>;
	readonly newSession?: () => PromiseLike<SessionHandle>;
}

/** A database a test owns: its connection, scope and client. */
export interface Database {
	readonly connection: Connection;
	readonly namespace: string;
	readonly database: string;
	/** A client with the connection's own (root) authentication. */
	readonly client: Client;
	/** Runs SurrealQL schema text (`DEFINE …`) in the database. */
	readonly load: (schema: string) => Effect.Effect<void, TestingError>;
}

/** The test database in context. */
export class TestDatabase extends Context.Service<TestDatabase, Database>()(
	'effect-surrealkit/testing/TestDatabase',
) {}

const messageOf = (cause: unknown): string =>
	cause instanceof Error ? cause.message : String(cause);

/**
 * A {@link Database} over a connection that is already in `namespace` and
 * `database` with the authentication its statements should run with.
 */
export const fromConnection = (
	connection: Connection,
	scope: { readonly namespace: string; readonly database: string },
): Database => ({
	connection,
	namespace: scope.namespace,
	database: scope.database,
	client: make(connection),
	load: (schema) =>
		Effect.tryPromise({
			try: () => connection.query(schema).then(() => undefined),
			catch: (cause) =>
				new TestingError({
					message: `the schema text failed: ${messageOf(cause)}`,
					cause,
				}),
		}),
});

/** Provides {@link TestDatabase} and its {@link SurrealClient}. */
const provide = (database: Database) =>
	Layer.succeedContext(
		Context.make(TestDatabase, database).pipe(
			Context.add(SurrealClient, database.client),
		),
	);

/** {@link TestDatabase} and {@link SurrealClient} over an existing connection. */
export const layerFrom = (
	connection: Connection,
	scope: { readonly namespace: string; readonly database: string },
): Layer.Layer<TestDatabase | SurrealClient> =>
	provide(fromConnection(connection, scope));

export interface MemoryOptions {
	/** SurrealQL schema text to load once the database is up. */
	readonly schema?: string;
	/** Default `test`. */
	readonly namespace?: string;
	/** Default `test`. */
	readonly database?: string;
	/** Where the engine keeps its data. Default `memory`. */
	readonly storage?: Storage;
}

/**
 * The SDK's client over `@surrealdb/node`'s engine, in the namespace and
 * database of `scope`, as a Promise client that closes with the scope.
 *
 * @internal
 */
export const engineClient = (
	scope: { readonly namespace: string; readonly database: string },
	storage: Storage = 'memory',
	engine?: object,
) =>
	Effect.gen(function* () {
		const { NodeEngine } = yield* nodeEngines;
		const layer = Surreal.layer({
			namespace: Namespace(scope.namespace),
			database: DatabaseName(scope.database),
		}).pipe(
			Layer.provideMerge(
				NodeEngine.layer({
					storage,
					...(engine !== undefined && { engine }),
				}) as never,
			),
		);
		return yield* Effect.acquireRelease(
			Effect.tryPromise({
				try: () =>
					PromiseClient.connect(
						layer as never,
					) as PromiseLike<unknown>,
				catch: (cause) =>
					new TestingError({
						message: `the memory database did not start: ${messageOf(cause)}`,
						cause,
					}),
			}),
			(client) =>
				Effect.promise(() =>
					(client as { readonly close: () => Promise<void> }).close(),
				),
		) as Effect.Effect<Connection, TestingError, Scope.Scope>;
	});

/** Where the engine keeps its data, as `NodeEngine.layer` takes it. */
export type Storage =
	| 'memory'
	| `rocksdb://${string}`
	| `surrealkv://${string}`
	| `surrealkv+versioned://${string}`;

/** @internal */
export interface NodeEngines {
	readonly NodeEngine: {
		readonly layer: (options: {
			readonly storage: Storage;
			readonly engine?: object;
		}) => Layer.Layer<never, unknown>;
	};
}

/** The command that installs the optional engine. */
export const INSTALL_ENGINE =
	'npm install --save-dev @surrealdb/node @surrealdb/node-native';

/**
 * `@surrealdb/node`, imported when a memory database starts, so nothing else
 * in the package needs it installed or reachable.
 *
 * @internal
 */
export const nodeEngines = Effect.tryPromise({
	try: () => import('@surrealdb/node') as unknown as Promise<NodeEngines>,
	catch: (cause) =>
		new TestingError({
			message: `a memory database needs \`@surrealdb/node\` and \`@surrealdb/node-native\` installed (\`${INSTALL_ENGINE}\`): ${messageOf(cause)}`,
			cause,
		}),
});

/**
 * Starts an in-memory SurrealDB engine in this process and closes it when the
 * scope closes. Each call is a database of its own.
 */
export const memory = (
	options: MemoryOptions = {},
): Effect.Effect<Database, TestingError, Scope.Scope> =>
	Effect.gen(function* () {
		const scope = {
			namespace: options.namespace ?? 'test',
			database: options.database ?? 'test',
		};
		const db = yield* engineClient(scope, options.storage);
		const database = fromConnection(db, scope);
		if (options.schema !== undefined) yield* database.load(options.schema);
		return database;
	});

/**
 * {@link TestDatabase} and its {@link SurrealClient} over a fresh in-memory
 * engine, with `options.schema` loaded.
 *
 * @example
 * it.effect('finds an adult', () =>
 *   run(adults, { minimum: 18 }).pipe(
 *     Effect.provide(memoryLayer({ schema: 'DEFINE TABLE person …;' })),
 *   ),
 * );
 */
export const memoryLayer = (
	options: MemoryOptions = {},
): Layer.Layer<TestDatabase | SurrealClient, TestingError> =>
	Layer.unwrap(Effect.map(memory(options), provide));

/** Loads schema text into the {@link TestDatabase} in context. */
export const loadSchema = (
	schema: string,
): Effect.Effect<void, TestingError, TestDatabase> =>
	Effect.flatMap(Effect.service(TestDatabase), (database) =>
		database.load(schema),
	);

export interface RecordUserOptions {
	/** The `DEFINE ACCESS … TYPE RECORD` to sign up through. */
	readonly access: string;
	/** The variables its `SIGNUP` reads (`$name`, `$pass`, …). */
	readonly variables?: Readonly<Record<string, unknown>>;
}

/** A record user's session and a client that runs statements as it. */
export interface RecordUser {
	readonly session: SessionHandle;
	readonly client: Client;
}

/**
 * Signs a new record user up through an access method of the
 * {@link TestDatabase} and returns a client for that session, so a test can
 * prove what a restricted session sees. The session closes with the scope.
 *
 * @example
 * const ann = yield* recordUser({ access: 'user', variables: { name: 'ann' } });
 * const rows = yield* ann.client.run(visible);
 */
export const recordUser = (
	options: RecordUserOptions,
): Effect.Effect<RecordUser, TestingError, TestDatabase | Scope.Scope> =>
	Effect.gen(function* () {
		const database = yield* Effect.service(TestDatabase);
		const scope = {
			namespace: database.namespace,
			database: database.database,
		};
		const { newSession } = database.connection;
		if (newSession === undefined) {
			return yield* Effect.fail(
				new TestingError({
					message:
						'the connection has no second sessions for a record user',
				}),
			);
		}
		const session = yield* Effect.acquireRelease(
			Effect.tryPromise({
				try: () =>
					Reflect.apply(
						newSession,
						database.connection,
						[],
					) as PromiseLike<SessionHandle>,
				catch: (cause) =>
					new TestingError({
						message: `no session for a record user: ${messageOf(cause)}`,
						cause,
					}),
			}),
			(opened) => Effect.promise(() => Promise.resolve(opened.close())),
		);
		yield* Effect.tryPromise({
			try: async () => {
				const names = {
					namespace: Namespace(scope.namespace),
					database: DatabaseName(scope.database),
				};
				await session.use(names);
				await session.signup({
					...names,
					access: AccessName(options.access),
					variables: { ...options.variables },
				});
			},
			catch: (cause) =>
				new TestingError({
					message: `the record user did not sign up through \`${options.access}\`: ${messageOf(cause)}`,
					cause,
				}),
		});
		return { session, client: make(session) };
	});
