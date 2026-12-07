/**
 * A disposable SurrealDB engine for the engine suites.
 *
 * - `SURREAL_URL` (e.g. `ws://127.0.0.1:8000/rpc`): use an engine someone
 *   else started (a throwaway container); root/root credentials.
 * - `SURREAL_BIN` (e.g. `/usr/local/bin/surreal`): start
 *   `surreal start --bind 127.0.0.1:<free port> memory` and stop it after.
 * - `SURREAL_TRANSPORT=http`: use HTTP RPC with either server option.
 * - With neither set: the embedded engine of `@surrealdb/node`, in process and
 *   in memory, so the engine suites run on a plain `npm test`.
 *
 * The suites never touch a shared database: every run uses a fresh
 * namespace. The embedded engine has no HTTP endpoint, so the suites that
 * read SurrealDB's JSON over `/sql` need one of the two variables and say so
 * when they are skipped.
 */
import { type ChildProcess, spawn } from 'node:child_process';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { createServer } from 'node:net';

import { Effect, Layer, Redacted } from 'effect';
import {
	AccessName,
	Auth,
	BoundQuery,
	Database,
	Namespace,
	type StatementAnswer,
	Surreal,
} from 'surrealdb';
import { SurrealClient } from 'surrealdb/promise';

import { sdkTransport } from '../src/client/internal/transport.js';

/**
 * The SDK's Promise client, as the suites use it: the client itself
 * (`runEffect` for `make`), and SurrealQL with bindings as the suites write
 * it, `query(sql, bindings)`.
 */
export interface Db {
	readonly sdk: SdkClient;
	readonly runEffect: SdkClient['runEffect'];
	readonly query: <R extends unknown[] = unknown[]>(
		sql: string | BoundQuery,
		bindings?: Readonly<Record<string, unknown>>,
	) => Pending<R>;
	readonly transaction: <R extends unknown[] = unknown[]>(
		queries: ReadonlyArray<string | BoundQuery>,
	) => Promise<R>;
	readonly version: () => Promise<{ readonly version: string }>;
	readonly newSession: () => Promise<Session>;
	readonly forkSession: () => Promise<Session>;
	/** An interactive transaction, through the client's own transport. */
	readonly beginTransaction: () => Promise<Transaction>;
	readonly close: () => Promise<void>;
}

/** An interactive transaction of a {@link Db}. */
export interface Transaction {
	readonly query: (
		sql: string,
		bindings?: Readonly<Record<string, unknown>>,
	) => Promise<unknown[]>;
	readonly commit: () => Promise<void>;
	readonly cancel: () => Promise<void>;
}

/** A second session of a {@link Db}. */
export interface Session extends Omit<Db, 'close'> {
	readonly use: (target: {
		readonly namespace?: string;
		readonly database?: string;
	}) => Promise<void>;
	readonly signup: (credentials: Credentials) => Promise<unknown>;
	readonly signin: (credentials: Credentials) => Promise<unknown>;
	readonly closeSession: () => Promise<void>;
	readonly close: () => Promise<void>;
}

// biome-ignore lint/suspicious/noExplicitAny: the client's capabilities differ by transport
type SdkClient = SurrealClient<any>;

/** What `query` gives: its results when awaited, or each statement's answer. */
/** A record user's credentials, as the suites write them. */
export interface Credentials {
	readonly namespace: string;
	readonly database: string;
	readonly access: string;
	readonly variables: Readonly<Record<string, unknown>>;
}

export interface Pending<R extends unknown[] = unknown[]> extends Promise<R> {
	readonly collect: () => Promise<R>;
	readonly responses: () => Promise<
		ReadonlyArray<
			| { readonly success: true; readonly result: unknown }
			| { readonly success: false; readonly error: unknown }
		>
	>;
}

const branded = (credentials: Credentials) => ({
	namespace: Namespace(credentials.namespace),
	database: Database(credentials.database),
	access: AccessName(credentials.access),
	variables: { ...credentials.variables },
});

const bound = (
	sql: string | BoundQuery,
	bindings?: Readonly<Record<string, unknown>>,
) => (typeof sql === 'string' ? new BoundQuery(sql, { ...bindings }) : sql);

// biome-ignore lint/suspicious/noExplicitAny: a session and the client share these calls
const facade = (sdk: any): Omit<Db, 'close' | 'sdk'> & { sdk: SdkClient } => {
	const query = <R extends unknown[] = unknown[]>(
		sql: string | BoundQuery,
		bindings?: Readonly<Record<string, unknown>>,
	): Pending<R> => {
		let sent: Promise<R> | undefined;
		const collect = () => {
			sent ??= Promise.resolve(
				sdk.query(bound(sql, bindings)) as Promise<R>,
			);
			return sent;
		};
		return {
			collect,
			// biome-ignore lint/suspicious/noThenProperty: a query is awaited as its results
			then: (onFulfilled, onRejected) =>
				collect().then(onFulfilled, onRejected),
			catch: (onRejected) => collect().catch(onRejected),
			finally: (onFinally) => collect().finally(onFinally),
			[Symbol.toStringTag]: 'Promise',
			responses: async () =>
				(
					(await sdk.queryAnswers(
						bound(sql, bindings),
					)) as ReadonlyArray<StatementAnswer>
				).map((answer) =>
					answer.ok
						? { success: true as const, result: answer.value }
						: { success: false as const, error: answer.error },
				),
		};
	};
	const session = async (fork: boolean): Promise<Session> => {
		const handle = await (fork ? sdk.fork() : sdk.newSession());
		return {
			...facade(handle),
			use: (target) =>
				handle.use({
					...(target.namespace !== undefined && {
						namespace: Namespace(target.namespace),
					}),
					...(target.database !== undefined && {
						database: Database(target.database),
					}),
				}),
			signup: (credentials) => handle.signup(branded(credentials)),
			signin: (credentials) => handle.signin(branded(credentials)),
			closeSession: () => handle.close(),
			close: () => handle.close(),
		};
	};
	const beginTransaction = async (): Promise<Transaction> => {
		const transport = sdkTransport((effect, signal) =>
			Promise.resolve(
				sdk.runEffect(
					effect,
					signal === undefined ? undefined : { signal },
				),
			),
		);
		const handle = await (transport.begin?.(new AbortController().signal) ??
			Promise.reject(new Error('no interactive transactions')));
		return {
			query: async (sql, bindings = {}) => {
				const slots = await handle.send(
					{ mode: 'query', sql, bindings, parts: [] },
					new AbortController().signal,
				);
				for (const slot of slots) if (!slot.ok) throw slot.error;
				return slots.map((slot) => (slot.ok ? slot.value : undefined));
			},
			commit: async () => handle.commit(),
			cancel: async () => handle.cancel(),
		};
	};
	return {
		sdk,
		beginTransaction,
		runEffect: (program, options) => sdk.runEffect(program, options),
		query,
		transaction: (queries) =>
			Promise.resolve(sdk.transaction(queries.map((q) => bound(q)))),
		version: async () => ({ version: await sdk.version() }),
		newSession: () => session(false),
		forkSession: () => session(true),
	};
};

/** A client of a server at `url`, with no credentials. */
export const connectUrl = async (url: string): Promise<Db> =>
	wrap((await SurrealClient.connect(url as `ws://${string}`)) as SdkClient);

const wrap = (sdk: SdkClient): Db => ({
	...facade(sdk),
	close: () => sdk.close(),
});

/** How the engine is provided. */
export type EngineMode = 'embedded' | 'binary' | 'remote';
export type EngineTransport = 'embedded' | 'ws' | 'http';

const remoteUrl = process.env.SURREAL_URL;
const binary = process.env.SURREAL_BIN;
const requestedTransport = process.env.SURREAL_TRANSPORT;

export const engineMode: EngineMode =
	remoteUrl !== undefined
		? 'remote'
		: binary !== undefined
			? 'binary'
			: 'embedded';

if (
	requestedTransport !== undefined &&
	requestedTransport !== 'http' &&
	requestedTransport !== 'ws'
) {
	throw new Error('SURREAL_TRANSPORT must be http or ws');
}
if (requestedTransport !== undefined && engineMode === 'embedded') {
	throw new Error('SURREAL_TRANSPORT requires SURREAL_BIN or SURREAL_URL');
}

export const transport: EngineTransport =
	engineMode === 'embedded'
		? 'embedded'
		: (requestedTransport ??
			(/^https?:\/\//iu.test(remoteUrl ?? '') ? 'http' : 'ws'));

export const interactiveTransactions = transport !== 'http';
export const liveQueries = transport !== 'http';

const withTransport = (rpc: string, via: 'ws' | 'http'): URL => {
	const url = new URL(rpc);
	const secure = url.protocol === 'wss:' || url.protocol === 'https:';
	url.protocol = `${via}${secure ? 's' : ''}:`;
	return url;
};

/** The embedded engine, in memory, with the engine's own options. */
export const embeddedEngine = async (
	namespace?: string,
	engine?: object,
): Promise<Db> => {
	const { NodeEngine } = await import('@surrealdb/node');
	const layer = Surreal.layer(
		namespace === undefined
			? {}
			: {
					namespace: Namespace(namespace),
					database: Database(namespace),
				},
	).pipe(
		Layer.provideMerge(
			NodeEngine.layer({
				storage: 'memory',
				...(engine !== undefined && { engine }),
			}),
		),
	);
	return wrap((await SurrealClient.connect(layer)) as SdkClient);
};

/**
 * Why the embedded engine cannot run here (no native build for the platform
 * or the Node release), or `undefined` when it starts.
 */
const embeddedFailure = async (): Promise<string | undefined> => {
	try {
		const db = await embeddedEngine();
		try {
			await db.version();
		} finally {
			await db.close();
		}
		return undefined;
	} catch (error) {
		return error instanceof Error ? error.message : String(error);
	}
};

const unavailable =
	engineMode === 'embedded' ? await embeddedFailure() : undefined;

/** False only when no engine can be started; the engine suites then skip. */
export const engineConfigured = unavailable === undefined;

export const engineSkipReason = `the embedded engine did not start (${unavailable}); set SURREAL_BIN (a surreal binary) or SURREAL_URL (a disposable engine) to run the engine suites`;

/** Whether the engine serves HTTP `/sql`, which the embedded engine does not. */
export const httpConfigured = engineMode !== 'embedded';

export const httpSkipReason =
	'the embedded engine has no HTTP /sql endpoint; set SURREAL_BIN (a surreal binary) or SURREAL_URL (a disposable engine) to run the JSON round trips';

const freePort = (): Promise<number> =>
	new Promise((resolve, reject) => {
		const server = createServer();
		server.unref();
		server.on('error', reject);
		server.listen(0, '127.0.0.1', () => {
			const address = server.address();
			server.close(() => {
				if (address === null || typeof address === 'string') {
					reject(new Error('no port'));
				} else {
					resolve(address.port);
				}
			});
		});
	});

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

export interface Engine {
	readonly db: Db;
	readonly mode: EngineMode;
	readonly transport: EngineTransport;
	/** RPC address of the disposable server, when the engine runs out of process. */
	readonly rpcUrl?: string;
	/** As the engine reports it, e.g. `surrealdb-4.0.1`. */
	readonly version: string;
	readonly majorVersion: number;
	/** The fresh namespace of this run; its database has the same name. */
	readonly namespace: string;
	/**
	 * Runs SurrealQL over the engine's HTTP `/sql` endpoint, in the same
	 * namespace and database, and returns the last statement's JSON result.
	 */
	readonly http: (sql: string) => Promise<unknown>;
	/**
	 * Runs SurrealQL in the same namespace and database while requests of
	 * `db` are still running, and answers when the engine has run it: a
	 * test's concurrent write. A server engine gets it over a TCP connection
	 * of its own, through `node:http`; `db` over HTTP sends through `fetch`,
	 * and Node 26's `fetch` (undici 8.9.0) can hold a request to an origin
	 * until another request to it has been answered.
	 */
	readonly aside: (sql: string) => Promise<void>;
	readonly stop: () => Promise<void>;
}

const httpSql =
	(rpc: string, namespace: string) =>
	async (sql: string): Promise<unknown> => {
		const url = withTransport(rpc, 'http');
		url.pathname = '/sql';
		const response = await fetch(url, {
			method: 'POST',
			headers: {
				Accept: 'application/json',
				Authorization: `Basic ${btoa('root:root')}`,
				'surreal-ns': namespace,
				'surreal-db': namespace,
			},
			body: sql,
		});
		const statements = (await response.json()) as Array<{
			readonly status: string;
			readonly result: unknown;
		}>;
		const last = statements[statements.length - 1];
		if (!Array.isArray(statements) || last?.status !== 'OK') {
			throw new Error(`HTTP /sql failed: ${JSON.stringify(statements)}`);
		}
		return last.result;
	};

/** `POST /sql` on a fresh connection (`agent: false`), shared with nothing. */
const asideSql =
	(rpc: string, namespace: string) =>
	(sql: string): Promise<void> =>
		new Promise((resolve, reject) => {
			const url = withTransport(rpc, 'http');
			url.pathname = '/sql';
			const send = url.protocol === 'https:' ? httpsRequest : httpRequest;
			const request = send(
				url,
				{
					method: 'POST',
					agent: false,
					headers: {
						Accept: 'application/json',
						Authorization: `Basic ${btoa('root:root')}`,
						'surreal-ns': namespace,
						'surreal-db': namespace,
					},
				},
				(response) => {
					let body = '';
					response.setEncoding('utf8');
					response.on('data', (chunk: string) => {
						body += chunk;
					});
					response.on('end', () => {
						const statements = JSON.parse(body) as ReadonlyArray<{
							readonly status: string;
						}>;
						if (
							Array.isArray(statements) &&
							statements.every(({ status }) => status === 'OK')
						)
							resolve();
						else reject(new Error(`HTTP /sql failed: ${body}`));
					});
					response.on('error', reject);
				},
			);
			request.on('error', reject);
			request.end(sql);
		});

type EngineOptions = Record<never, never>;

const connect = async (
	url: string,
	namespace: string,
	_options: EngineOptions,
): Promise<Db> => {
	const sdk = (await SurrealClient.connect(url as `ws://${string}`, {
		// The server's root user, asked again after a reconnect.
		auth: Auth.provider(
			Effect.succeed({
				username: 'root',
				password: Redacted.make('root'),
			}),
		),
	})) as SdkClient;
	await sdk.query(
		`DEFINE NAMESPACE ${namespace}; USE NS ${namespace}; DEFINE DATABASE ${namespace};`,
	);
	await sdk.use({
		namespace: Namespace(namespace),
		database: Database(namespace),
	});
	return wrap(sdk);
};

const engineVersion = async (db: Db) => {
	const { version } = await db.version();
	const major = /^(?:surrealdb-)?(\d+)\./u.exec(version)?.[1];
	if (major === undefined) {
		throw new Error(
			`could not determine SurrealDB major version: ${version}`,
		);
	}
	return { version, majorVersion: Number(major) };
};

const startEmbedded = async (
	namespace: string,
	options: EngineOptions,
): Promise<Engine> => {
	void options;
	const db = await embeddedEngine(namespace);
	try {
		return {
			db,
			mode: 'embedded',
			transport: 'embedded',
			namespace,
			...(await engineVersion(db)),
			http: async () => {
				throw new Error(httpSkipReason);
			},
			// In process, a query runs while another is still running.
			aside: async (sql) => {
				await db.query(sql);
			},
			stop: async () => {
				await db.close();
			},
		};
	} catch (error) {
		await db.close();
		throw error;
	}
};

export const startEngine = async (
	options: EngineOptions = {},
): Promise<Engine> => {
	const namespace = `effect_surrealkit_${Date.now()}_${Math.floor(Math.random() * 1e6)}`;
	if (engineMode === 'embedded') return startEmbedded(namespace, options);

	let child: ChildProcess | undefined;
	let url = remoteUrl;
	if (url === undefined) {
		if (binary === undefined) throw new Error(engineSkipReason);
		const port = await freePort();
		child = spawn(
			binary,
			[
				'start',
				'--bind',
				`127.0.0.1:${port}`,
				'--user',
				'root',
				'--pass',
				'root',
				'--log',
				'error',
				'memory',
			],
			{ stdio: 'ignore' },
		);
		url = `${transport}://127.0.0.1:${port}/rpc`;
	} else if (transport !== 'embedded') {
		url = withTransport(url, transport).href;
	}
	let db: Db | undefined;
	let lastError: unknown;
	for (let attempt = 0; attempt < 100 && db === undefined; attempt++) {
		try {
			db = await connect(url, namespace, options);
		} catch (error) {
			lastError = error;
			await delay(100);
		}
	}
	if (db === undefined) {
		child?.kill();
		throw new Error(
			`could not reach the disposable engine at ${url}: ${String(lastError)}`,
		);
	}
	const connected = db;
	return {
		db: connected,
		mode: engineMode,
		transport,
		rpcUrl: url,
		namespace,
		...(await engineVersion(connected)),
		http: httpSql(url, namespace),
		aside: asideSql(url, namespace),
		stop: async () => {
			await connected
				.query(`REMOVE NAMESPACE IF EXISTS ${namespace}`)
				.then(undefined, () => undefined);
			await connected.close();
			if (child !== undefined && child.exitCode === null) {
				const exited = new Promise((resolve) =>
					child?.once('exit', resolve),
				);
				child.kill();
				await exited;
			}
		},
	};
};

/** Fails a promise that does not settle, instead of hanging the suite. */
export const within = <A>(promise: Promise<A>, ms = 5000): Promise<A> =>
	Promise.race([
		promise,
		new Promise<never>((_, reject) =>
			setTimeout(() => reject(new Error(`no answer within ${ms}ms`)), ms),
		),
	]);
