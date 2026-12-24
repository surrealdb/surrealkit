import { type Connection, layerFrom } from '../src/testing/index.js';
import { connectUrl, type Engine, type Session } from './engine.js';

/** A fresh unauthenticated session, ready for the fixture's record signup. */
export const openRecordSession = async (engine: Engine): Promise<Session> => {
	if (engine.transport !== 'http') return engine.db.newSession();
	if (engine.rpcUrl === undefined) {
		throw new Error('The HTTP test engine has no RPC endpoint');
	}
	// HTTP lacks SDK child sessions. Open a separate connection with no root
	// credentials, leaving the engine's admin connection untouched.
	const connection = await connectUrl(engine.rpcUrl);
	return {
		...connection,
		use: (target) =>
			connection.sdk.use(target as never) as unknown as Promise<void>,
		signup: (credentials) => connection.sdk.signup(credentials as never),
		signin: (credentials) => connection.sdk.signin(credentials as never),
		closeSession: connection.close,
		close: connection.close,
	};
};

/** Keep the database layer's admin queries and give recordUser an isolated session factory. */
export const recordUserLayer = (engine: Engine) => {
	const { db, namespace } = engine;
	const connection: Connection =
		engine.transport === 'http'
			? {
					runEffect: db.runEffect,
					query: db.query,
					newSession: () => openRecordSession(engine),
				}
			: db;
	return layerFrom(connection, { namespace, database: namespace });
};
