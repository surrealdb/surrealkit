import {
	Deferred,
	Effect,
	Exit,
	Fiber,
	Redacted,
	Schedule,
	Schema,
	Stream,
} from 'effect';
import * as K from 'effect-surrealkit';
import { make, StatementRequestError } from 'effect-surrealkit/client';
import { make as statement } from 'effect-surrealkit/statement';
import {
	Database,
	DateTime,
	Decimal,
	type HttpUrl,
	Namespace,
	RecordId,
	Uuid,
	type WebSocketUrl,
} from 'surrealdb';
import { SurrealClient } from 'surrealdb/promise';

interface Addresses {
	readonly ws: WebSocketUrl;
	readonly http: HttpUrl;
	readonly username: string;
	readonly password: string;
}
export interface Line {
	readonly transport: 'ws' | 'http';
	readonly check: string;
	readonly passed: boolean;
	readonly detail: string;
}
export const format = (line: Line) => JSON.stringify(line);
function check(condition: unknown, label: string): asserts condition {
	if (!condition) throw new Error(label);
}

const id = K.RecordIdFor('probe');
const data = Schema.Struct({
	at: K.DateTime,
	big: K.Int64,
	amount: K.Decimal,
	uuid: K.Uuid,
	bytes: K.Bytes,
	hits: K.Int,
});
const row = Schema.Struct({ id, ...data.fields });
const create = statement({
	name: 'create probe',
	sql: 'CREATE ONLY $key CONTENT $body;',
	params: { key: id, body: data },
	result: row,
	writes: true,
});
const read = statement({
	name: 'read probe',
	sql: 'SELECT * FROM probe;',
	params: {},
	result: Schema.Array(row),
	writes: false,
});
const write = statement({
	name: 'increment',
	sql: 'UPDATE ONLY probe:one SET hits += 1;',
	params: {},
	result: row,
	writes: true,
});
const slow = statement({
	name: 'interrupt',
	sql: 'RETURN sleep(750ms);',
	params: {},
	result: Schema.Unknown,
	writes: false,
});

async function exercise(
	addresses: Addresses,
	via: 'ws' | 'http',
	report: (line: Line) => void,
) {
	const scope = {
		namespace: Namespace('kit'),
		database: Database(`test_${crypto.randomUUID().replaceAll('-', '')}`),
		auth: () => ({
			username: addresses.username,
			password: Redacted.make(addresses.password),
		}),
		requestTimeout: '10 seconds' as const,
	};
	let active: Deferred.Deferred<void> | undefined;
	let sent = 0,
		drop = false,
		lost = 0;
	const observe = () => {
		sent++;
		if (active) Effect.runSync(Deferred.succeed(active, undefined));
	};
	const trace = (check: string, detail: string) =>
		report({ check, detail, transport: via, passed: true });
	const connect = async (fault: boolean) =>
		via === 'ws'
			? await SurrealClient.connect(addresses.ws, {
					...scope,
					reconnect: Schedule.recurs(0),
					transport: {
						heartbeat: { interval: 0, timeout: 10000 },
						dial: (url, offer) => {
							const socket = new WebSocket(url, [...offer]);
							const send = socket.send.bind(socket);
							Object.defineProperty(socket, 'send', {
								value: (body: ArrayBuffer) => {
									send(body);
									observe();
								},
							});
							socket.addEventListener('message', (event) => {
								if (!fault || !drop) return;
								event.stopImmediatePropagation();
								lost++;
								socket.close();
							});
							return socket;
						},
					},
				})
			: await SurrealClient.connect(addresses.http, {
					...scope,
					transport: {
						fetch: async (input, init) => {
							const answer = fetch(input, init);
							observe();
							const response = await answer;
							if (!fault || !drop) return response;
							await response.arrayBuffer();
							lost++;
							throw new Error(
								'synthetic interruption after receiving the reply',
							);
						},
					},
				});
	const db = await connect(false);
	try {
		const kit = make(db);
		await db.query(
			`DEFINE NAMESPACE IF NOT EXISTS kit; DEFINE DATABASE IF NOT EXISTS ${scope.database}; DEFINE TABLE probe SCHEMAFULL; DEFINE FIELD at ON probe TYPE datetime; DEFINE FIELD big ON probe TYPE int; DEFINE FIELD amount ON probe TYPE decimal; DEFINE FIELD uuid ON probe TYPE uuid; DEFINE FIELD bytes ON probe TYPE bytes; DEFINE FIELD hits ON probe TYPE int;`,
		);
		const key = new RecordId('probe', 'one');
		const body = {
			at: DateTime.fromEpochNanoseconds(1735689600123456789n),
			big: Schema.decodeUnknownSync(K.Int64)(2n ** 63n - 1n),
			amount: K.decimalFromString('1.234567890123456789'),
			uuid: new Uuid('018f2c80-5b77-7a52-8f1a-4a3c8c1c5d11'),
			bytes: new Uint8Array([0, 127, 255]),
			hits: 0,
		};
		const checkRow = (v: typeof row.Type) => {
			check(v.id instanceof RecordId && v.id.equals(key), 'record ID');
			check(
				v.at instanceof DateTime && v.at.equals(body.at),
				'nanoseconds',
			);
			check(v.uuid instanceof Uuid && v.uuid.equals(body.uuid), 'UUID');
			check(v.big === body.big, 'int64');
			check(
				v.amount instanceof Decimal &&
					v.amount.toString() === body.amount.toString(),
				'decimal',
			);
			check(
				v.bytes instanceof Uint8Array &&
					v.bytes.length === 3 &&
					v.bytes.every((b, i) => b === body.bytes[i]),
				'bytes',
			);
			check(v.hits === 0, 'unexpected prior write');
		};
		const first = await Effect.runPromise(kit.run(create, { key, body }));
		checkRow(first);
		const before = await Effect.runPromise(kit.run(read));
		check(before.length === 1 && before[0], 'one row');
		checkRow(before[0]);
		const streamed = await Effect.runPromise(
			Stream.runCollect(kit.stream(read)),
		);
		check(streamed.length === 1 && streamed[0], 'one streamed row');
		checkRow(streamed[0]);
		trace('native', await db.version());
		sent = 0;
		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const task = yield* Effect.forkChild(kit.run(write), {
						startImmediately: false,
					});
					yield* Fiber.interrupt(task);
					check(
						Exit.hasInterrupts(yield* Fiber.await(task)),
						'preflight interruption',
					);
				}),
			),
		);
		check(sent === 0, 'write sent before it was started');
		trace('before send', 'interrupted with zero writes');
		sent = 0;
		const started = Deferred.makeUnsafe<void>();
		active = started;
		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const task = yield* Effect.forkChild(kit.run(slow));
					yield* Deferred.await(started);
					yield* Fiber.interrupt(task);
					check(
						Exit.hasInterrupts(yield* Fiber.await(task)),
						'read was not interrupted',
					);
				}),
			).pipe(Effect.timeout('5 seconds')),
		);
		active = undefined;
		check(Number(sent) === 1, 'cancelled read delivery count');
		const recovered = await Effect.runPromise(kit.run(read));
		check(recovered[0], 'read after cancellation');
		checkRow(recovered[0]);
		trace(
			'read interruption',
			'one dispatched read, recovered on same client',
		);
		// A dedicated writer has no earlier read whose response could be mistaken for the write.
		// Use a second, uninstrumented connection for independent evidence.
		const observer = await SurrealClient.connect(addresses.http, scope);
		try {
			const inspect = async () => {
				const [hits] = await observer.query(
					'SELECT VALUE hits FROM ONLY probe:one;',
				);
				return hits;
			};
			check((await inspect()) === 0, 'precondition');
			const writer = await connect(true);
			try {
				sent = 0;
				drop = true;
				const failed = await Effect.runPromise(
					Effect.flip(make(writer).run(write)).pipe(
						Effect.timeout('15 seconds'),
					),
				);
				check(
					failed instanceof StatementRequestError,
					'not a request failure',
				);
				check(
					failed.delivery === 'outcome-unknown',
					`missing unknown delivery: ${failed.delivery}`,
				);
				check(
					lost === 1 && Number(sent) === 1,
					'unexpected retries or reply count',
				);
				check(
					(await inspect()) === 1,
					'observer did not find exactly one applied increment',
				);
				trace(
					'lost write reply',
					'one send, outcome-unknown, independent count 1',
				);
			} finally {
				drop = false;
				await writer.close();
			}
		} finally {
			await observer.close();
		}
	} finally {
		await db.close();
	}
	trace('close', 'complete');
}
export async function runChecks(
	addresses: Addresses,
	report: (line: Line) => void,
): Promise<boolean> {
	check(
		/^ws:\/\/127\.0\.0\.1:\d+$/.test(addresses.ws) &&
			/^http:\/\/127\.0\.0\.1:\d+$/.test(addresses.http),
		'loopback fixtures only',
	);
	let passed = true;
	for (const via of ['ws', 'http'] as const) {
		try {
			await exercise(addresses, via, report);
		} catch (error) {
			passed = false;
			report({
				transport: via,
				check: 'conformance',
				passed: false,
				detail:
					error instanceof StatementRequestError
						? error.cause instanceof Error
							? error.cause.name
							: 'unknown request failure'
						: error instanceof Error
							? `${error.name} ${error.message}`
							: String(error),
			});
		}
	}
	return passed;
}
