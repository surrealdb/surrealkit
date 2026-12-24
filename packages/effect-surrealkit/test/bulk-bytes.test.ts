import { Deferred, Effect, Fiber, Schedule, Schema, Stream } from 'effect';
import {
	type Capability,
	CborCodec,
	HttpQueryBudget,
	type Surreal,
} from 'surrealdb';
import { SurrealClient } from 'surrealdb/promise';
import { describe, expect, it } from 'vitest';
import {
	type BulkOptions,
	type BulkOutcome,
	type HttpBulkLimits,
	httpBulk,
	timed,
} from '../src/client/index.js';
import { make } from '../src/statement/index.js';

const rows = make({
	name: 'textRows',
	sql: '$rows;',
	params: { rows: Schema.Array(Schema.String), label: Schema.String },
	result: Schema.Array(Schema.String),
	writes: true,
});
const input = { rows: ['Île', '北', '𐀀'], label: 'fixed' };
const flip = <A, E>(op: Effect.Effect<A, E>) =>
	Effect.runPromise(Effect.flip(op));
const rpc = async () => {
	const seen: Array<{
		sql: string;
		size: number;
		bindings: Record<string, unknown>;
	}> = [];
	const codec = CborCodec.DEFAULT;
	const db = await SurrealClient.connect(
		HttpQueryBudget.layer('http://surreal.invalid/rpc', {
			transport: {
				fetch: async (_, init) => {
					if (!(init.body instanceof ArrayBuffer))
						throw new Error('unexpected RPC body');
					const raw = new Uint8Array(init.body);
					const { method, id, params } = codec.decode<{
						method: string;
						id: number;
						params: [string, Record<string, unknown>];
					}>(raw);
					const response = (result: unknown) =>
						new Response(
							Uint8Array.from(codec.encode({ id, result })),
						);
					if (method === 'version')
						return response('surrealdb-4.0.2');
					const [sql, bindings] = params;
					seen.push({ sql, size: raw.byteLength, bindings });
					const data: unknown[] = Object.values(bindings).filter(
						Array.isArray,
					);
					if (sql.startsWith('BEGIN;')) {
						data.unshift(null);
						data.push(null);
					}
					return response(
						data.map((result) => ({
							status: 'OK',
							time: '1ms',
							result,
						})),
					);
				},
			},
		}),
	);
	await db.set('extra', 'session 東京');
	const context = await db.runEffect(
		Effect.context<Surreal | Capability.Endpoints | HttpQueryBudget>(),
	);
	const bulk = (
		statement: typeof rows,
		values: {
			rows: Iterable<string> | Stream.Stream<string>;
			label: string;
		},
		options: BulkOptions<'rows', string> & HttpBulkLimits,
	) => httpBulk(statement, values, options).pipe(Effect.provide(context));
	return { client: { bulk }, seen, close: () => db.close() };
};

describe('encoded bulk requests', () => {
	it('checks the final atomic RPC including wrappers, renamed bindings and session data before fetch', async () => {
		const { client, seen, close } = await rpc();
		try {
			const send = (limit: number) =>
				client.bulk(rows, input, {
					over: 'rows',
					chunk: 2,
					maxRequestBytes: limit,
					retry: Schedule.recurs(2),
				});
			expect(await Effect.runPromise(send(4096))).toMatchObject({
				chunks: 2,
				rows: 3,
			});
			const first = seen[0];
			if (!first) throw new Error('missing initial request');
			expect(first.sql).toMatch(/^BEGIN;[\s\S]*COMMIT;$/);
			expect(first.bindings.extra).toBe('session 東京');
			expect(Object.values(first.bindings).filter(Array.isArray)).toEqual(
				[['Île', '北'], ['𐀀']],
			);
			expect(await Effect.runPromise(send(first.size))).toMatchObject({
				chunks: 2,
				rows: 3,
			});
			expect(seen.map((x) => x.size)).toEqual([first.size, first.size]);
			const error = await flip(send(first.size - 1));
			expect(error).toMatchObject({
				_tag: 'StatementRequestError',
				delivery: 'never-sent',
				cause: {
					path: 'request.body',
					cause: {
						reason: 'query-body-too-large',
						bytes: first.size,
						limit: first.size - 1,
					},
				},
			});
			expect(seen).toHaveLength(2);
		} finally {
			await close();
		}
	});
	it('rejects a single giant row before the first write and reports the unsent tail after a committed prefix', async () => {
		const { client, seen, close } = await rpc();
		try {
			const large = '界'.repeat(1000);
			const options = {
				over: 'rows',
				chunk: 1,
				maxRequestBytes: 256,
			} as const;
			const [refusal, attempts] = await Effect.runPromise(
				timed(
					Effect.flip(
						client.bulk(rows, { ...input, rows: [large] }, options),
					),
				),
			);
			expect(refusal).toMatchObject({ delivery: 'never-sent' });
			expect(attempts).toEqual([]);
			expect(seen).toHaveLength(0);
			const outcomes: BulkOutcome[] = [];
			const failed = await flip(
				client.bulk(
					rows,
					{ ...input, rows: ['one', large, 'last'] },
					{
						...options,
						atomic: false,
						onOutcome: (value) =>
							Effect.sync(() => {
								outcomes.push(value);
							}),
					},
				),
			);
			expect(seen).toHaveLength(1);
			expect(outcomes).toEqual([
				{
					rowsCommitted: 1,
					chunksCommitted: 1,
					rowsUnsent: 2,
					rowsFailed: 0,
					rowsUncertain: 0,
					interrupted: false,
				},
			]);
			expect(failed).toMatchObject({
				_tag: 'BulkWriteError',
				chunk: 1,
				outcome: outcomes[0],
				cause: { delivery: 'never-sent' },
			});
		} finally {
			await close();
		}
	});
	it.each([
		'iterator',
		'stream',
	])('bounds an unsized atomic %s, closes at row limit + 1 and never sends', async (kind) => {
		const { client, seen, close } = await rpc();
		let pulls = 0,
			closed = 0;
		function* produce() {
			try {
				for (;;) {
					if (++pulls > 4) throw new Error('over-pull');
					yield 'one';
				}
			} finally {
				closed++;
			}
		}
		const source = () =>
			kind === 'stream'
				? Stream.unwrap(
						Effect.map(
							Effect.acquireRelease(
								Effect.sync(() => produce()),
								(iterator) =>
									Effect.sync(() => {
										iterator.return(undefined);
									}),
							),
							(iterator) =>
								Stream.fromIterable(iterator, { chunkSize: 1 }),
						),
					)
				: produce();
		const send = (maxAtomicRows?: number) =>
			client.bulk(
				rows,
				{ ...input, rows: source() },
				{
					over: 'rows',
					chunk: 8,
					maxRequestBytes: 4096,
					...(maxAtomicRows === undefined ? {} : { maxAtomicRows }),
				},
			);
		try {
			expect(await flip(send())).toMatchObject({
				_tag: 'StatementScopeError',
			});
			expect(pulls).toBe(0);
			expect(await flip(send(3))).toMatchObject({
				_tag: 'StatementScopeError',
			});
			expect({ pulls, closed, requests: seen.length }).toEqual({
				pulls: 4,
				closed: 1,
				requests: 0,
			});
		} finally {
			await close();
		}
	});
	it('keeps a one-shot source behind the byte check, closes it and reports an unknown tail', async () => {
		const { client, seen, close } = await rpc();
		let pulls = 0,
			closed = 0;
		function* produce() {
			try {
				for (const row of ['small', '界'.repeat(200), 'last']) {
					pulls++;
					yield row;
				}
			} finally {
				closed++;
			}
		}
		const reports: BulkOutcome[] = [];
		try {
			const options = {
				over: 'rows',
				chunk: 1,
				atomic: false,
				maxRequestBytes: 256,
				onOutcome: (value: BulkOutcome) =>
					Effect.sync(() => {
						reports.push(value);
					}),
			} as const;
			const error = await flip(
				client.bulk(rows, { ...input, rows: produce() }, options),
			);
			expect(error).toMatchObject({ cause: { delivery: 'never-sent' } });
			expect({ pulls, closed, sends: seen.length }).toEqual({
				pulls: 2,
				closed: 1,
				sends: 1,
			});
			expect(reports[0]).toMatchObject({
				rowsCommitted: 1,
				rowsUnsent: undefined,
				rowsUncertain: 0,
			});
			await Effect.runPromise(
				client.bulk(
					rows,
					{ ...input, rows: Stream.make('one', 'two') },
					options,
				),
			);
			expect(reports[1]).toEqual({
				rowsCommitted: 2,
				chunksCommitted: 2,
				rowsUnsent: 0,
				rowsFailed: 0,
				rowsUncertain: 0,
				interrupted: false,
			});
		} finally {
			await close();
		}
	});
	it('refuses oversize sized input and invalid limits before iteration', async () => {
		const { client, seen, close } = await rpc();
		let pulls = 0;
		const measured = [...input.rows];
		Object.defineProperty(measured, Symbol.iterator, {
			value: function* () {
				pulls++;
				yield 'one';
			},
		});
		try {
			for (const maxRequestBytes of [0, -1, Number.NaN, 1.5, 256]) {
				const error = await flip(
					client.bulk(
						rows,
						{ ...input, rows: measured },
						{ over: 'rows', maxRequestBytes, maxAtomicRows: 2 },
					),
				);
				expect(error).toMatchObject({ _tag: 'StatementScopeError' });
			}
			expect({ pulls, requests: seen.length }).toEqual({
				pulls: 0,
				requests: 0,
			});
		} finally {
			await close();
		}
	});
});

it.each([
	'grow',
	'shrink',
] as const)('stops a %sing sized source before dispatching another chunk', async (change) => {
	const { client, seen, close } = await rpc();
	const values = ['one', 'two'];
	const progress: unknown[] = [];
	const outcomes: BulkOutcome[] = [];
	try {
		const error = await flip(
			client.bulk(
				rows,
				{ ...input, rows: values },
				{
					over: 'rows',
					atomic: false,
					chunk: 1,
					maxRequestBytes: 512,
					onProgress: (p) =>
						Effect.sync(() => {
							progress.push(p);
							if (p.rows === 1) {
								if (change === 'grow')
									values.push('unexpected', 'x'.repeat(4096));
								else values.splice(1);
							}
						}),
					onOutcome: (p) =>
						Effect.sync(() => {
							outcomes.push(p);
						}),
				},
			),
		);
		expect(error).toMatchObject({
			_tag: 'BulkWriteError',
			cause: { _tag: 'StatementScopeError' },
			chunk: 1,
			rowsCommitted: 1,
			chunksCommitted: 1,
			outcome: outcomes[0],
		});
		expect(seen).toHaveLength(1);
		expect(progress).toEqual([{ rows: 1, chunks: 1, total: 2 }]);
		expect(outcomes).toEqual([
			{
				rowsCommitted: 1,
				chunksCommitted: 1,
				rowsFailed: 0,
				rowsUncertain: 0,
				rowsUnsent: 1,
				interrupted: false,
			},
		]);
	} finally {
		await close();
	}
});

it.each([
	true,
	false,
])('keeps chunk membership private from a beforeChunk callback (atomic %s)', async (atomic) => {
	const { client, seen, close } = await rpc();
	const reports: BulkOutcome[] = [];
	try {
		const result = await Effect.runPromise(
			client.bulk(
				rows,
				{ ...input, rows: ['one', 'two'] },
				{
					over: 'rows',
					atomic,
					chunk: 1,
					maxRequestBytes: 4096,
					...(atomic
						? { maxAtomicRows: 2 }
						: {
								onOutcome: (v: BulkOutcome) =>
									Effect.sync(() => {
										reports.push(v);
									}),
							}),
					beforeChunk: ({ rows }) =>
						Effect.sync(() => {
							Array.prototype.push.call(rows, 'unexpected');
						}),
				},
			),
		);
		expect(result).toEqual({
			chunks: 2,
			rows: 2,
			results: [['one'], ['two']],
		});
		expect(seen).toHaveLength(atomic ? 1 : 2);
		if (!atomic)
			expect(reports).toEqual([
				{
					rowsCommitted: 2,
					chunksCommitted: 2,
					rowsFailed: 0,
					rowsUncertain: 0,
					rowsUnsent: 0,
					interrupted: false,
				},
			]);
	} finally {
		await close();
	}
});

it.each([
	true,
	false,
])('checks the actual iterator against its advertised size (atomic %s)', async (atomic) => {
	const { client, seen, close } = await rpc();
	try {
		for (const length of [0, 1, 3, 100]) {
			const measured = ['a', 'b'];
			let pulls = 0,
				closed = 0;
			Object.defineProperty(measured, Symbol.iterator, {
				value: function* () {
					try {
						for (let i = 0; i < length; i++) {
							pulls++;
							yield String(i);
						}
					} finally {
						closed++;
					}
				},
			});
			const error = await flip(
				client.bulk(
					rows,
					{ ...input, rows: measured },
					{
						over: 'rows',
						chunk: 32,
						atomic,
						maxRequestBytes: 4096,
						...(atomic && { maxAtomicRows: 30 }),
					},
				),
			);
			expect(error).toMatchObject(
				atomic
					? { _tag: 'StatementScopeError' }
					: {
							_tag: 'BulkWriteError',
							chunk: 0,
							cause: { _tag: 'StatementScopeError' },
							outcome: { rowsCommitted: 0, rowsUnsent: 2 },
						},
			);
			expect({ pulls, closed, sends: seen.length }).toEqual({
				pulls: Math.min(3, length),
				closed: 1,
				sends: 0,
			});
		}
	} finally {
		await close();
	}
});

it('keeps an interrupted unsized iterator lazy, reports an unknown tail and closes once', async () => {
	const { client, seen, close } = await rpc();
	const reports: BulkOutcome[] = [];
	let pulls = 0,
		closed = 0;
	function* produce() {
		try {
			for (const value of input.rows) {
				pulls++;
				yield value;
			}
		} finally {
			closed++;
		}
	}
	try {
		await Effect.runPromise(
			Effect.gen(function* () {
				const paused = yield* Deferred.make<void>();
				const fiber = yield* Effect.forkChild(
					client.bulk(
						rows,
						{ ...input, rows: produce() },
						{
							over: 'rows',
							atomic: false,
							chunk: 1,
							maxRequestBytes: 4096,
							onProgress: () =>
								Effect.andThen(
									Deferred.succeed(paused, undefined),
									Effect.never,
								),
							onOutcome: (v) =>
								Effect.sync(() => {
									reports.push(v);
								}),
						},
					),
				);
				yield* Deferred.await(paused);
				yield* Fiber.interrupt(fiber);
			}),
		);
		expect({ pulls, closed, sends: seen.length }).toEqual({
			pulls: 1,
			closed: 1,
			sends: 1,
		});
		expect(reports).toEqual([
			{
				chunksCommitted: 1,
				rowsCommitted: 1,
				rowsFailed: 0,
				rowsUncertain: 0,
				rowsUnsent: undefined,
				interrupted: true,
			},
		]);
	} finally {
		await close();
	}
});

it('reports the committed prefix even without onOutcome when a later chunk ends early', async () => {
	const { client, seen, close } = await rpc();
	const measured = ['a', 'b', 'c', 'd'];
	Object.defineProperty(measured, Symbol.iterator, {
		value: function* () {
			yield 'a';
			yield 'b';
			yield 'c';
		},
	});
	try {
		const error = await flip(
			client.bulk(
				rows,
				{ ...input, rows: measured },
				{
					over: 'rows',
					chunk: 2,
					atomic: false,
					maxRequestBytes: 4096,
				},
			),
		);
		expect(seen).toHaveLength(1);
		expect(error).toMatchObject({
			_tag: 'BulkWriteError',
			cause: { _tag: 'StatementScopeError' },
			chunk: 1,
			rowsCommitted: 2,
			chunksCommitted: 1,
			outcome: {
				rowsCommitted: 2,
				chunksCommitted: 1,
				rowsUnsent: 2,
				rowsFailed: 0,
				rowsUncertain: 0,
				interrupted: false,
			},
		});
	} finally {
		await close();
	}
});

it('captures inherited HTTP options and preserves hook receivers before pulling', async () => {
	const { client, seen, close } = await rpc();
	class Options {
		readonly over = 'rows';
		readonly chunk = 1;
		readonly maxRequestBytes = 512;
		readonly #rows: number[] = [];
		get atomic() {
			return false;
		}
		get progress() {
			return this.#rows;
		}
		onProgress(value: { readonly rows: number }) {
			return Effect.sync(() => {
				this.#rows.push(value.rows);
			});
		}
	}
	try {
		const options = new Options();
		const write = client.bulk(rows, input, options);
		Object.defineProperty(options, 'atomic', { value: true });
		await Effect.runPromise(write);
		expect(options.progress).toEqual([1, 2, 3]);
		expect(seen).toHaveLength(3);
	} finally {
		await close();
	}
});
