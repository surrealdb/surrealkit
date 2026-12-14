import { Deferred, Effect, Fiber, Schedule, Schema, Stream } from 'effect';
import { SurrealCallTerminatedError, SurrealQueryError } from 'surrealdb';
import { describe, expect, it } from 'vitest';
import { makeWith } from '../src/client/client.js';
import {
	type BulkOutcome,
	StatementConflict,
	StatementScopeError,
	SurrealClient,
	TransactionOutcomeUnknown,
	withTransaction,
} from '../src/client/index.js';
import { make } from '../src/statement/index.js';
import { scriptedTransport } from '../src/testing/fake.js';
import { fake } from '../src/testing/index.js';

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
const scripted = () =>
	scriptedTransport({
		textRows: (bindings: Readonly<Record<string, unknown>>) =>
			bindings.rows,
	}).transport;
describe('partial outcomes', () => {
	it.each([
		'rejection',
		'lost',
		'decode',
	])('reports the current chunk on %s without replay', async (kind) => {
		let calls = 0;
		const transport = scripted();
		const client = makeWith({
			...transport,
			collect: async (request, signal) => {
				if (++calls === 1) return transport.collect(request, signal);
				if (kind === 'decode') return [false];
				if (kind === 'lost')
					throw new SurrealCallTerminatedError({
						method: 'query',
						reason: 'disconnected',
					});
				throw new SurrealQueryError({
					code: -32000,
					details: undefined,
					statement: 0,
					message: 'not accepted',
				});
			},
		});
		const error = await flip(
			client.bulk(rows, input, {
				over: 'rows',
				chunk: 1,
				atomic: false,
				retry: Schedule.recurs(2),
			}),
		);
		expect(calls).toBe(2);
		expect(error).toMatchObject({
			rowsCommitted: 1,
			outcome: {
				rowsCommitted: kind === 'decode' ? 2 : 1,
				rowsFailed: kind === 'rejection' ? 1 : 0,
				rowsUncertain: kind === 'lost' ? 1 : 0,
				rowsUnsent: 1,
			},
		});
	});
	it('does not treat caller-created statement conflicts as proof of a rollback', async () => {
		let calls = 0;
		const stopped = new StatementConflict({
			statement: 'caller',
			message: 'stop',
			cause: undefined,
		});
		const client = makeWith({
			...scripted(),
			collect: async () => {
				calls++;
				throw stopped;
			},
		});
		const error = await flip(
			client.bulk(rows, input, {
				over: 'rows',
				chunk: 1,
				atomic: false,
				retry: Schedule.recurs(3),
			}),
		);
		expect(calls).toBe(1);
		expect(error).toMatchObject({
			cause: stopped,
			outcome: { rowsCommitted: 0, rowsUncertain: 1, rowsUnsent: 2 },
		});
	});
	it('preserves an unacknowledged multi-slot chunk and the exact confirmed prefix', async () => {
		let calls = 0;
		const statement = make({
			...rows,
			sql: 'LET $v=$rows; $v;',
			slots: 2,
			valueSlot: 2,
			defines: ['v'],
		});
		const transport = scripted();
		const client = makeWith({
			...transport,
			collect: async (request, signal) => {
				if (++calls === 1) return transport.collect(request, signal);
				throw new SurrealCallTerminatedError({
					method: 'query',
					reason: 'closed',
				});
			},
		});
		const outcomes: BulkOutcome[] = [];
		const error = await flip(
			client.bulk(statement, input, {
				over: 'rows',
				chunk: 1,
				atomic: false,
				onOutcome: (v) =>
					Effect.sync(() => {
						outcomes.push(v);
					}),
			}),
		);
		expect(error).toBeInstanceOf(TransactionOutcomeUnknown);
		expect(outcomes).toEqual([
			{
				rowsCommitted: 1,
				chunksCommitted: 1,
				rowsUncertain: 1,
				rowsFailed: 0,
				rowsUnsent: 1,
				interrupted: false,
			},
		]);
	});
	it.each([
		'before',
		'during',
	])('joins the cancellation report %s the second chunk', async (stage) => {
		const outcomes: BulkOutcome[] = [];
		let sends = 0;
		await Effect.runPromise(
			Effect.gen(function* () {
				const reached = yield* Deferred.make<void>();
				const wait = Effect.andThen(
					Deferred.succeed(reached, undefined),
					Effect.never,
				);
				const transport = scripted();
				const client = makeWith({
					...transport,
					collect: (request, signal) =>
						++sends === 2
							? Effect.runPromise(wait, { signal })
							: transport.collect(request, signal),
				});
				const fiber = yield* Effect.forkChild(
					client.bulk(rows, input, {
						over: 'rows',
						chunk: 1,
						atomic: false,
						beforeChunk: ({ index }) =>
							index === 1 && stage === 'before'
								? wait
								: Effect.void,
						onOutcome: (value) =>
							Effect.sync(() => {
								outcomes.push(value);
							}),
					}),
				);
				yield* Deferred.await(reached);
				yield* Fiber.interrupt(fiber);
			}),
		);
		expect(sends).toBe(stage === 'during' ? 2 : 1);
		expect(outcomes).toEqual([
			{
				chunksCommitted: 1,
				rowsCommitted: 1,
				rowsFailed: 0,
				rowsUncertain: stage === 'during' ? 1 : 0,
				rowsUnsent: stage === 'during' ? 1 : 2,
				interrupted: true,
			},
		]);
	});
});
it('preserves a producer or callback error even if it has the same tag as a size mismatch', async () => {
	const client = makeWith(scripted());
	const error = new StatementScopeError({
		statement: 'caller',
		message: 'stop',
	});
	const stop = Effect.fail(error);
	const options = { over: 'rows', atomic: false, chunk: 1 } as const;
	expect(
		await flip(
			client.bulk(rows, input, { ...options, beforeChunk: () => stop }),
		),
	).toBe(error);
	const source = Stream.concat(Stream.make('a'), Stream.fail(error));
	expect(
		await flip(client.bulk(rows, { ...input, rows: source }, options)),
	).toBe(error);
});

it.each([
	'grow',
	'shrink',
] as const)('checks the initial size of a collection that can %s', async (change) => {
	const source = new Set(['one', 'two']);
	const client = fake({
		textRows: (vars: Readonly<Record<string, unknown>>) => vars.rows,
	});
	const reports: BulkOutcome[] = [];
	const error = await flip(
		client.bulk(
			rows,
			{ ...input, rows: source },
			{
				over: 'rows',
				chunk: 1,
				atomic: false,
				onProgress: () =>
					Effect.sync(() => {
						if (change === 'grow') source.add('three');
						else source.delete('two');
					}),
				onOutcome: (value) =>
					Effect.sync(() => {
						reports.push(value);
					}),
			},
		),
	);
	expect(client.calls).toHaveLength(1);
	expect(error).toMatchObject({
		_tag: 'BulkWriteError',
		chunk: 1,
		cause: { _tag: 'StatementScopeError' },
		outcome: { rowsCommitted: 1, rowsUnsent: 1 },
	});
	expect(reports).toHaveLength(1);
	expect(error).toMatchObject({ outcome: reports[0] });
});

it('keeps chunk membership private and pulls future values lazily', async () => {
	const source = ['one', 'two'];
	const client = fake({
		textRows: (vars: Readonly<Record<string, unknown>>) => vars.rows,
	});
	const result = await Effect.runPromise(
		client.bulk(
			rows,
			{ ...input, rows: source },
			{
				over: 'rows',
				chunk: 1,
				atomic: false,
				beforeChunk: ({ rows }) =>
					Effect.sync(() => {
						Array.prototype.push.call(rows, 'extra');
					}),
				onProgress: () =>
					Effect.sync(() => {
						source[1] = 'changed';
					}),
			},
		),
	);
	expect(result).toEqual({
		chunks: 2,
		rows: 2,
		results: [['one'], ['changed']],
	});
});

it('a producer cannot switch a prepared atomic write to independent commits', async () => {
	const client = fake({
		textRows: (vars: Readonly<Record<string, unknown>>) => vars.rows,
	});
	const options = { over: 'rows' as const, atomic: true, chunk: 1 };
	function* produce() {
		options.atomic = false;
		yield 'one';
		yield 'two';
	}
	const prepared = client.bulk(rows, { ...input, rows: produce() }, options);
	await Effect.runPromise(prepared);
	expect(client.calls.map((x) => x.statement)).toEqual([
		'begin',
		'textRows',
		'textRows',
		'commit',
	]);
});

it('captures a transaction policy from a prototype getter exactly once', async () => {
	let reads = 0;
	class Options {
		readonly over = 'rows';
		readonly chunk = 1;
		get atomic() {
			reads++;
			return false;
		}
	}
	const client = fake({
		textRows: (vars: Readonly<Record<string, unknown>>) => vars.rows,
	});
	await Effect.runPromise(client.bulk(rows, input, new Options()));
	expect(client.calls.map((x) => x.statement)).toEqual([
		'textRows',
		'textRows',
		'textRows',
	]);
	expect(reads).toBe(1);
});

it('preserves hook methods and their original receiver', async () => {
	const stopped = new Error('stopped');
	class Options {
		readonly over = 'rows';
		readonly atomic = false;
		readonly reports: BulkOutcome[] = [];
		readonly #failure = stopped;
		beforeChunk() {
			return Effect.fail(this.#failure);
		}
		onOutcome(report: BulkOutcome) {
			return Effect.sync(() => {
				this.reports.push(report);
			});
		}
	}
	const options = new Options();
	const client = fake({
		textRows: (vars: Readonly<Record<string, unknown>>) => vars.rows,
	});
	expect(await flip(client.bulk(rows, input, options))).toBe(stopped);
	expect(client.calls).toHaveLength(0);
	expect(options.reports).toMatchObject([
		{ rowsCommitted: 0, rowsUnsent: 3 },
	]);
});

it('keeps a hook on the transaction client in context and cancels on refusal', async () => {
	const stopped = new Error('stop');
	class Options {
		readonly over = 'rows';
		readonly #failure = stopped;
		beforeChunk() {
			return Effect.fail(this.#failure);
		}
	}
	const client = fake({
		textRows: (vars: Readonly<Record<string, unknown>>) => vars.rows,
	});
	const program = withTransaction(
		Effect.flatMap(SurrealClient, (tx) =>
			tx.bulk(rows, input, new Options()),
		),
	).pipe(Effect.provideService(SurrealClient, client));
	expect(await flip(program)).toBe(stopped);
	expect(client.calls.map((x) => x.statement)).toEqual(['begin', 'cancel']);
});
