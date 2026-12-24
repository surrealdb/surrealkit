/**
 * `effect-surrealkit/testing`: the memory database (always the embedded
 * engine), and record users, index expectations and the scripted client
 * against the suite's engine, so they run on both engine lanes.
 */
import { Effect, Layer, Schedule, Schema } from 'effect';
import * as SurrealSchema from 'effect-surrealkit';
import { DateTime, Surreal } from 'surrealdb';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

import {
	type Bound,
	bind,
	layer,
	make as makeClient,
	run,
	StatementConflict,
	StatementDecodeError,
	StatementEncodeError,
	StatementRequestError,
	StatementThrown,
	SurrealClient,
	transaction,
} from '../src/client/index.js';
import {
	type AnyStatement,
	and,
	eq,
	gte,
	idRange,
	lt,
	make,
	param,
	part,
	readAs,
	select,
	sequence,
} from '../src/statement/index.js';
import {
	checkConstraintErrors,
	conflict,
	expectIndex,
	expectKeyRange,
	expectNoIndex,
	explain,
	failure,
	fake,
	IndexExpectationError,
	KeyRangeExpectationError,
	keyRangesOf,
	loadSchema,
	memoryLayer,
	recordExists,
	recordUser,
	result,
	type TestDatabase,
	thrown,
} from '../src/testing/index.js';
import { type Engine, engineConfigured, startEngine } from './engine.js';
import { recordUserLayer } from './record-session.js';

const PersonId = SurrealSchema.RecordIdFor('person');
const PersonTable = {
	name: 'person',
	schemafull: true,
	id: PersonId,
	select: Schema.Struct({
		id: PersonId,
		email: SurrealSchema.String,
		name: SurrealSchema.String,
		age: SurrealSchema.Int,
	}),
} as const;

const schema = `
	DEFINE TABLE person SCHEMAFULL
		PERMISSIONS FOR select WHERE $auth = NONE OR age >= 18 FOR create, update, delete NONE;
	DEFINE FIELD email ON person TYPE string
		PERMISSIONS FOR select WHERE $auth = NONE;
	DEFINE FIELD name ON person TYPE string;
	DEFINE FIELD age ON person TYPE int;
	DEFINE INDEX person_email ON person FIELDS email UNIQUE;
	DEFINE INDEX person_age ON person FIELDS age;
	DEFINE TABLE account SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth.id;
	DEFINE FIELD name ON account TYPE string;
	DEFINE ACCESS user ON DATABASE TYPE RECORD
		SIGNUP (CREATE account SET name = $name)
		SIGNIN (SELECT * FROM account WHERE name = $name);
	CREATE person:ann SET email = 'ann@example.com', name = 'Ann', age = 30;
	CREATE person:kit SET email = 'kit@example.com', name = 'Kit', age = 12;
`;

const everyone = select(PersonTable)
	.project((row) => ({ name: row.name }))
	.build('everyone');
const byEmail = select(PersonTable)
	.where((row) => eq(row.email, param('email', SurrealSchema.String)))
	.build('by email');
const byName = select(PersonTable)
	.where((row) => eq(row.name, param('name', SurrealSchema.String)))
	.build('by name');

const failureOf = <A, E>(effect: Effect.Effect<A, E>) =>
	Effect.runPromise(Effect.flip(effect));

describe('memoryLayer', () => {
	it('gives a SurrealClient over an in-memory database with its schema loaded', async () => {
		const names = await Effect.runPromise(
			Effect.gen(function* () {
				yield* loadSchema(
					"CREATE person:lee SET email = 'lee@example.com', name = 'Lee', age = 41;",
				);
				return yield* run(everyone);
			}).pipe(Effect.provide(memoryLayer({ schema }))),
		);
		expect(names.map(({ name }) => name).sort()).toEqual([
			'Ann',
			'Kit',
			'Lee',
		]);
	});

	it('is a database of its own each time', async () => {
		const count = await Effect.runPromise(
			run(everyone).pipe(
				Effect.provide(memoryLayer({ schema: 'DEFINE TABLE person;' })),
			),
		);
		expect(count).toEqual([]);
	});

	it('reports schema text the engine refuses as a TestingError', async () => {
		const error = await failureOf(
			Effect.scoped(
				Layer.build(memoryLayer({ schema: 'DEFINE TABLE;' })),
			),
		);
		expect(error._tag).toBe('TestingError');
		expect(error.message).toMatch(/^the schema text failed: /u);
	});
});

describe.skipIf(!engineConfigured)('against the engine', () => {
	let engine: Engine;
	let database: Layer.Layer<TestDatabase | SurrealClient>;

	beforeAll(async () => {
		engine = await startEngine();
		await engine.db.query(schema);
		database = recordUserLayer(engine);
	});
	afterAll(async () => {
		await engine?.stop();
	});

	const runHere = <A, E>(
		effect: Effect.Effect<A, E, TestDatabase | SurrealClient>,
	) => Effect.runPromise(effect.pipe(Effect.provide(database)));

	describe('recordUser', () => {
		it('signs a record user up and runs statements as that session', async () => {
			// What the session may read: adults only, and never the email.
			const Visible = readAs(
				PersonTable,
				Schema.Struct({
					id: PersonId,
					name: SurrealSchema.String,
					email: Schema.optionalKey(SurrealSchema.String),
					age: SurrealSchema.Int,
				}),
			);
			const visible = select(Visible).build('visible people');
			const { asRoot, asUser, session } = await runHere(
				Effect.scoped(
					Effect.gen(function* () {
						const user = yield* recordUser({
							access: 'user',
							variables: { name: 'dee' },
						});
						return {
							session: user.session,
							asRoot: yield* run(visible),
							asUser: yield* user.client.run(visible),
						};
					}),
				),
			);
			expect(asRoot.map(({ name }) => name).sort()).toEqual([
				'Ann',
				'Kit',
			]);
			expect(asRoot.every(({ email }) => email !== undefined)).toBe(true);
			expect(asUser).toEqual([
				{ id: expect.anything(), name: 'Ann', age: 30 },
			]);
			// The session closed with the scope: the SDK refuses its calls.
			await expect(
				Promise.resolve(
					session.runEffect(
						Effect.flatMap(Effect.service(Surreal), (db) =>
							db.query('RETURN 1;'),
						),
					),
				),
			).rejects.toMatchObject(
				engine.transport === 'http'
					? {}
					: { _tag: 'SurrealUsageError' },
			);
			expect(await runHere(run(visible))).toEqual(asRoot);
		});

		it('reports an access method the engine refuses as a TestingError', async () => {
			const error = await Effect.runPromise(
				Effect.flip(
					Effect.scoped(recordUser({ access: 'nobody' })).pipe(
						Effect.provide(database),
					),
				),
			);
			expect(error._tag).toBe('TestingError');
			expect(error.message).toMatch(/through `nobody`/u);
		});
	});

	describe('EXPLAIN', () => {
		// What `SELECT … EXPLAIN` answers for each builder shape, on this engine.
		it.each([
			[
				'= on a unique index',
				byEmail,
				{ email: 'ann@example.com' },
				['person_email'],
			],
			[
				'a range, with ORDER BY and LIMIT',
				select(PersonTable)
					.where((row) =>
						gte(row.age, param('minimum', SurrealSchema.Int)),
					)
					.orderBy((row) => row.age)
					.limit(1)
					.build('oldest first'),
				{ minimum: 18 },
				['person_age'],
			],
			[
				'a projection',
				select(PersonTable)
					.where((row) =>
						eq(row.email, param('email', SurrealSchema.String)),
					)
					.project((row) => ({ id: row.id, name: row.name }))
					.build('projected'),
				{ email: 'ann@example.com' },
				['person_email'],
			],
			[
				'SELECT VALUE … FROM ONLY',
				select(PersonTable)
					.where((row) =>
						eq(row.email, param('email', SurrealSchema.String)),
					)
					.value((row) => row.name)
					.only()
					.build('one name'),
				{ email: 'ann@example.com' },
				['person_email'],
			],
			[
				'an indexed and an unindexed condition',
				select(PersonTable)
					.where((row) =>
						and(
							eq(row.email, param('email', SurrealSchema.String)),
							eq(row.name, param('name', SurrealSchema.String)),
						),
					)
					.build('both'),
				{ email: 'ann@example.com', name: 'Ann' },
				['person_email'],
			],
			['a table scan', byName, { name: 'Ann' }, []],
		] satisfies ReadonlyArray<
			readonly [
				string,
				AnyStatement,
				Readonly<Record<string, unknown>>,
				ReadonlyArray<string>,
			]
		>)('%s', async (_, statement, input, indexes) => {
			const planned = await runHere(
				explain(statement as AnyStatement, input as never),
			);
			expect(planned.indexes).toEqual(indexes);
			// One root node: `SelectProject`, `ProjectValue` or, for ONLY,
			// `UnwrapExactlyOne` around one.
			expect(planned.plan).toEqual(
				expect.objectContaining({ operator: expect.any(String) }),
			);
		});

		it('expectIndex and expectNoIndex read the plan', async () => {
			await runHere(
				Effect.all([
					expectIndex(
						byEmail,
						{ email: 'ann@example.com' },
						'person_email',
					),
					expectNoIndex(
						byEmail,
						{ email: 'ann@example.com' },
						'person_age',
					),
					expectNoIndex(byName, { name: 'Ann' }, 'person_email'),
				]),
			);
			const missed = await Effect.runPromise(
				Effect.flip(
					expectIndex(byName, { name: 'Ann' }, 'person_email').pipe(
						Effect.provide(database),
					),
				),
			);
			expect(missed).toBeInstanceOf(IndexExpectationError);
			expect(missed).toMatchObject({
				statement: 'by name',
				index: 'person_email',
				expected: 'used',
				used: [],
				message:
					'`by name` does not read the index `person_email`; its plan reads no index',
			});
			const used = await Effect.runPromise(
				Effect.flip(
					expectNoIndex(byEmail, { email: 'x' }, 'person_email').pipe(
						Effect.provide(database),
					),
				),
			);
			expect(used).toMatchObject({
				expected: 'unused',
				used: ['person_email'],
				message: '`by email` reads the index `person_email`',
			});
		});

		it('takes only a single SELECT', async () => {
			const write = make({
				name: 'write',
				sql: 'CREATE person:x SET name = "x";',
				params: {},
				result: Schema.Unknown,
			});
			const exit = await Effect.runPromiseExit(
				expectIndex(write, {}, 'person_email').pipe(
					Effect.provide(database),
				),
			);
			expect(String(exit)).toMatch(/`write` is not a single SELECT/u);
		});
	});

	describe('key ranges', () => {
		// A table whose record id names its parts, which SurrealDB 4.0 reads
		// by a range of its record ids. SurrealDB 3.3 does not parse the
		// definition, so everything about it is in the 4.0 branches.
		const ReadingId = SurrealSchema.RecordIdFor('reading', {
			key: Schema.Tuple([SurrealSchema.String, SurrealSchema.DateTime]),
		});
		const ReadingTable = {
			name: 'reading',
			schemafull: true,
			id: ReadingId,
			select: Schema.Struct({
				id: ReadingId,
				city: SurrealSchema.String,
				at: SurrealSchema.DateTime,
				celsius: SurrealSchema.Float,
			}),
		} as const;
		const city = param('city', SurrealSchema.String);
		const start = param('start', SurrealSchema.DateTime);
		const end = param('end', SurrealSchema.DateTime);
		const inCity = select(ReadingTable)
			.where((row) => eq(row.city, city))
			.build('readings of a city');
		const inCityBetween = select(ReadingTable)
			.where((row) =>
				and(eq(row.city, city), gte(row.at, start), lt(row.at, end)),
			)
			.build('readings of a city between');
		const since = select(ReadingTable)
			.where((row) => gte(row.at, start))
			.build('readings since');
		const span = select(
			ReadingTable,
			idRange(ReadingTable, { from: [city, start], to: [city, end] }),
		).build('readings of a span');
		const input = {
			city: 'London',
			start: new DateTime('2026-01-01T00:00:00Z'),
			end: new DateTime('2027-01-01T00:00:00Z'),
		};

		beforeAll(async () => {
			if (engine.majorVersion < 4) return;
			await engine.db.query(`
				DEFINE TABLE reading SCHEMAFULL;
				DEFINE FIELD id ON reading TYPE [city: string, at: datetime];
				DEFINE FIELD celsius ON reading TYPE float;
				CREATE reading:['London', d'2026-03-01T00:00:00Z'] SET celsius = 9.5;
			`);
		});

		it('a condition that fixes the leading parts of a named record id plans as a KeyRangeScan of the table', async () => {
			if (engine.majorVersion < 4) return;
			const fixed = await runHere(explain(inCity, { city: 'London' }));
			expect(fixed.keyRanges).toStrictEqual([
				{ table: 'reading', key: "city = 'London'" },
			]);
			expect(fixed.indexes).toStrictEqual([]);
			// The node itself, as SurrealDB 4.0.1 writes it.
			const nodes: Array<unknown> = [];
			const collect = (node: unknown): void => {
				const { operator, attributes, children } = node as {
					readonly operator?: unknown;
					readonly attributes?: unknown;
					readonly children?: ReadonlyArray<unknown>;
				};
				if (operator === 'KeyRangeScan') nodes.push(attributes);
				for (const child of children ?? []) collect(child);
			};
			collect(fixed.plan);
			expect(nodes).toStrictEqual([
				{
					direction: 'Forward',
					key: "city = 'London'",
					residual: 'yes',
					table: 'reading',
				},
			]);

			const bounded = await runHere(explain(inCityBetween, input));
			expect(bounded.keyRanges).toStrictEqual([
				{
					table: 'reading',
					key: "city = 'London'",
					range: "at >= d'2026-01-01T00:00:00Z' AND at < d'2027-01-01T00:00:00Z'",
				},
			]);
			expect(keyRangesOf(bounded.plan)).toStrictEqual(bounded.keyRanges);
		});

		it('expectKeyRange reads the plan, and says what a plan reads instead', async () => {
			// A table with no named id is never read by a key range, on
			// either engine: a scan, or an index.
			for (const [statement, value] of [
				[byName, { name: 'Ann' }],
				[byEmail, { email: 'ann@example.com' }],
			] as const) {
				const error = await Effect.runPromise(
					Effect.flip(
						expectKeyRange(
							statement as AnyStatement,
							value as never,
							'person',
						),
					).pipe(Effect.provide(database)),
				);
				expect(error).toBeInstanceOf(KeyRangeExpectationError);
				expect(error).toMatchObject({
					statement: statement.name,
					table: 'person',
					keyRanges: [],
				});
			}
			if (engine.majorVersion < 4) return;

			await runHere(
				Effect.all([
					expectKeyRange(inCity, { city: 'London' }, 'reading'),
					expectKeyRange(inCityBetween, input, 'reading'),
				]),
			);
			// The range is of another table than the one expected.
			const other = await Effect.runPromise(
				Effect.flip(
					expectKeyRange(inCity, { city: 'London' }, 'person'),
				).pipe(Effect.provide(database)),
			);
			expect(other).toMatchObject({
				table: 'person',
				keyRanges: [{ table: 'reading', key: "city = 'London'" }],
				sources: ['KeyRangeScan'],
			});
			// A condition on the second part alone fixes no leading part.
			const scanned = await Effect.runPromise(
				Effect.flip(
					expectKeyRange(since, { start: input.start }, 'reading'),
				).pipe(Effect.provide(database)),
			);
			expect(scanned).toBeInstanceOf(KeyRangeExpectationError);
			expect(scanned).toMatchObject({
				statement: 'readings since',
				table: 'reading',
				keyRanges: [],
				sources: ['TableScan'],
				message:
					'`readings since` does not read `reading` by a range of its record ids; its plan reads rows from `TableScan`',
			});
			// An index is not a key range.
			expect(
				await Effect.runPromise(
					Effect.flip(
						expectKeyRange(
							byEmail,
							{ email: 'ann@example.com' },
							'person',
						),
					).pipe(Effect.provide(database)),
				),
			).toMatchObject({ sources: ['IndexScan'] });
		});

		it('an id range given as the subject is a runtime value the plan does not describe', async () => {
			if (engine.majorVersion < 4) return;
			const planned = await runHere(explain(span, input));
			expect(planned.keyRanges).toStrictEqual([]);
			expect(
				await Effect.runPromise(
					Effect.flip(expectKeyRange(span, input, 'reading')).pipe(
						Effect.provide(database),
					),
				),
			).toMatchObject({
				sources: ['Values'],
				message:
					'`readings of a span` does not read `reading` by a range of its record ids; its plan reads rows from `Values`',
			});
			// A range written as a literal subject is a `RecordIdScan`.
			const literal = make({
				name: 'people of a range',
				sql: 'SELECT * FROM person:ann..=kit;',
				params: {},
				result: Schema.Unknown,
				writes: false,
			});
			expect(
				await Effect.runPromise(
					Effect.flip(expectKeyRange(literal, {}, 'person')).pipe(
						Effect.provide(database),
					),
				),
			).toMatchObject({ keyRanges: [], sources: ['RecordIdScan'] });
			// It reads the rows of the range all the same.
			expect(
				(await runHere(run(span, input))).map(({ celsius }) => celsius),
			).toStrictEqual([9.5]);
		});
	});

	describe('the scripted client refuses what the SDK refuses', () => {
		const one = make({
			name: 'one',
			sql: 'RETURN 1;',
			params: {},
			result: SurrealSchema.Int,
		});
		const two = make({
			name: 'two',
			sql: 'RETURN 2;',
			params: {},
			result: SurrealSchema.Int,
		});
		const own = make({
			name: 'own',
			sql: 'BEGIN; RETURN 3; COMMIT;',
			params: {},
			slots: 3,
			result: SurrealSchema.Int,
		});

		it.each([
			['a RETURN followed by another statement', [bind(one), bind(two)]],
			['a BEGIN it did not declare', [bind(own)]],
		] satisfies ReadonlyArray<
			readonly [string, ReadonlyArray<Bound>]
		>)('%s', async (_, statements: ReadonlyArray<Bound>) => {
			const scripted = fake({ one: 1, two: 2, own: 3 });
			const real = await failureOf(
				makeClient(engine.db).transaction(statements),
			);
			const fakeError = await failureOf(scripted.transaction(statements));
			expect(real).toBeInstanceOf(StatementRequestError);
			expect(fakeError).toBeInstanceOf(StatementRequestError);
			expect(fakeError.message).toBe(real.message);
			expect(scripted.calls).toEqual([]);
		});
	});
});

describe('fake', () => {
	const guarded = sequence(
		part({
			sql: "IF $name = NONE { THROW 'No name' };",
			free: ['name'],
			throws: ['No name'],
		}),
		part({
			sql: 'SELECT VALUE name FROM person WHERE name = $name;',
			free: ['name'],
		}),
	).define({
		name: 'guarded',
		params: { name: SurrealSchema.String },
		result: Schema.Array(SurrealSchema.String),
	});

	it('answers each statement by name and records its encoded bindings', async () => {
		const client = fake({
			'by email': [],
			guarded: (bindings: Readonly<Record<string, unknown>>) => [
				String(bindings.name),
			],
		});
		const [rows, names] = await Effect.runPromise(
			Effect.all([
				client.run(byEmail, { email: 'a@example.com' }),
				client.run(guarded, { name: 'Ann' }),
			]),
		);
		expect(rows).toEqual([]);
		expect(names).toEqual(['Ann']);
		expect(client.calls).toEqual([
			{ statement: 'by email', bindings: { email: 'a@example.com' } },
			{ statement: 'guarded', bindings: { name: 'Ann' } },
		]);
	});

	it('decodes a canned row with the statement codec', async () => {
		const client = fake({
			everyone: [{ name: 'Ann' }, { name: 'Kit', extra: 1 }],
		});
		const error = await failureOf(client.run(everyone));
		expect(error).toBeInstanceOf(StatementDecodeError);
	});

	it('refuses a binding its codec refuses, sending nothing', async () => {
		const client = fake({ 'by email': [] });
		const error = await failureOf(client.run(byEmail, { email: '\uD800' }));
		expect(error).toBeInstanceOf(StatementEncodeError);
		expect(client.calls).toEqual([]);
	});

	it('raises a THROW, a conflict and a failure as the engine would', async () => {
		let attempts = 0;
		const client = fake({
			guarded: thrown('No name'),
			everyone: () => {
				attempts += 1;
				return attempts < 3 ? conflict() : result([{ name: 'Ann' }]);
			},
			'by name': failure('Parse error'),
		});
		const thrownError = await failureOf(client.run(guarded, { name: 'x' }));
		expect(thrownError).toBeInstanceOf(StatementThrown);
		expect(thrownError).toMatchObject({
			statement: 'guarded',
			reason: 'No name',
		});
		expect('event' in thrownError).toBe(false);
		// The same message from an event that a write of the statement fired.
		const inEvent = await failureOf(
			fake({
				guarded: thrown('No name', { events: ['accept', 'guard'] }),
			}).run(guarded, { name: 'x' }),
		);
		expect(inEvent).toBeInstanceOf(StatementThrown);
		expect(inEvent).toMatchObject({
			statement: 'guarded',
			reason: 'No name',
			event: 'accept',
			events: ['accept', 'guard'],
		});
		expect(
			await Effect.runPromise(
				client.run(everyone, {}, { retry: Schedule.recurs(3) }),
			),
		).toEqual([{ name: 'Ann' }]);
		expect(attempts).toBe(3);
		const conflicted = await failureOf(
			fake({ everyone: conflict() }).run(everyone),
		);
		expect(conflicted).toBeInstanceOf(StatementConflict);
		const failed = await failureOf(client.run(byName, { name: 'x' }));
		expect(failed).toBeInstanceOf(StatementRequestError);
		expect(failed.message).toBe('SurrealDB request failed');
		expect(failed).toHaveProperty('cause.message', 'Parse error');
	});

	it('fails a statement the script does not name', async () => {
		const error = await failureOf(fake({}).run(everyone));
		expect(error).toBeInstanceOf(StatementRequestError);
		expect(error.message).toBe('SurrealDB request failed');
		expect(error).toHaveProperty(
			'cause.message',
			'the scripted client has no reply for `everyone`',
		);
	});

	it('runs a transaction atomically, with the scope rules of the real client', async () => {
		const client = fake({
			everyone: [{ name: 'Ann' }],
			guarded: ['Ann'],
			'by name': [],
		});
		const [people, names] = await Effect.runPromise(
			transaction([bind(everyone), bind(guarded, { name: 'Ann' })]).pipe(
				Effect.provide(Layer.succeed(SurrealClient, client)),
			),
		);
		expect(people).toEqual([{ name: 'Ann' }]);
		expect(names).toEqual(['Ann']);
		expect(client.calls.map((call) => call.transaction)).toEqual([
			'transaction(everyone, guarded)',
			'transaction(everyone, guarded)',
		]);
		const repeated = await Effect.runPromise(
			client.transaction([
				bind(guarded, { name: 'Ann' }),
				bind(byName, { name: 'Kit' }),
			]),
		);
		expect(repeated).toEqual([['Ann'], []]);
		expect(client.calls.slice(-2).map(({ bindings }) => bindings)).toEqual([
			{ name: 'Ann' },
			{ name: 'Kit' },
		]);
	});
});

describe('checkConstraintErrors', () => {
	it('reports what each write failed with when the engine is not read', async () => {
		const client = fake({
			'constraint check setup': result(undefined),
			'constraint check duplicate': failure('a message of another form'),
			'constraint check existing': recordExists(),
			'constraint check cleanup': result(undefined),
		});
		const report = await Effect.runPromise(
			checkConstraintErrors.pipe(
				Effect.provideService(SurrealClient, client),
			),
		);
		expect(report).toStrictEqual({
			indexConflict: false,
			recordExists: true,
			got: {
				duplicate: 'StatementRequestError',
				existing: 'StatementRecordExists',
			},
		});
		expect(client.calls.map((call) => call.statement)).toContain(
			'constraint check cleanup',
		);
	});

	it.skipIf(!engineConfigured)(
		'finds both classified on the engine this suite runs, and leaves no table behind',
		async () => {
			const engine = await startEngine();
			try {
				const report = await Effect.runPromise(
					checkConstraintErrors.pipe(
						Effect.provide(layer(engine.db)),
					),
				);
				expect(report).toStrictEqual({
					indexConflict: true,
					recordExists: true,
					got: {
						duplicate: 'StatementIndexConflict',
						existing: 'StatementRecordExists',
					},
				});
				const [tables] =
					await engine.db.query<[unknown]>('INFO FOR DB;');
				expect(JSON.stringify(tables)).not.toContain(
					'effect_surrealkit_constraint_check',
				);
			} finally {
				await engine.stop();
			}
		},
	);
});
