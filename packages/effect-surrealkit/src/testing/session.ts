import { Effect } from 'effect';
import { BoundQuery, Surreal, SurrealQueryError } from 'surrealdb';

import {
	AnalyzeError,
	DEFAULT_HOLE_DELIMITERS,
	lex,
} from '../analyze/lexer.js';
import type { Queryable } from '../client/client.js';

const forwardData = (
	target: object,
	key: PropertyKey,
	{
		configurable = false,
		enumerable = false,
		writable = false,
	}: PropertyDescriptor,
): PropertyDescriptor => {
	let method: unknown;
	let bound: unknown;
	return {
		configurable,
		enumerable,
		get: () => {
			const value: unknown = Reflect.get(target, key);
			if (typeof value !== 'function') return value;
			if (value !== method) {
				method = value;
				bound = value.bind(target);
			}
			return bound;
		},
		...(writable && {
			set: (value: unknown) => {
				if (!Reflect.set(target, key, value)) {
					throw new TypeError(
						`Cannot write session property ${String(key)}`,
					);
				}
			},
		}),
	};
};

/** Forwards session properties and retains the receiver required by SDK private fields. */
const forward = <T extends object>(target: T, overrides: object): T => {
	const facade = Object.defineProperties(
		{},
		Object.getOwnPropertyDescriptors(overrides),
	);
	for (
		let owner: object | null = target;
		owner !== null && owner !== Object.prototype;
		owner = Object.getPrototypeOf(owner) as object | null
	) {
		for (const key of Reflect.ownKeys(owner)) {
			if (
				(owner !== target && key === 'constructor') ||
				Object.hasOwn(facade, key)
			)
				continue;
			const descriptor = Object.getOwnPropertyDescriptor(owner, key);
			if (descriptor === undefined) continue;
			if ('value' in descriptor) {
				Object.defineProperty(
					facade,
					key,
					forwardData(target, key, descriptor),
				);
				continue;
			}
			if (descriptor.get !== undefined)
				descriptor.get = descriptor.get.bind(target);
			if (descriptor.set !== undefined)
				descriptor.set = descriptor.set.bind(target);
			Object.defineProperty(facade, key, descriptor);
		}
	}
	return facade as T;
};

const server = (message: string) => ({
	code: -32000,
	message,
	statement: undefined,
});

const conflict = () =>
	new SurrealQueryError({
		...server(
			'Transaction conflict: Write conflict, retry the transaction.',
		),
		details: { kind: 'TransactionConflict' },
	});

const notExecuted = () =>
	new SurrealQueryError({
		...server('The query was not executed due to a failed transaction'),
		details: { kind: 'NotExecuted' },
	});

/** The lexical bounds of each slot, including comments before the statement. */
const statementTexts = (sql: string): ReadonlyArray<string> => {
	const { tokens } = lex(sql, DEFAULT_HOLE_DELIMITERS);
	const texts: Array<string> = [];
	let depth = 0;
	let start = 0;
	let hasText = false;
	for (const token of tokens) {
		if (token.kind === 'punct') {
			if (token.value === ';' && depth === 0) {
				if (hasText) texts.push(sql.slice(start, token.end));
				start = token.end;
				hasText = false;
				continue;
			}
			if ('([{'.includes(token.value)) depth++;
			if (')]}'.includes(token.value)) depth--;
		}
		hasText = true;
	}
	if (hasText) texts.push(sql.slice(start));
	return texts;
};

const conflictAnswers = (
	sql: string,
	marker: string,
): ReadonlyArray<{ readonly ok: false; readonly error: SurrealQueryError }> => {
	let texts: ReadonlyArray<string>;
	try {
		texts = statementTexts(sql);
	} catch (cause) {
		if (cause instanceof AnalyzeError)
			return [{ ok: false, error: conflict() }];
		throw cause;
	}
	if (texts.length === 0) return [{ ok: false, error: conflict() }];
	const matching = Math.max(
		0,
		texts.findIndex((text) => text.includes(marker)),
	);
	return texts.map((_, index) => ({
		ok: false,
		error: index === matching ? conflict() : notExecuted(),
	}));
};

const textOf = (query: unknown): string => {
	if (typeof query === 'string') return query;
	if (query instanceof BoundQuery) return query.query;
	if (Array.isArray(query)) return query.map(textOf).join('\n');
	return '';
};

type Connection = Surreal['Service'];

/**
 * Injects the SDK's transaction conflict into the first matching requests.
 * None of an injected request reaches the engine. For per-statement answers,
 * the first matching statement receives the conflict and all other
 * statements report that they did not execute. The count includes matching
 * requests passed through after the injections are exhausted.
 */
export const conflictingSession = <S extends Queryable>(
	session: S,
	options: { readonly marker: string; readonly times: number },
): { readonly session: S; readonly matched: { readonly count: number } } => {
	const { marker, times } = options;
	const matched = { count: 0 };
	const take = () => ++matched.count <= times;
	const matches = (query: unknown) => textOf(query).includes(marker);
	const overrides = (
		db: Connection,
	): Partial<Record<PropertyKey, unknown>> => ({
		query: (query: unknown, options?: unknown) =>
			matches(query) && take()
				? Effect.fail(conflict())
				: Reflect.apply(db.query, db, [query, options]),
		queryAnswers: (query: unknown, options?: unknown) =>
			matches(query) && take()
				? Effect.succeed(conflictAnswers(textOf(query), marker))
				: Reflect.apply(db.queryAnswers, db, [query, options]),
		transaction: (queries: ReadonlyArray<unknown>, options?: unknown) =>
			queries.some(matches) && take()
				? Effect.fail(conflict())
				: Reflect.apply(db.transaction, db, [queries, options]),
	});
	// The SDK's service is frozen: the replaced calls shadow its own on an
	// object that inherits every other member from it.
	const wrap = (db: Connection): Connection =>
		Object.create(
			db,
			Object.fromEntries(
				Object.entries(overrides(db)).map(([key, value]) => [
					key,
					{ value, enumerable: true },
				]),
			),
		) as Connection;
	const runEffect: Queryable['runEffect'] = (program, options) =>
		session.runEffect(
			Effect.flatMap(Effect.service(Surreal), (db) =>
				Effect.provideService(program, Surreal, wrap(db)),
			),
			options,
		);
	return { session: forward(session, { runEffect }), matched };
};
