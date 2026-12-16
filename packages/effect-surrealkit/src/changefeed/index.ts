/** One opt-in, bounded, server-side step. There is no scheduler or LIVE fallback. */
import { Data, Effect, Schema } from 'effect';
import { type CallFailure, equals, Surreal } from 'surrealdb';
import type { Table } from '../emitter/document.js';
import type { Codec } from '../statement/statement.js';
import { type PureTable, storedRow, tableName } from '../statement/table.js';

export interface FeedScope {
	readonly endpoint: string;
	readonly namespace: string;
	readonly database: string;
	readonly principal: string;
	readonly policy: string;
	readonly schemaDigest: string;
	/** Rotate after restoration, feed alteration or table recreation. */
	readonly generation: string;
	readonly consumer: string;
}

export interface Feed<T extends PureTable> {
	readonly table: T;
	/** From the decoded schema document paired with the generated table. */
	readonly definition: Pick<Table, 'name' | 'changefeed'>;
	readonly scope: FeedScope;
	/** The host owns authorization, identity, retention and generation checks. */
	readonly current: () => FeedScope | undefined;
}

export interface Checkpoint {
	readonly format: 1;
	readonly partition: string;
	/** Canonical positive decimal. Never persist a JavaScript number. */
	readonly stamp: string;
}

export type Change<T extends PureTable> =
	| { readonly _tag: 'Upsert'; readonly row: T['select']['Type'] }
	| {
			readonly _tag: 'Delete';
			readonly id: T['id']['Type'];
			readonly original?: T['select']['Type'];
	  };

export interface Commit<T extends PureTable> {
	readonly previous: Checkpoint;
	readonly next: Checkpoint;
	/** All changes for this table at this stamp, in wire order. */
	readonly changes: readonly Change<T>[];
}

export interface CheckpointStore<T extends PureTable, E = never, R = never> {
	readonly load: (partition: string) => Effect.Effect<unknown, E, R>;
	/** Fence authority and atomically apply all changes plus compare-and-swap the checkpoint. */
	readonly commit: (
		batch: Commit<T>,
	) => Effect.Effect<'committed' | 'conflict', E, R>;
}

export class ChangefeedError extends Data.TaggedError('ChangefeedError')<{
	readonly reason:
		| 'unsupported'
		| 'scope'
		| 'uninitialized'
		| 'checkpoint'
		| 'continuity'
		| 'schema'
		| 'malformed'
		| 'conflict';
}> {}

const fail = (reason: ChangefeedError['reason']) =>
	Effect.fail(new ChangefeedError({ reason }));

const key = (scope: FeedScope, table: string) => {
	const fields = [
		scope.endpoint,
		scope.namespace,
		scope.database,
		table,
		scope.principal,
		scope.policy,
		scope.schemaDigest,
		scope.generation,
		scope.consumer,
	];
	return fields.every(
		(value) => typeof value === 'string' && value.trim().length > 0,
	)
		? JSON.stringify(fields)
		: undefined;
};
const stampPattern = /^[1-9][0-9]{0,18}$/u;
const validStamp = (stamp: string) =>
	stampPattern.test(stamp) && BigInt(stamp) <= 9223372036854775807n;

/** Seed only at an independently verified, still retained commit boundary. */
export const checkpoint = (
	scope: FeedScope,
	table: Pick<PureTable, 'name'>,
	stamp: bigint,
): Effect.Effect<Checkpoint, ChangefeedError> => {
	const partition = key(scope, table.name);
	if (!partition) return fail('scope');
	if (typeof stamp !== 'bigint' || !validStamp(String(stamp)))
		return fail('checkpoint');
	return Effect.succeed({ format: 1, partition, stamp: String(stamp) });
};

const persisted = Schema.Struct({
	format: Schema.Literal(1),
	partition: Schema.String,
	stamp: Schema.String,
});
const group = Schema.Struct({
	versionstamp: Schema.Union([Schema.BigInt, Schema.Number]),
	changes: Schema.Array(Schema.Unknown),
});
const page = Schema.Array(group);
const decode = <C extends Codec>(
	codec: C,
	value: unknown,
): Effect.Effect<C['Type'], ChangefeedError> =>
	Schema.decodeUnknownEffect(codec)(value, {
		onExcessProperty: 'error',
	}).pipe(
		Effect.mapError(() => new ChangefeedError({ reason: 'malformed' })),
	);

const asStamp = (v: number | bigint) =>
	(typeof v === 'bigint' || Number.isSafeInteger(v)) && validStamp(String(v))
		? String(v)
		: undefined;
const object = (value: unknown): value is Record<string, unknown> =>
	typeof value === 'object' && value !== null && !Array.isArray(value);

const change = <T extends PureTable>(
	table: T,
	original: boolean,
	value: unknown,
): Effect.Effect<Change<T>, ChangefeedError> => {
	if (!object(value)) return fail('malformed');
	if (Object.hasOwn(value, 'define_table')) return fail('schema');
	const count = Object.keys(value).length;
	const row = storedRow(table);
	if (Object.hasOwn(value, 'delete')) {
		const data = value.delete;
		if (
			count !== 1 ||
			!object(data) ||
			!Object.hasOwn(data, 'id') ||
			Object.keys(data).length !== (original ? 2 : 1)
		)
			return fail('malformed');
		return Effect.gen(function* () {
			const id = yield* decode(table.id, data.id);
			if (!original) return { _tag: 'Delete' as const, id };
			if (!object(data.original) || !equals(data.original.id, data.id))
				return yield* fail('malformed');
			const previous = yield* decode(row, data.original);
			return { _tag: 'Delete' as const, id, original: previous };
		});
	}
	if (!Object.hasOwn(value, 'update')) return fail('malformed');
	const diff = Array.isArray(value.update);
	if (
		diff
			? !original || count !== 2 || !Object.hasOwn(value, 'current')
			: count !== 1
	)
		return fail('malformed');
	// INCLUDE ORIGINAL sends an inverse patch beside the full current row.
	return decode(row, diff ? value.current : value.update).pipe(
		Effect.map((decoded) => ({ _tag: 'Upsert' as const, row: decoded })),
	);
};

export interface Progress {
	readonly state: 'advanced' | 'idle';
	readonly checkpoint: Checkpoint;
}

/** Re-read the last committed stamp inclusively. Never guess past a missing anchor. */
export const poll = <T extends PureTable, E, R>(
	feed: Feed<T>,
	store: CheckpointStore<NoInfer<T>, E, R>,
): Effect.Effect<Progress, ChangefeedError | CallFailure | E, Surreal | R> =>
	Effect.gen(function* () {
		const { table, definition, scope } = feed;
		const config = definition.changefeed;
		if (!config || !config.expiry || definition.name !== table.name)
			return yield* fail('schema');
		const partition = key(scope, table.name);
		if (!partition) return yield* fail('scope');
		const db = yield* Surreal;
		const check = Effect.gen(function* () {
			const namespace = yield* db.namespace;
			const database = yield* db.database;
			const now = feed.current();
			if (
				!now ||
				key(now, table.name) !== partition ||
				key(scope, table.name) !== partition ||
				namespace !== scope.namespace ||
				database !== scope.database
			)
				return yield* fail('scope');
		});
		// A reconnect can change the responding engine while storage or decoding waits.
		// The host must still fence generation and authority inside commit.
		const qualified = Effect.gen(function* () {
			yield* check;
			const version = yield* db.version;
			if (version !== 'surrealdb-4.0.2' && version !== '4.0.2')
				return yield* fail('unsupported');
			yield* check;
		});
		yield* qualified;
		const saved = yield* store.load(partition);
		if (saved === undefined) return yield* fail('uninitialized');
		const previous = yield* decode(persisted, saved).pipe(
			Effect.mapError(
				() => new ChangefeedError({ reason: 'checkpoint' }),
			),
		);
		if (previous.partition !== partition || !validStamp(previous.stamp))
			return yield* fail('checkpoint');
		yield* qualified;
		const slots = yield* db.query(
			`SHOW CHANGES FOR TABLE ${tableName(table)} SINCE ${previous.stamp} LIMIT 2`,
		);
		yield* check;
		if (slots.length !== 1) return yield* fail('malformed');
		const groups = yield* decode(page, slots[0]);
		const [anchor, next] = groups;
		if (groups.length > 2) return yield* fail('malformed');
		if (
			!anchor ||
			!anchor.changes.length ||
			asStamp(anchor.versionstamp) !== previous.stamp
		)
			return yield* fail('continuity');
		if (!next) {
			yield* qualified;
			return { state: 'idle' as const, checkpoint: previous };
		}
		const stamp = asStamp(next.versionstamp);
		if (
			!stamp ||
			BigInt(stamp) <= BigInt(previous.stamp) ||
			!next.changes.length
		)
			return yield* fail('malformed');
		const changes = yield* Effect.forEach(next.changes, (item) =>
			change(table, config.includeOriginal, item),
		);
		const cursor: Checkpoint = { format: 1, partition, stamp };
		yield* qualified;
		const result = yield* store.commit({ previous, next: cursor, changes });
		if (result !== 'committed') return yield* fail('conflict');
		return { state: 'advanced' as const, checkpoint: cursor };
	});
