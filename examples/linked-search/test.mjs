import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Effect, Redacted, Schema } from "effect";
import { run } from "effect-surrealkit/client";
import { explain, layerFrom } from "effect-surrealkit/testing";
import { Database, Namespace, RecordId } from "surrealdb";
import { SurrealClient } from "surrealdb/promise";
import {
	filtered,
	fused,
	labels,
	linked,
	search,
	vectors,
	words,
} from "./dist/queries.js";
import { localServer } from "./server.mjs";

const bytes = (data) =>
	typeof data === "string"
		? Buffer.byteLength(data)
		: (data.byteLength ?? data.size);
let meter;
globalThis.WebSocket = class Meter extends WebSocket {
	constructor(...args) {
		super(...args);
		this.addEventListener("message", (event) => {
			if (meter) {
				meter.received++;
				meter.bytesIn += bytes(event.data);
			}
		});
	}
	send(data) {
		if (meter) {
			meter.sent++;
			meter.bytesOut += bytes(data);
		}
		return super.send(data);
	}
};
const code = (i) => `doc-${String(i).padStart(2, "0")}`;
const label = (i) => `unit-${String(i).padStart(2, "0")}`;
const people = Array.from({ length: 25 }, (_, i) => ({
	id: new RecordId("person", i + 1),
	name: label(i),
}));
const docs = people.map(({ id }, i) => ({
	id: new RecordId("doc", i + 1),
	code: code(i),
	title: code(i),
	owner: id,
	body:
		i === 0
			? "fox fox fox"
			: i === 2
				? "one fox among many other words"
				: "another ordinary document",
	embedding: i === 0 ? [1, 0, 0, 0] : i === 1 ? [0.9, 0.1, 0, 0] : [0, 1, 0, i],
}));
const terms = "fox";
const query = [1, 0, 0, 0];
const expected = people.map(({ name }, i) => ({ code: code(i), name }));
const decode = Schema.decodeUnknownSync(
	Schema.Array(Schema.Struct({ code: Schema.String, name: Schema.String })),
);
const ids = (rows) =>
	rows.map((row) => {
		assert(row.id instanceof RecordId);
		assert.equal(row.id.table.name, "doc");
		return row.id.id;
	});
const close = (a, b) =>
	assert.ok(Math.abs(a - b) < 1e-6, `${String(a)} != ${String(b)}`);
function mergeRanks(...lists) {
	const scores = new Map();
	for (const list of lists)
		list.forEach((row, i) => {
			const key = row.id.id;
			const old = scores.get(key);
			scores.set(key, {
				...old,
				...row,
				rrf_score: (old?.rrf_score ?? 0) + 1 / (60 + i + 1),
			});
		});
	return Array.from(scores.values()).sort((a, b) => b.rrf_score - a.rrf_score);
}
function checkFusion(rows, reference) {
	assert.deepEqual(ids(rows).sort(), ids(reference).sort());
	assert.equal(rows[0].id.id, reference[0].id.id);
	for (const [i, row] of rows.entries()) {
		const expected = reference.find((other) => other.id.id === row.id.id);
		close(row.rrf_score, expected.rrf_score);
		if (i) assert(rows[i - 1].rrf_score >= row.rrf_score);
		for (const field of ["distance", "ft_score"]) {
			if (expected[field] === undefined) assert.equal(row[field], undefined);
			else close(row[field], expected[field]);
		}
	}
}
await localServer(async ({ ws, version }) => {
	const log = (data) =>
		console.log(
			JSON.stringify({ version, ...data }, (_, x) =>
				x instanceof RecordId ? x.toString() : x,
			),
		);
	const db = await SurrealClient.connect(ws, {
		auth: () => ({ username: "root", password: Redacted.make("root") }),
	});
	const samples = new Map();
	async function measured(name, count, action, i = null) {
		meter = { sent: 0, received: 0, bytesIn: 0, bytesOut: 0 };
		const start = performance.now();
		try {
			const value = await action();
			const wall = performance.now() - start;
			log({
				name,
				i,
				wall,
				...meter,
				value: i === null || i === 0 ? value : undefined,
			});
			assert.equal(meter.sent, count, name);
			assert.equal(meter.received, count, name);
			if (count) assert(meter.bytesOut > 0 && meter.bytesIn > 0);
			if (i !== null && i >= 0) {
				const series = samples.get(name) ?? [];
				series.push({ wall, bytes: meter.bytesIn + meter.bytesOut });
				samples.set(name, series);
			}
			return value;
		} finally {
			meter = undefined;
		}
	}
	try {
		await db.query(
			"DEFINE NAMESPACE example; USE NS example; DEFINE DATABASE example;",
		);
		await db.use({
			namespace: Namespace("example"),
			database: Database("example"),
		});
		await db.query(readFileSync("database/schema/doc.surql", "utf8"));
		await db.query("INSERT INTO person $people; INSERT INTO doc $docs;", {
			bindings: { people, docs },
		});
		const layer = layerFrom(db, { namespace: "example", database: "example" });
		const execute = (e) => Effect.runPromise(Effect.provide(e, layer));
		const list = async () =>
			(await db.query("SELECT code, owner FROM doc ORDER BY code LIMIT 25"))[0];
		const lexical = () => execute(run(words, { terms }));
		const semantic = () => execute(run(vectors, { query }));
		const strategies = {
			sequential: async () => {
				const out = [];
				for (const { code, owner } of await list()) {
					const [names] = await db.query("SELECT VALUE name FROM $owner", {
						bindings: { owner },
					});
					out.push({ code, name: names[0] });
				}
				return decode(out);
			},
			batch: async () => {
				const rows = await list();
				const [profiles] = await db.query("SELECT id, name FROM $owners", {
					bindings: { owners: rows.map((x) => x.owner) },
				});
				const index = new Map(profiles.map((x) => [x.id.toString(), x.name]));
				return decode(
					rows.map(({ code, owner }) => ({
						code,
						name: index.get(owner.toString()),
					})),
				);
			},
			linked: () => execute(labels()),
			split: async () => mergeRanks(await semantic(), await lexical()),
			fused: () => execute(search(terms, query)),
		};
		// The filtered KNN may select documents outside the unfiltered top two.
		const plans = {
			linked: [linked, {}],
			words: [words, { terms }],
			vectors: [vectors, { query }],
			filtered: [filtered, { terms, query }],
		};
		log({
			name: "statements",
			sql: Object.fromEntries(
				Object.entries({ linked, words, vectors, filtered, fused }).map(
					([k, v]) => [k, v.text],
				),
			),
			terms,
			query,
		});
		for (const [name, [stmt, input]] of Object.entries(plans)) {
			const plan = await measured(`plan-${name}`, 1, () =>
				execute(explain(stmt, input)),
			);
			if (name === "filtered")
				assert.deepEqual([...plan.indexes].sort(), [
					"ft_body",
					"hnsw_embedding",
				]);
			if (name === "words") assert(plan.indexes.includes("ft_body"));
			if (name === "vectors") assert(plan.indexes.includes("hnsw_embedding"));
		}
		const fusedPlan = await measured("plan-fused-prefix", 1, async () => {
			const bindings = await Effect.runPromise(fused.bind({ terms, query }));
			const [plan] = await db.query(`EXPLAIN ${fused.text}`, { bindings });
			return plan;
		});
		assert.match(fusedPlan, /search::rrf/);
		const lexicalRows = await measured("lexical", 1, lexical);
		const semanticRows = await measured("semantic", 1, semantic);
		assert.deepEqual(ids(lexicalRows), [1, 3]);
		assert.deepEqual(ids(semanticRows), [1, 2]);
		assert(
			lexicalRows[0].ft_score > lexicalRows[1].ft_score &&
				lexicalRows[1].ft_score > 0,
		);
		close(semanticRows[0].distance, 0);
		close(semanticRows[1].distance, 1 - 0.9 / Math.hypot(0.9, 0.1));
		const reference = mergeRanks(semanticRows, lexicalRows);
		assert.deepEqual(ids(reference), [1, 2, 3]);
		close(reference[0].rrf_score, 2 / 61);
		for (const row of reference.slice(1)) close(row.rrf_score, 1 / 62);
		const hits = await measured("filtered", 1, () =>
			execute(run(filtered, { terms, query })),
		);
		assert.deepEqual(ids(hits), [1, 3]);
		assert.deepEqual(
			hits.map((row) => row.name),
			[label(0), label(2)],
		);
		assert.deepEqual(
			hits.map((row) => row.distance),
			[0, 1],
		);
		assert(
			hits.length > 0 &&
				hits.every((row) => row.ft_score > 0 && Number.isFinite(row.distance)),
		);
		const bad = await measured(
			"invalid-dimension",
			0,
			async () => (await execute(Effect.flip(search(terms, [1, 2, 3]))))._tag,
		);
		assert.equal(bad, "StatementEncodeError");
		const absent = "notinthedocument";
		const empty = await measured("empty-text", 1, () =>
			execute(run(words, { terms: absent })),
		);
		assert.deepEqual(empty, []);
		const fallback = await measured("vector-only", 1, () =>
			execute(search(absent, query)),
		);
		checkFusion(fallback, mergeRanks(semanticRows));
		// Exclude setup, plan inspection and two warmup rounds from the summary.
		const order = Object.keys(strategies);
		for (let i = -2; i < 20; i++) {
			const offset = (i + order.length) % order.length;
			const rotation = [...order.slice(offset), ...order.slice(0, offset)];
			for (const name of i % 2 ? rotation.reverse() : rotation) {
				const rows = await measured(
					name,
					{ sequential: 26, batch: 2, split: 2 }[name] ?? 1,
					strategies[name],
					i,
				);
				if (name === "fused" || name === "split") checkFusion(rows, reference);
				else assert.deepEqual(rows, expected);
			}
		}
		await db.query("UPDATE $doc SET owner=$shared; DELETE $missing", {
			bindings: {
				doc: docs[23].id,
				shared: people[0].id,
				missing: people[24].id,
			},
		});
		const missing = await measured("missing-and-shared", 1, strategies.linked);
		assert.equal(missing.length, 25);
		assert.deepEqual(missing.slice(0, 23), expected.slice(0, 23));
		assert.equal(missing[23].name, label(0));
		assert.equal(missing[24].code, code(24));
		assert.equal(missing[24].name, undefined);
		for (const [method, series] of samples) {
			const sorted = (key) =>
				series.map((row) => row[key]).sort((a, b) => a - b);
			const median = (values) => (values[9] + values[10]) / 2;
			assert.equal(series.length, 20);
			const times = sorted("wall");
			log({
				name: "summary",
				method,
				medianBytes: median(sorted("bytes")),
				medianMs: median(times),
				p95Ms: times[18],
			});
		}
		log({ name: "complete" });
	} finally {
		await db.close();
	}
});
