# Linked document labels and hybrid search

[queries.ts](./queries.ts) exposes two Effects. `labels()` projects each document
code and its owner's name in one query. `search("fox", [1, 0, 0, 0])` merges
the two nearest vectors with the two strongest text matches on the server.
Both require a Kit client. [test.mjs](./test.mjs) supplies the client layer
on an authenticated WebSocket connection and checks each result.

## Run locally

Use Node 26, Bun 1.4 and the SurrealKit CLI 1.0.0-rc.13 on PATH. From the
repository root, run `bun install --frozen-lockfile` and `bun run build` in
`packages/effect-surrealkit` first. The example uses that local package.
From this directory install the example dependencies and point each run at
a local SurrealDB executable. Each test starts a loopback memory server,
verifies its version and stops it on exit.

```sh
bun install
SURREAL_BIN=/path/to/3.3.5/surreal EXPECTED_SERVER=3.3.5 bun run test
SURREAL_BIN=/path/to/4.0.2/surreal EXPECTED_SERVER=4.0.2 bun run test
```

The test regenerates types from [the schema](database/schema/doc.surql),
compiles the queries and [negative tests](negative.ts), then prints JSON
lines for statements, plans, samples and summaries. A missing text input
or a string vector element fails type checking. The generated dimension
check rejects three numbers before the client sends a request.

## Migrate a read

1. Replace the document read and owner lookup loop with `labels()`. Keep the
   order and limit on documents. Two owners may share a name and multiple
   documents can share an owner. A dangling link leaves the name absent.
   Choose a display fallback without dropping the document. This example
   assumes a privileged reader. Check field permissions under your own role.
2. Create the analyzer, BM25 and HNSW indexes before adopting `search`.
   Match your embedding dimension and distance metric. Regenerate with
   `bun run generate` whenever you change the schema. Check the separate
   plans for `ft_body` and `hnsw_embedding`. The fused RETURN plan does
   not establish which physical indexes ran.
3. Compare the ranked results by native ID and score on the same engine.
   Document 1 leads both lists and scores 2/61. Documents 2 and 3 tie at
   1/62 and can arrive in either order. For stable presentation sort equal
   scores by ID before slicing a page. Retrieve all tied candidates first.
   With no text match only vector results remain.
4. Use `filtered` for nearest neighbors among text matches. It returns
   documents 1 and 3 here. Intersecting the separate top-two lists would
   keep only 1. This is a different search from rank fusion.

## Interpret the comparison

| Result | Strategy | WebSocket request/reply pairs |
| --- | --- | ---: |
| 25 labels | Document list and individual lookups | 26 |
| 25 labels | Document list and batched owners | 2 |
| 25 labels | Linked projection | 1 |
| Ranked IDs and scores | Two queries and local merge | 2 |
| Ranked IDs and scores | Server rank fusion | 1 |

The harness instruments the process WebSocket for one connection. It checks
the counts and results for every sample. After two warmup rounds it rotates
the five methods over 20 rounds. Summaries report median combined payload
bytes excluding framing, median elapsed milliseconds and nearest-rank p95.
Setup and plan inspection are separate. The linked plan still scans documents
and orders by code. Measure again with your data, network and permissions.
