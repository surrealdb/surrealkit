# Migrating to SurrealKit 1.0

## If you use the CLI: almost nothing to do

Every 0.7 command still works against a valid project. With no new flags it
produces the same database metadata, apart from the safety refusal for an empty
filesystem source set described below. Upgrading and running `surrealkit sync`
on an existing project re-applies nothing and prunes nothing.

Seven things do need attention, 1.0.0-beta.6 adds five more (8 to 12), and
1.0.0-beta.7 two more (13 and 14), 1.0.0-beta.8 five more (15 to 19),
1.0.0-rc.1 three more (20 to 22), 1.0.0-rc.7 two more (23 and 24), 1.0.0-rc.8 another (25), 1.0.0-rc.9 another (26), 1.0.0-rc.10 three more (27 to 29), 1.0.0-rc.11 one more (30), 1.0.0-rc.12 one more (31), 1.0.0-rc.13 one more (32), and upstream 1.0.0-rc.4 three more (33 to 35).
1.0.0-rc.1 needs SurrealDB 4.0 (20). Stay on
1.0.0-beta.8 while your servers run 3.x.
Upgrading from 0.7.0 or any 1.0 beta carries existing state forward; CI checks
that against every published release, written on SurrealDB 3.3 and carried on
after the datastore is upgraded to 4.0.

### 1. Move `database/seed.surql`

The single-file seed fallback was deprecated in 0.6 — it printed a warning on
every run saying it would be removed in v1 — and is now gone.

```bash
mkdir -p database/seed
git mv database/seed.surql database/seed/000_init.surql
```

**Seed tracking is keyed by file path**, so the moved file counts as a new one
and will run again on your next `surrealkit seed`. If your seed is not idempotent,
re-key it first instead of letting it re-run:

```surql
UPDATE __seed SET key = 'database/seed/000_init.surql'
  WHERE key = 'database/seed.surql';
```

### 2. Rename `DATABASE_*` environment variables

`DATABASE_HOST`, `DATABASE_NAME`, `DATABASE_NAMESPACE`, `DATABASE_USER`,
`DATABASE_PASSWORD` and `DATABASE_AUTH_LEVEL` are no longer accepted. Rename each
to its `SURREALDB_*` equivalent.

SurrealKit **fails** if it finds one set without its replacement, rather than
ignoring it. That is deliberate: an ignored `DATABASE_HOST` would fall back to
`http://localhost:8000`, so a deployment would quietly connect to the wrong
database instead of failing. Setting both is fine — `SURREALDB_*` wins.

### 3. Check whether you pass `--folder`

`--folder` never actually worked: it was parsed and then discarded, so SurrealKit
always used `SURREALDB_FOLDER` or `./database`. It works now.

If you have been passing `--folder ./db` while SurrealKit was really syncing
`./database`, it will now sync `./db`. If that directory is empty, SurrealKit
refuses before opening a database connection:

```
refusing filesystem sync: schema_module=default resolved_schema_dir=./db/schema source_count=0; ...
```

Either point `--folder` at the right directory, drop the flag, or pass
`--allow-empty-prune` when the empty source set is intentional. The preflight
also applies to `--dry-run`, `--no-prune`, and the initial `--watch` sync because
an empty filesystem selection otherwise cannot distinguish intentional absence
from a wrong path.

### 4. Tracked paths are now relative to the project folder

Before 1.0.0-beta.2, SurrealKit keyed tracked schema and seed files by their path
**relative to the process working directory**. The same file therefore had a
different key depending on where you ran the command — `database/schema/001.surql`
from your repo root, but `/database/schema/001.surql` inside a container whose
`WORKDIR` was not `/`.

That single detail caused four separate symptoms: `sync` saw every file as new,
prunes were unsafe, committed snapshots churned in git between a developer
checkout and CI, and a rollout planned locally failed `rollout start` in a
container with `target schema hash mismatch` for byte-identical SQL.

Keys are now relative to the project folder — `schema/001.surql`,
`seed/000_init.surql`, `modules/billing/schema/001.surql` — and are identical in
every environment.

**You do not need to do anything.** The first `surrealkit sync` after upgrading
matches your existing keys by path suffix and rewrites them in place, logging
`re-keyed N tracked file(s)`. `surrealkit seed` does the same for `__seed`.
Snapshot files are rewritten on the next `rollout plan` or `rollout baseline`.

Two things to know:

- **Run `sync` before `seed` once**, on each database, from a checkout where
  every tracked file still exists. Re-keying matches against the files present on
  disk; a file deleted in the same change as the upgrade is treated as removed
  (which it is) and pruned normally.
- **Rollout manifests generated before the upgrade carry an old
  `target_schema_hash`.** They still start, with a warning naming the manifest.
  Re-run `surrealkit rollout plan` to regenerate any manifest you have not yet
  executed. The compatibility fallback is removed in 1.1.0.

  This needs **1.0.0-beta.3 or later** if the manifest was planned somewhere
  other than where you are running it, which is the normal case when CI or a
  container does the planning. On 1.0.0-beta.2 the fallback could only
  reconstruct the old key spelling from the folder it was configured with, so a
  manifest carrying another machine's paths failed with `target schema hash
  mismatch`, and an `apply_files` step recording an absolute path could not find
  its files. Both are fixed in beta.3, for the CLI and for the `Rollout` builder
  alike; on beta.2 the library path compared hashes directly and had no fallback
  at all.

If you worked around this by pinning your container's `WORKDIR` to `/`, you can
drop that.

**One new refusal comes with this.** `sync` now stops if none of the file keys it
has tracked match any file it found on disk, because that combination means the
key matcher is broken rather than that you deleted everything, and pruning on it
would drop the live schema. The same refusal fires on a legitimate wholesale
rewrite of your schema files, where every path really did change at once. Pass
`--allow-empty-prune` for that case.

### 5. `rollout` subcommands take a rollout id again

1.0.0-beta.1 added a global `-t/--target` whose argument id collided with the
positional on `rollout start`, `complete`, `rollback`, `status`, `lint` and
`repair`. The rollout id was parsed as a database target name, so every one of
those commands failed with `unknown target "<rollout-id>"` before connecting, and
`--target` was rejected outright on them. **Rollout execution was unusable on
1.0.0-beta.1.** Upgrade.

Two deliberate behaviour changes came with the fix:

- `--target` now actually selects the database for `baseline`, `start`,
  `complete`, `rollback` and `repair`, instead of being accepted and ignored while
  the command ran against the ambient `SURREALDB_*` connection. If you passed
  `--target` to those before, **check which database they were really hitting.**
  Selecting more than one target is refused: a rollout is a locked, resumable,
  per-database state machine, and fanning one id across N databases turns a
  partial failure into N databases in different phases. `rollout status` makes no
  rollout changes and does fan out, though like every command it runs `setup`
  first, which applies the metadata DDL.
- `rollout plan` and `rollout lint` never connect, so `--target`/`--all` cannot
  mean anything to them. They now log a warning saying the flag was ignored,
  rather than accepting it silently. They still exit zero, so a CI wrapper that
  passes the same flags to every subcommand keeps working.

### 6. A connect deadline, on by default

Nothing between the CLI and the database had a timeout. An endpoint that accepted
the connection and never completed the handshake — a database restarting behind a
proxy, a mid-deploy app swap — blocked forever, which in a deploy pipeline looks
like a rollout that hangs until CI kills the job and leaves `__rollout` in an
intermediate state.

Connect and sign-in now have a 30-second budget. Tune it with
`--connect-timeout-secs`, `SURREALDB_CONNECT_TIMEOUT_SECS`, or
`connect_timeout_secs` in a `[target.*]` section; `0` restores the old
wait-forever behaviour.

Step SQL is **not** bounded by default, because a legitimate index build can take
hours. Opt in with `--query-timeout-secs` / `SURREALDB_QUERY_TIMEOUT_SECS` when
you want one. Independently of any timeout, `rollout start`/`complete` now log
each step as it begins and every 15 seconds while it runs, so a slow step is
distinguishable from a hang.

### 7. Finishing a rollout no longer rewrites the whole catalog

Before 1.0.0-beta.4, `rollout complete`, `rollback` and `repair` replaced the
entity catalog (`__entity` rows with `ns = 'schema'`) by deleting all of it and
then creating every row, in two transactions. The second one grew with the whole
schema rather than with the rollout, and on a large schema it could fail after
the first had committed. The catalog was then left empty, the rollout stayed in
`running_complete`, and `repair` failed the same way every time.

The catalog is now brought to its target by writing only what changed, in chunks
of bounded size. Rows are updated in place and stale rows are deleted last, so a
failure at any point leaves every row that was there before. Transaction
conflicts are retried, and the catalog is read back before the rollout is marked
completed. A failed write is recorded in the rollout's `last_error`.

**If a rollout is stuck in `running_complete`** after that failure, upgrade and
run `surrealkit rollout repair <id>`. Repair rebuilds the catalog from the
rollout record, whether it is empty, partly written or intact. If such a rollout
was marked completed by hand while the catalog was still empty, the next
`rollout start` restores it from that rollout's record before it starts, and
logs that it did.

The metadata DDL (your `setup.surql` and the built-in definitions) now runs only
when it has changed since it last ran against that database, or when one of the
metadata indexes is missing. On SurrealDB 3.2 every `DEFINE INDEX OVERWRITE`
rebuilds the index, so each command used to rebuild the unique index the catalog
and the rollout lock rely on. `surrealkit setup` still runs the DDL
unconditionally.

### 8. SurrealDB 3.3 and Rust 1.95 (1.0.0-beta.6)

SurrealKit builds against the SurrealDB 3.3 SDK, so embedded engines
(`mem://`, `surrealkv://`, `rocksdb://`) are 3.3. Servers from 3.2.0 on still
work, and CI tests 3.2.0, 3.2.4 and 3.3.0. Building SurrealKit, or a crate that
depends on it, needs Rust 1.95.

Schema files follow the parser of the server they run on. One difference
matters: 3.3 spells modules `DEFINE MODULE mod::x FROM f"..." UNSIGNED`, where
3.2 takes `AS f"..."`.

### 9. Rollout manifests carry their SQL (1.0.0-beta.6)

`rollout plan` now copies every schema file a rollout changes into a directory
beside the manifest, `rollouts/<id>/`, and records each copy's sha256:

```toml
[[steps]]
id = "apply_expand_schema"
phase = "start"
kind = "apply_files"

[[steps.files]]
path = "schema/user.surql"
hash = "9f2c..."
```

The rollout applies those copies. A database several releases behind can catch
up with `surrealkit rollout up`, which runs every rollout it has not run, in
order, each applying what was planned (#91). What changes for you:

- **Commit and ship `rollouts/<id>/` with the manifest.** A deploy image that
  copies only `rollouts/*.toml` fails with the missing file's path.
- **Frozen files are not to be edited.** A changed file fails its hash check;
  plan a new rollout instead. On Windows checkouts, add
  `database/rollouts/** -text` to `.gitattributes` so git leaves their line
  endings alone.
- **`rollout start` enforces order** for a frozen rollout: it refuses one whose
  predecessors have not run here, and names them. It no longer checks the
  schema folder, which may have moved on.
- **Two plans from the same snapshots are a fork.** Two branches that each ran
  `plan` produce two rollouts from one schema; `rollout lint` (with no id, which
  now checks every manifest) fails on that. Delete the later one and plan again
  after merging.
- **`rollout lint` with no id** checks the whole directory, including schema
  changes no rollout plans yet. It needs no database, so it suits CI.
- **A rolled-back rollout can be started again** by name, and `up` carries on
  after it. Before, it could never run again. To drop one instead,
  `surrealkit rollout discard <id>` deletes its manifest and directory and puts
  `snapshots/` back to where they were before it was planned; each rollout's
  directory now keeps those snapshots under `snapshots/`.

Manifests planned before beta.6 still work as before: they run against the
schema they were planned from, and `rollout start`/`complete` treat them as they
always have. `up` runs one only as the last pending rollout, with the schema
folder matching it. To let a database catch up across older manifests, check
out each one's planning commit and run `surrealkit rollout freeze <id>`, which
converts it in place, keeping its comments, and commit the result. Freezing
changes a manifest's checksum, so finish any rollout that has started somewhere
before freezing it.

A database that already skipped releases on an earlier beta, running only the
newest manifest, is reported by `rollout status` and `rollout up`. They list the
rollouts it moved past, whose data steps never ran there. Run those steps by
hand if they still matter.

### 10. Sequences are never overwritten implicitly (1.0.0-beta.6)

Sync and rollouts used to apply every `DEFINE` as `OVERWRITE`, including
`DEFINE SEQUENCE ... IF NOT EXISTS`. For a sequence that resets its counter to
`START`: immediately on SurrealDB 3.3, after a restart on 3.2. New records then
collide with existing ones (#93). Now:

- a plain `DEFINE SEQUENCE` is applied as `IF NOT EXISTS`;
- an explicit `IF NOT EXISTS` is kept;
- an explicit `OVERWRITE` is applied as written, with a warning each time.

So a changed sequence definition (a new `START` or `BATCH`) no longer reaches a
database where the sequence exists. Sync warns when it sees one. Reposition a
sequence on purpose, in a rollout `run_sql` step or by hand. `rollout plan` no
longer asks for `--allow-modified` over such a change, and rollback no longer
restores sequences, users or access methods (their `INFO` text is either not
their state or has its secrets redacted).

SurrealKit also warns when it overwrites a record `DEFINE ACCESS` that has no
`WITH JWT ... KEY`: SurrealDB gives it a new random key each time, which signs
every user out.

### 11. Schema files are read with a real tokenizer (1.0.0-beta.6)

The statement splitter did not know about regex literals, so a `;`, `#` or quote
inside one broke the file (#92). It also split names on whitespace, so
`` DEFINE TABLE `audit log` `` was tracked as the table `` `audit ``. The new
scanner reads SurrealQL the way SurrealDB does. Expect:

- files that failed to sync over a regex now sync;
- a file SurrealKit cannot read now fails before anything is applied, naming
  the file, line and column, where it used to glue statements together and
  could then prune the ones it lost;
- `DEFINE` followed by a newline or comment before the kind is accepted;
- names cut short by the old splitter are repaired in the catalog on the next
  sync, `rollout plan` or `rollout up`, with a warning. Nothing is removed for
  them.

Entity names and statement hashes are otherwise unchanged, so the first sync
after upgrading re-applies nothing.

### 12. TypeScript output file (1.0.0-beta.6)

Nothing to do. `[typegen]` takes a `filename` for the file inside the
`typescript` directory (default `index.ts`), or `typescript` can name the file
itself, e.g. `typescript = "src/types/database.ts"` (#75).
`surrealkit typegen --typescript <path>` overrides it for one run.

### 13. `-v` is the version, and failures read `error: …` (1.0.0-beta.7)

SurrealKit is now also `surreal kit`, a component of the `surreal` CLI, and
reports its version and its failures the way every component does.

- `-v` prints the version, `<version> for <os> on <arch>`, as `--version` and
  `-V` do. If you passed `-v` for verbose output, pass `--verbose`.
- A failure prints `error: <message>` on one line, with the whole cause chain,
  instead of `Error: <message>` and a `Caused by:` list. The exit code is
  unchanged.
- `--json` is new: see [Version and output for scripts](README.md#version-and-output-for-scripts).

### 14. A rollout id has to be a plain name (1.0.0-beta.7)

A manifest's `id` names its directory, `rollouts/<id>/`, which `rollout
discard` deletes. An id that contains `/` or `\`, or is `.` or `..`, is now
refused when the manifest is loaded, because `id = "../../src"` made `rollout
discard --keep-snapshots` delete the project's `src/`. Every id `rollout plan`
writes is already a plain name, so this only affects a manifest whose id was
edited by hand.

### 15. Typegen reads the selected target and writes atomically (1.0.0-beta.8)

`surrealkit typegen` used to connect through the ambient connection even when
`surrealkit.toml` declared targets, so `--target` and `primary = true` were
ignored. It now resolves its database like the other single-target commands:
`--target`, else the `primary` target, else the only declared target, else the
ambient connection. A project with exactly one declared target therefore
introspects that target now; pass nothing extra if that is the database you
meant, or remove the `[target.*]` section if it is not.

Unknown keys in `[typegen]` are now an error instead of being ignored. Fix the
key the error names. `typegen --stdout` now still writes configured TypeScript.

Generated files are now written atomically and left untouched when their bytes
would not change, and the formatter runs on a temporary sibling
(`index.surrealkit-tmp-<pid>-<n>.ts`) instead of the file itself. If your
formatter only accepts files matching a pattern, make sure that name matches
too. New opt-ins: `[typegen] strict`, `[typegen] generated_at = false`, and
`surrealkit typegen --check`.

### 16. Typegen parses every SurrealDB 3.x kind (1.0.0-beta.8)

These are changes to v1 output that need no opt-in: they are parser fixes.
`schema.json` and the generated TypeScript change only where the old parser was
wrong; a schema it already understood produces the same bytes (CI pins that).
Where it was wrong, the output is now correct:

- Fields rendered `TYPE object FLEXIBLE` (every FLEXIBLE field on 3.x), or with
  `COMPUTED` or `INLINE` after the kind, used to get an `unknown` type whose
  `rawType` included the keyword. They now have their real kind.
- `regex`, `range`, `table<…>`, `file<…>`, tuples `[A, B]`, object literals
  `{ a: int }` and float, decimal and duration literals were `unknown`. They are
  now the primitives `regex` and `range`, and the kinds `table`, `file`,
  `tuple` and `object`; float, decimal and duration literals carry a `type`
  beside their `value` (decimals and durations as exact strings). TypeScript maps
  them to `Table`, `FileRef`, `Range`, tuple and object types.
- A backtick-quoted field name containing a dot is one TypeScript key rather
  than a nested object.

A field without `TYPE` is unchanged: still `{"kind":"unknown","source":""}`
and `unknown` in TypeScript, now with an info diagnostic. (Schema document v2
calls it `any`.)

Library users matching on `FieldType` or `PrimitiveType` have new variants to
handle, and `FieldType::Literal` has a `literal_type` field. Anything typegen
still cannot represent is reported as a `Diagnostic`
(`typegen::generate_with_diagnostics`), and `strict` fails on errors.

### 17. Effect-native typegen (1.0.0-beta.8)

Nothing to change. Relative to the parser fixes in entry 16 (and the behaviour
changes in entry 15), every part is opt-in: with no new configuration,
`schema.json` and the generated TypeScript interfaces are what entry 16 describes.

What changes **without** opting in, across entries 15 and 16 and the tester
section (everything else below is opt-in):

- Unknown keys in `[typegen]` are an error, and `typegen` connects to the
  selected (or only declared) target instead of the ambient connection (entry 15).
- The formatter runs on a temporary sibling file, not the output file (entry 15).
- v1 `schema.json` and the TypeScript interfaces change where the old parser was
  wrong (entry 16), including a field whose VALUE, ASSERT or PERMISSIONS reads a
  field named like a clause keyword (`type`, `value`, `comment`), which used to
  be retyped; `FieldType` and `PrimitiveType` gain variants for library users.
- `surrealkit test --schema-from` wins over a suite's `schema_from`, and a suite
  whose preparation fails has its database removed (tester section).

- `[typegen] schema_version = 2` writes [schema document v2](docs/typegen/schema-document-v2.md)
  instead of the v1 JSON (the TypeScript interfaces do not change).
- `surrealkit compile` builds that document from the schema files in an embedded,
  network-free engine (it writes `[typegen] json` only with `schema_version = 2`,
  since `sync` and `typegen` write that file too); `typegen --from <schema.json>`
  works from a document on disk.
- `[typegen.emit.<name>]` runs external emitters such as `effect-surrealkit`
  ([protocol](docs/typegen/external-emitters.md)). A failing emitter fails every
  `--check` and `compile`, even `compile --lenient`.
- `[typegen] acknowledge = { "<code>" = "<reason>" }` lets an error diagnostic
  through a strict run without turning strictness off; `[typegen] engine` names
  the SurrealDB minor you deploy to, which `compile` compares with its embedded
  engine.
- `vite-plugin-surrealkit` gains `mode: 'generate'`, which compiles instead of syncing.
- `surrealkit test --exec <cmd>` runs a command against each prepared suite database
  (and `--schema-from` now wins over a suite's `schema_from`; see the tester section).

### 18. Rollout bookkeeping retries transaction conflicts (1.0.0-beta.8)

Nothing to change. On a distributed SurrealDB, the small writes a rollout makes
around its steps (taking and releasing the lock, recording each step, moving the
status) can lose a transaction conflict. One lost conflict used to fail the run
even when every step had run, and could leave the lock behind. Now:

- Those writes are retried with backoff, up to six attempts, and each retry is
  logged as a warning.
- A rollout's record is read and written by its record id rather than by
  scanning `__rollout`.
- `rollout start` on a rollout that is `ready_to_complete` does nothing. It used
  to write the status twice more, and a conflict between the two writes left the
  rollout back in `running_start`. On a rollout that is `running_complete`, or
  that failed while completing, `start` now refuses and points at
  `rollout complete`.
- `rollout repair` on a `running_start` rollout whose start steps all ran moves it
  to `ready_to_complete` instead of `failed`.
- `rollout complete` on a `failed` rollout refuses when its start phase did not
  finish. Run `rollout start` again first; it carries on from the first step that
  did not finish.
- A lock's owner is now `<SURREALKIT_OWNER or surrealkit>/<pid>/<8 hex
  characters>`. Containers reuse pids, so two CI runs could share the old
  `surrealkit/<pid>` owner and release each other's lock. A release that fails is
  reported with the statement that clears the lock, and that statement names the
  lock's real partition (`lock@<module>` for a named module). A lock row written
  by an older release is honoured until it expires, as before.

### 19. SurrealDB 4.0, and no RocksDB engine (1.0.0-beta.8)

SurrealKit builds against the SurrealDB 4.0 SDK, so embedded engines (`mem://`,
`surrealkv://`) are 4.0. It still works with servers from 3.2.0 on, so a 3.x
server needs no upgrade. CI tests servers 3.2.0, 3.2.4, 3.3.0 and 4.0.0.

If you use SurrealKit as a library, your own `surrealdb` dependency moves to 4.0
with it. The `Surreal` handle you pass in and the `surrealdb_types` values that
come back are the 4.0 SDK's types, so a project still on `surrealdb` 3.x does not
compile until it upgrades.

SurrealDB 4.0 has no RocksDB engine, so the `kv-rocksdb` cargo feature is gone
and `embedded` enables `kv-surrealkv` and `kv-mem`. A build that named
`kv-rocksdb` fails to resolve; use `kv-surrealkv` instead.

The embedded engine checks only the `surrealism` experimental capability. It
gates nothing else, so `DEFINE BUCKET`, `DEFINE CONFIG GRAPHQL` and the GQL
front-end need no capability. `surrealkit compile --allow-experimental` and
`[typegen] experimental` still accept `files` and `gql`; they change nothing and
`provenance.capabilities` still records them.

`surrealkit compile` therefore describes SurrealDB 4.0, and 4.0 differs from 3.3
where SurrealKit reads it:

- A nested field needs its parent declared first: `DEFINE FIELD prefs.locale
  ON person` fails unless `prefs` is defined, and so does a nested field in a
  field with no type. Compile refuses such a schema; against a 3.x server the
  diagnostic `field-parent-implicit` still reports it.
- `DEFINE MODULE` defines an extension. The embedded engine needs `DIGEST` on
  it when it cannot read the archive. Schema document v2 still lists it under
  `modules` as `mod::<name>`, and does not carry its `digest` and
  `capabilities`, which compile reports as `definition-unsupported` warnings.
- `provenance.adapter` is `structure-4.0` for a 4.0 engine, so a document
  compiled with this version differs from one compiled before (the engine
  version, the adapter and the declared parents). A project pinned to
  `[typegen] engine = "3.3"` gets the error `compile-engine-mismatch`.
- `DEFINE TYPE` is not part of schema document v2. Each one is reported as a
  `definition-unsupported` warning.

Running the 4.0 engine under a current-thread `#[tokio::test]` runtime overflowed
Rust's 2 MiB test-thread stack in SurrealKit's own suite (unoptimised builds), so
`.cargo/config.toml` sets `RUST_MIN_STACK` to 8 MiB. Do the same if your tests
run the embedded engine and overflow.

### 20. SurrealDB 4.0 or later only (1.0.0-rc.1)

SurrealKit refuses a server older than 4.0, on every command and in the
library's `Sync`, `Rollout`, `Rollouts` and `Seed`:

```
error: SurrealKit 1.0.0-rc.1 needs SurrealDB 4.0 or later, and this server is 3.3.5.
```

The 4.0 SDK still connects to 3.x, but this release relies on how 4.0 treats
records that already exist (21 and 22) and writes SurrealQL only 4.0 reads.
Keep 1.0.0-beta.8 until your servers run 4.0. A server that denies the
`version` method is let through with a warning.

To upgrade, follow SurrealDB's 3.x to 4.x guide: export first, move to the latest
3.3, then start 4.0 on the same files with
`SURREAL_EXPERIMENTAL_UPGRADE_FROM_3X=true`. SurrealKit's state in `__entity`
and `__rollout` comes through as it is, and a rollout in flight on 3.x finishes
on 4.0.

### 21. `MIGRATE EXISTING ROWS` in schema files (1.0.0-rc.1)

Nothing to change unless you use it. SurrealDB 4.0 lets a `DEFINE FIELD` say
what the records a table already holds become:

```surql
DEFINE FIELD stock ON product TYPE int
    MIGRATE EXISTING ROWS AS stock_to_int USING <int> $value FALLBACK 0;
```

Write the clause in the schema file, next to the definition, and leave it
there. SurrealKit runs each named migration once:

- Sync and rollouts read which names a table has run (`INFO FOR TABLE`), and
  send a statement whose name has run without its clause. SurrealDB itself
  writes nothing for a `DEFINE FIELD` carrying a name it has run, so a later
  change to that field's `PERMISSIONS` or `COMMENT` would otherwise be lost.
- SurrealKit records the clause it ran under each name in a new `__entity`
  partition, `migration`. A name reused for another transform is refused.
- A field an index reads cannot be migrated. SurrealKit removes those indexes,
  applies the file, and defines them again. A `UNIQUE` index does not hold while
  it is gone, and SurrealKit warns. Define an index after the field it reads.
- A migration's `USING` reads only `$value`, the field's own value. A rename,
  which copies one field into another, still needs an `UPDATE` in a rollout
  `run_sql` step.
- `ALTER TABLE t MIGRATE EXISTING ROWS AS n REMOVE UNDECLARED FIELDS` is the one
  `ALTER` a schema file may hold. Every other `ALTER` is still refused.
- `DEFINE TYPE` (4.0's named types) and `DEFINE EXTENSION` are tracked like any
  other definition: as the kinds `type` and `module`.

The catalog leaves the clause out of a statement's hash, so taking it out of a
file later is not a change. Catalog snapshots gain an optional `migration` name
per entity; older snapshots read as before.

`rollout plan` treats a migration as a change it can plan without
`--allow-modified`:

- The start phase applies the file, as for any change.
- Restoring the old definition cannot undo a migration, because the records no
  longer fit it. So the rollback phase gets a `revert_migration` step for the
  author to fill in with the reverse transform:

  ```toml
  [[steps]]
  id = "revert_product_stock"
  phase = "rollback"
  kind = "revert_migration"
  table = "product"
  field = "stock"
  name = "stock_to_int_revert"
  using = ""        # what an int becomes again, for example <string> $value
  fallback = ""     # the value stored when `using` fails, for example ''
  ```

  `rollout lint` and `rollout start` refuse the manifest while `using` is empty,
  or when it holds something SurrealDB refuses in a transform: a statement such
  as `IF` or `SELECT`, a parameter other than `$value`, or an `fn::` call. If
  the server still refuses the revert when it runs, fix the step and run
  `rollout rollback` again: a rollback accepts a manifest that changed only in
  steps that have not run. Deleting the step makes the rollout irreversible:
  `rollout status` reports `irreversible`, and `rollout rollback` refuses once
  the migrating step has run.
- SurrealDB runs each name once per table, even after a revert. When a rolled
  back rollout is started again, or a file restates a migration that a later one
  has replaced, SurrealKit runs it again under a new name (`stock_to_int_2`).
- The complete phase starts with an `await_migrations` step, which waits until
  SurrealDB has rewritten and checked the migrated tables (an hour at most,
  `timeout_secs` to change it) and fails if any record does not fit.

A migration converts each record from the moment it commits. Code still reading
the old shape sees the new values at once. For a change without downtime, add a
new field, backfill it, and remove the old one in a later rollout.

### 22. Compatibility level 4, and `surrealkit compat` (1.0.0-rc.1)

A database a 4.0 datastore creates is at compatibility level 4. A database a
3.x datastore created stays at level 3 after the upgrade. At level 4:

- A `SCHEMAFULL` table that holds records refuses a field change they might not
  fit, unless the `DEFINE FIELD` has `MIGRATE EXISTING ROWS`. Sync and rollouts
  report the refusal with the clause to add.
- `REMOVE FIELD` on a `SCHEMAFULL` table clears the values the field held. Sync's
  prune and a rollout's `remove_legacy_entities` step say so: a dry run labels
  each such field `deletes stored values (compatibility 4)`, and a real run warns.

`surrealkit status` and `rollout status` now print the server version and the
level. Two new commands, also MCP tools (`compat_status`, `compat_raise`):

- `surrealkit compat status`: the level, and for each table the migrations it
  has run, the fields every record fits, and what SurrealDB is still doing.
- `surrealkit compat raise --yes [--wait]`: runs `ALTER DATABASE COMPATIBILITY 4`.
  With `--wait`, it waits for SurrealDB to check every `SCHEMAFULL` table and,
  for each field whose records do not fit, names the schema file to change and
  the `MIGRATE EXISTING ROWS` clause to add. Raise the level only once every
  node runs 4.0.

### 23. Strict cross-file duplicate definitions (`1.0.0-rc.7`)

Nothing changes by default: duplicate definitions keep emitting the
`definition-duplicate` warning as before.

Projects that want cross-file redefinitions refused can opt in via
`surrealkit.toml` or CLI:

```toml
[definitions]
strict_duplicates = true
```

Or pass `--strict-duplicates` to `surrealkit compile`, `surrealkit sync`, or
`surrealkit typegen`. When enabled, any `table`, `field`, `index`, `event`,
`function`, or `analyzer` defined across distinct schema files becomes an error
(`sync` and `typegen` refuse before connecting to a database; `compile` emits
`severity: "error"` under `definition-duplicate`). Same-file duplicates and
other kinds stay warnings.

### 24. `StatementRequestError.delivery` and `surrealdb` `^3.0.0-alpha.6` (`1.0.0-rc.7`)

`effect-surrealkit`'s `surrealdb` peer floor is now `^3.0.0-alpha.6`. When a
request fails and is classified into `StatementRequestError`, `error.delivery`
carries the SDK's `Delivery` classification (`'never-sent'`,
`'outcome-unknown'`, or `'answered'`) via `isSurrealError(cause) ?
deliveryOf(cause) : undefined`. Because `isSurrealError` checks `instanceof`,
`delivery` is absent (`undefined`) when `cause` is a non-SDK error or comes
from a second installed copy of `surrealdb` (unlike the shape-based
`serverKind`).

### 25. Seed files, index rebuilds and generated peers (1.0.0-rc.8)

Inspect subdirectories of `seed/` before the first run. The CLI now reads
nested `.surql` files in path order, like `embed_seed!`. Move archived or
disabled scripts outside that directory. Previously applied top-level
files keep their tracking keys. Test hooks are optional. Suites without
hooks retain their existing setup and teardown order.

An idle sync still skips files whose contents have not changed. Changing
another statement in a tracked file can send `DEFINE INDEX OVERWRITE`
again. On SurrealDB 4.0 the engine checks the current definition, storage
layout and build state before it reuses a healthy index. Keep that check
in place so a later sync can repair an outdated or unhealthy index.
For a deliberate rebuild, use the server's index rebuild operation.
The CLI still requires 4.0 or later. The 3.3.5 tests cover the schema
reader and generated clients only.

Use the SDK alpha.7 package with the rc.8 emitter. Rebuild generated modules
from the same schema and check the manifest for SDK 3.0.0-alpha.7 and
Effect 4.2.1. The Effect peer floor stays at 4.1.7. Use the matching Node
wrapper for embedded tests and install the native engine separately.

### 26. Shared transactions and generated peers (1.0.0-rc.9)

Upgrade the CLI and emitter together. Install a single copy of the SDK at
3.0.0-alpha.10 or later. Regenerate the modules and run
`surrealkit compile --check`. The manifest now records the new emitter and
SDK versions. The standalone Kit transaction API remains available.

With an SDK Effect transaction, use `runOnTransaction(tx, statement, ...args)`.
When Kit opens the transaction, use `withScopedTransaction` and call
`tx.execute(statement, ...args)` inside its callback. The opener owns the
conflict schedule and the commit. Leave a failed write decoder in the error
channel so that the opener cancels. Its `StatementDecodeError` now has
`committed: false` inside the transaction. A missing commit reply still
requires independent readback. See [shared transactions](packages/effect-surrealkit/README.md#sharing-an-sdk-transaction).

### 27. Verify the database selected by each command (1.0.0-rc.10)

Through rc.9, `setup`, `seed`, `status` and `apply` used the ambient connection
even when a target was named. Check the actual databases before replaying an
earlier operation. A seed may already have run, `apply` can contain arbitrary
writes and even `status` can initialize the metadata tables.

These commands now use the same single-target selection as online `typegen`.
Name a target with `--target`. Without it, a primary or sole configured target
takes precedence over the ambient connection. Unset target fields still inherit
the connection flags and environment. If selection produces multiple targets,
the command stops before connecting. Run one command per intended database.

`test` creates separate databases per suite. It now refuses explicit `--target`
and `--all` instead of silently ignoring them. Use an isolated test host.

### 28. Bulk writes and lazy producers (1.0.0-rc.10)

Upgrade to SDK 3.0.0-alpha.11 before installing `effect-surrealkit` rc.10.
Regenerate the modules, manifest and checked layer together. Keep the
previous generated files and lockfile together for a return to rc.9.

To limit the encoded HTTP query body, create the connection with
`HttpQueryBudget.layer` and use `httpBulk` with `maxRequestBytes`.
An oversized atomic request fails before dispatch. Reduce the input or
raise the limit explicitly. The client never splits an atomic write
to meet the limit. Headers and response bodies are outside this budget.

On rc.9, a generator could change `atomic` on the caller's options
during the first pull. A batch prepared as atomic could then commit its
first chunk and fail on a later chunk. Check stored rows before retrying
a failed batch that used mutable options. Keep options stable on older
clients. The new client captures the transaction mode and hooks before
the first pull. A transaction-scoped call always uses its existing handle.

Keep arrays, sets and maps stable until execution ends. A size mismatch
or an iterator that produces a different number of rows now stops the
write. Each `beforeChunk` hook gets a separate array containing the same
row objects. Values are read lazily. A change to the array in the hook
cannot extend the batch.

For independent commits, pass `atomic: false` and `onOutcome` on the
root client. Use the final counts for acknowledged, rejected, uncertain
and unsent rows. An interrupted unsized source has an unknown remaining
count. A decoding failure can follow a successful write. For a missing
reply, check the database before replay. A timeout before dispatch now
reports `StatementRequestError` with `delivery: 'never-sent'`. An atomic
request or commit that timed out after dispatch still reports
`TransactionOutcomeUnknown`. See the
[client guide](packages/effect-surrealkit/README.md#bulk-writes).

### 29. MCP commands and offline schema inspection (1.0.0-rc.10)

Editors that generated files through MCP may now receive a refusal.
If the project uses a configured formatter or emitter, review the project
and follow the [two approval steps](README.md#configured-commands) for
writing `typegen` and applying `sync`. Existing pruning confirmation
does not authorize a command. The CLI keeps its own generation behavior.

For a document from local files use [MCP `compile`](README.md#inspect-a-schema-offline).
Its result is always schema document v2, even when the project's live
`typegen` output uses v1. There is no output path to set. Enable `kv-mem`
when embedding the server to provide the offline engine. The engine uses
system temporary storage even though no project outputs are written.
With no named modules, `--all` now compiles the default schema and refuses
a missing or empty source. Nested CLI invocations read template variables
from the same discovered project configuration as the MCP compiler.

Rust callers constructing `SyncInput` or `TypegenInput` must now set
`confirm_commands`. Use `false` for the default. A server created with
`SurrealKitMcp::new(config)` keeps commands disabled unless the embedding
application opts in with `.with_configured_commands()`.

### 30. Streaming and generated peers (1.0.0-rc.11)

Regenerate schema modules and their manifests with rc.11. The reference
build uses SDK alpha.12 and Effect 4.2.1. The existing peer minimums
remain in force. Keep the earlier generated modules and lockfile together
for a return to rc.10.

Check that the embedded engine and client resolve the same SDK and
Effect installations. After an in-place upgrade, a nested copy under
`@surrealdb/node` can still resolve the old SDK even though the top-level
version is correct. Native values can then print identically but fail
class checks. Run `bun run test -- test/peer-versions.test.ts` in
`packages/effect-surrealkit`. If the two paths differ, verify the lockfile
in a clean install before changing application codecs.

A decoder which finishes synchronously now returns its result without
setting up a separate finalizer for every successful row. Decode timing
includes the synchronous parser work. Suspended decoders still run in
the interruptible scope. Compare new trace timings with that change in
mind. The [stream tests](packages/effect-surrealkit/test/stream.test.ts)
check the timing and interruption paths. The
[large-page tests](packages/effect-surrealkit/test/sdk-stream-page.test.ts)
check demand, ordered output and the position of a malformed row.

### 31. Source builds and generated peers (1.0.0-rc.12)

Regenerate with the matching CLI and emitter. The manifests now record SDK
alpha.13 and Effect 4.2.1. The runtime peer minimums are unchanged. Keep
the rc.11 modules and their lockfile together if you need to roll back.

For Git installs that run `prepare` and builds with tsup 9, use Node
22.21.1 or later on 22.x, 24.11.0 or later on 24.x, or 26 or later.
Built packages still require Node 22.21.1 or later on Node.

Review authored blocks that run inside `client.transaction` or
`pipeline` with `each: 'transaction'`. On SurrealDB 3.3.5 a nested
`RETURN` can finish the transaction while later writes are still
pending. The earlier writes can commit. For a branch value write
`IF $ready { 1 } ELSE { 0 }`. Use `THROW` to reject the transaction.

The client now rejects a detected early exit with `StatementScopeError`
before dispatch, including on 4.x. It checks both branches without
evaluating their conditions. A final value and a write output clause
such as `UPDATE item:one SET n = 1 RETURN AFTER` remain valid. If a
past call reported fewer results than expected, check the stored
records before deciding whether to repeat a write.

### 32. Checked operations and optional changefeed reads (1.0.0-rc.13)

Regenerate the schema and modules together. The emitter records SDK
alpha.14 and Effect 4.2.1. Runtime peer minimums stay unchanged. Use a
branch value in a transaction that needs to continue after the branch.
SDK alpha.14 can reject an early return on older servers before sending.

Use `expectOperation` and `expectRollback` from `effect-surrealkit/testing`
with a disposable database. A successful ordinary write persists. The
[linked-search example](examples/linked-search/README.md) compares single
and multiple requests and checks ordered results and query plans.

For a server-side projection, `effect-surrealkit/changefeed` requires
SurrealDB 4.0.2, an authorized reader and a retained bigint checkpoint.
Commit each batch and its next checkpoint atomically. On continuity loss
stop and rebuild the projection and checkpoint under a new generation.
A LIVE reconnect alone cannot recover missed changes. To return to rc.12,
stop polling first and restore the old generated modules and lockfile.

### 33. `seed` writes to the same database as `sync` (upstream 1.0.0-rc.4)

`surrealkit seed` used to connect through the ambient connection on every run.
`--target` was accepted and ignored, and in a project with a `primary` target,
`sync` applied the schema to that target while `seed` wrote the rows to the
ambient database. `seed` now resolves its database the way `sync` does (34).
If you relied on `seed` reaching the ambient database while `sync` went to a
target, pass the same `--target` or `--db` to both. `seed --all` across several
targets is refused, as it already was for the MCP `seed` tool.

### 34. `--host`/`--ns`/`--db` win over the primary target (upstream 1.0.0-rc.4)

Without `--target` or `--all`, every command that connects resolves its database
in this order: the ambient connection when `--host`, `--ns` or `--db` is passed,
else the `primary` target, else the only declared target, else the ambient
connection. Before, a declared target won over those flags, so `surrealkit sync
--db scratch` applied the schema to the primary target. The `SURREALDB_*`
variables and `.env` do not change the choice: with a primary target declared,
a command without flags still uses it. A named `--target` still wins over the
flags, as before.

### 35. Rust 1.100 (upstream 1.0.0-rc.4)

Building SurrealKit, or a crate that depends on it, needs Rust 1.100.

## Opting into multiple schema modules

Adopting modules is additive. Your existing schema stays in the default module
(`<folder>/schema`) with its metadata untouched; new modules live alongside it.

```toml
# surrealkit.toml
[schema.billing]
depends_on = ["core"]
```

```
database/
  schema/                     # the default module — unchanged
  modules/
    billing/
      schema/                 # a named module
```

```bash
surrealkit sync                     # default module, as before
surrealkit sync --schema billing    # just billing
surrealkit sync --all               # every module × every target
```

Named modules are deliberately **not** nested inside `database/schema`: the
default module walks its schema directory recursively, so nesting would make it
collect the named module's files and claim ownership of them.

> **Do not rename a module, or move which module is the default, once it has been
> applied.** A module's identity determines where its metadata lives, so renaming
> presents the whole module as stale and the next sync would drop its database
> objects. Create the new module and migrate deliberately instead.

If you reorganise files *within* a module, note that tracking keys are file
paths: moving `database/schema/user.surql` to a subdirectory makes SurrealKit see
one file removed and one added. Run the first sync after such a move with
`--no-prune` and check `surrealkit status`.

## Adding database targets

```toml
[target.acme]
ns = "acme"
db = "prod"
pass_env = "ACME_DB_PASSWORD"    # never inline a password

[target.globex]
ns = "globex"
db = "prod"
pass_env = "GLOBEX_DB_PASSWORD"
```

```bash
surrealkit sync --target acme
surrealkit sync --all              # every module against every target
surrealkit sync --all --keep-going # don't stop at the first failing target
```

Targets are applied one at a time and there is no cross-database transaction, so
a failing run can leave some targets applied and others not. Check which targets completed before retrying. Do not assume that a seed or
a file passed to `apply` can be repeated.

## If you use the tester

### Missing paths and headers now fail instead of passing

Through 0.7, an assertion on a JSON path or response header that did **not exist**
silently passed. The check compared "not found" against an unset `exists` field and
matched, so the `equals` / `contains` / `regex` comparison was never reached:

```toml
[[cases.assertions]]
path = "0.owner"     # typo, or a query that matched zero rows
equals = "user:alice"
```

On 0.7 that reported a pass. On 1.0 it fails with `path '0.owner' not found`. The same
applies to `header_assertions` against a header the response never sent.

**If assertions go red on upgrade, they were most likely never being evaluated.** Check
the actual shape of the result before assuming SurrealKit regressed — in this repository
the change surfaced an example suite whose `RELATE` verify query had `in` and `out`
swapped, matched zero rows, and had been green for the whole 0.7 line.

To assert that something is genuinely absent, say so explicitly:

```toml
[[cases.assertions]]
path = "0.secret"
exists = false
```

`exists = false` is the only way to pass on a missing path or header; there is no
suite-level opt-out, and unknown keys in an assertion are rejected at parse time.

### 1.0.0-beta.6 additions

Nothing to change; all additive:

- `[[cases.rules]]` takes a `name`, shown in the report.
- `record_id = "$auth"` targets the record a record actor signed in as, and
  update and delete rules on it act on that record (then put it back).
- `equals_auth = "$auth.id"` now resolves for a record user; before, it never
  could.
- `schema_from = "sync" | "rollouts" | "both"` (in `[defaults]` or per suite,
  or `--schema-from`) builds suite databases from replayed rollouts, with a
  parity check against sync.
- Update and delete rules work on tables with a `UNIQUE` index. A copy of the
  record collided with the original there, and the case failed with
  `Database index ... already contains`; now they act on the record itself and
  put it back.

Two behaviour changes:

- A TOML date or time without an offset in `signup_params`/`signin_params`
  (`dob = 1979-05-27`) stays a string. SurrealDB 3.3's parser accepts those as
  datetimes and 3.2's did not, so without this they would have changed type on
  upgrade.
- A create rule whose new record a unique index refuses now fails, whatever
  `allow` says. Before, the refusal counted as a denial, and SurrealDB only gets
  as far as the index once the permission has let the create through, so an
  `allow = false` create rule on such a table passed exactly when the actor was
  allowed to create. Test those creates with a `sql_expect` case that sets its
  own unique values.

### Suites are synced with every schema module (1.0.0-rc.4)

`surrealkit test` used to sync only the default module into each suite
database, so a project with `[schema.*]` modules got no schema from them, and
the usual workaround was to generate one combined schema file for the tests.
Each suite database now gets every module `surrealkit sync` applies, in
dependency order, from where `[schema.<name>] path` puts it. `--schema` and
`--no-deps` narrow the set. Remove any combined schema file you generated for
the tests, or its definitions will be applied twice under two modules.

Library users building `TestOpts` with a struct literal add `schema`,
`no_deps` and `config` (`Vec::new()`, `false` and `None` keep the default
selection).

### `--schema-from` wins over the suite, and `--exec` (1.0.0-beta.8)

- `surrealkit test --schema-from <source>` now overrides a suite's own
  `schema_from`, as the documentation always said. Before, a suite that set
  `schema_from` ignored the flag. If you relied on that, drop the flag for those
  runs or select the suites with `--suite`.
- A suite whose preparation fails (setup, sync, seed or fixtures) now has its
  database removed like any other; before, it was left on the server.
- New: `surrealkit test --exec <cmd>` runs a command against each prepared suite
  database before teardown (see the README); it gets a token scoped to that
  database, and the root token only with `--exec-root-token`. Library users
  constructing `tester::TestOpts` with a struct literal add `exec: Vec::new()` and
  `exec_root_token: false` (or use `..Default::default()`, which `TestOpts` now
  implements).

## If you use the Rust library

### `Rollout` no longer writes to disk

This is the one silent behaviour change for library users.

`Rollout::{start, complete, rollback}` used to default to `./database` and create
`./database/setup.surql` in the caller's working directory. They are now purely
in-database.

```rust
// 0.7: created ./database/setup.surql as a side effect
Rollout::new(spec, files).start(&db).await?;

// 1.0: writes nothing to disk
Rollout::new(spec, files).start(&db).await?;

// 1.0: opt back into the filesystem workflow
Rollout::new(spec, files).folder("database").start(&db).await?;
```

### SurrealDB 4 (1.0.0-rc.1)

- `Sync::run`, `Rollout::{start, complete, rollback}`, `Rollouts::{pending, up}`
  and `Seed::run` return an error against a server older than 4.0
  (`surrealkit::core::ensure_supported_server`).
- `RolloutAction` has two more variants, `RevertMigration` and
  `AwaitMigrations`, built with `RolloutStep::revert_migration` and
  `RolloutStep::await_migrations`. A `match` over `RolloutAction` needs arms for
  them.
- `EntityKind::Type` is new. `CatalogEntity` has a `migration` field and
  `CatalogDiff` a `migrated` field, so a struct literal of either needs them.
- `surrealkit::compat` has `run_compat_status` and `run_compat_raise`, which back
  the CLI's `compat` command.

### `RolloutRename` names its copy step and whether it is confirmed

`RolloutSpec::renames` used to be reserved: `RolloutRename` had `kind`,
`scope`, `from` and `to`, and execution ignored it. `rollout plan` now records
each field rename it proposes there (see "Renaming a field" in the README),
with two more fields:

- `step: Option<String>`, the id of the start-phase `run_sql` step that copies
  the values.
- `confirmed: bool`, which `plan` writes as `false`. `rollout lint`,
  `rollout start`, `rollout up` and `Rollout::start` refuse an entry that names
  a step until it is `true`. They also refuse an entry whose step is missing or
  is not a start-phase `run_sql` step, one on a table that the rollout's schema
  files (or, for `start`, `up` and `Rollout::start`, the database) do not
  define as `SCHEMAFULL`, and a confirmed entry on a database below
  compatibility level 4. A `Rollout` defined in code is checked against the
  target files passed to `Rollout::new`, so pass the files that define the
  table.

An entry with no `step` and `confirmed` left `false` is a hint as earlier
releases wrote it. It behaves as it did: it loads, execution ignores it (now
with a warning that it is a legacy hint), and it serializes without either new
field, so a manifest or a code-defined rollout that carries one keeps its
checksum. An entry with `confirmed = true` and no `step` is not a legacy hint
and is refused.

A struct literal of `RolloutRename` needs the two fields. Build one with
`RolloutRename::field(table, from, to)`, adding `.copied_by(step)` for a copy,
or end the literal with `..Default::default()`.

### Applying a named module

```rust
Sync::embedded(BILLING).module("billing")?.run(&db).await?;
```

### Embedding several modules

```rust
surrealkit::embed_schema!(
    core    = "database/modules/core/schema",
    billing = "database/modules/billing/schema",
);

embedded_schema::sync(&db).await?;           // all of them, in declaration order
embedded_schema::billing::sync(&db).await?;  // just one
```

`embedded_schema::sync` exists in both the single- and named-module forms, so
moving from one module to several needs no call-site change. Order the arms so a
module follows the ones it depends on.

`embed_schema!()` and `embed_schema!("dir")` are unchanged.

> `include_str!` makes cargo rebuild when an embedded file *changes*, but the
> directory listing is not tracked, so **adding** a `.surql` file does not trigger
> a rebuild. This is long-standing rather than new. Add a `build.rs` containing
> `println!("cargo:rerun-if-changed=database");`.

### Renamed and removed items

| 0.7 | 1.0 |
|---|---|
| `constants::deprecated_seed_surql_path` | removed |
| `tester::build_filter_input` | `FilterInput::from_opts` |
| `rollout::run_baseline(db, folder)` | `run_baseline(db, folder, &module)` |
| `rollout::run_abandon_rollout(db, id)` | `run_abandon_rollout(db, &module, id)` |
| `SyncOpts { .. }` | gains `module` and `allow_empty_prune` |
| `DbOverrides { .. }` | gains `connect_timeout_secs` and `query_timeout_secs` |
| `DbCfg { .. }` | gains `connect_timeout` and `query_timeout` |
| `schema_state::collect_schema_files_at(dir)` | `collect_schema_files_at(root, dir)` |
| `sync::collect_filesystem_schema_files(dir, ..)` | gains a leading `root` |
| `rollout::load_managed_entities(db, module)` | gains a trailing `folder: Option<&str>` |
| `schema_state::verify_schema_hash(..)` | gains a trailing `legacy_prefixes: &[String]` (beta.3) |
| `schema_state::legacy_schema_hashes(..)` | gains a trailing `legacy_prefixes: &[String]` (beta.3) |

From 1.0.0-beta.6:

| 1.0.0-beta.5 | 1.0.0-beta.6 |
|---|---|
| `RolloutAction::ApplyFiles { files: Vec<String> }` | `files: Vec<FileRef>`; `FileRef::Path(String)` is the old form |
| `RolloutStep::apply_files(id, phase, Vec<String>)` | takes any `IntoIterator` of `Into<FileRef>`, so existing calls compile |
| `schema_state::ensure_overwrite(sql) -> String` | deprecated; `prepare_schema_sql(sql) -> Result<PreparedSql>` returns warnings and errors |
| `tester::TestOpts { .. }` | gains `schema_from` |
| `variables::TypegenConfig { .. }` | gains `filename`; `typescript_path()` resolves the file |
| `typegen::write_typescript(doc, dir)` | takes a directory (as before) or a `.ts` file |
| `rollout::run_lint(folder, opts)` | `opts.selector = None` lints every manifest instead of erroring |
| `rollout::LoadedRolloutSpec { .. }` | gains `frozen_root` |
| `Rollout::start` on a rolled-back rollout | starts it again, where it used to fail |

New: `Rollouts` (run a project's rollouts in order), `FileRef`, `FrozenFile`,
`RolloutChainReport`, `UpReport`, `schema_state::{prepare_schema_sql, PreparedSql,
PrepareWarning}`, `tester::SchemaSource`, `typegen::typescript_file`.

`Rollout::new(spec, files)` runs a frozen spec (one with `FrozenFile` entries)
only with `.folder(..)`, which says where `rollouts/<id>/` is. Without it, start
fails before recording anything.

From 1.0.0-beta.7:

| 1.0.0-beta.6 | 1.0.0-beta.7 |
|---|---|
| `typegen::run_typegen(db, folder, ns, db, opts)` | `run_typegen(db, folder, opts)`; the namespace and database come from the connection |
| `sync::SyncOpts { .. }` | gains `typegen_json_out` |
| `variables::TypegenConfig { .. }` | gains `json`; `json_path()` resolves the file |
| `tester::run_test(..)` | unchanged; `run_test_to(.., format, out)` writes the report to any writer |

From 1.0.0-beta.8:

| 1.0.0-beta.7 | 1.0.0-beta.8 |
|---|---|
| `Rollout::start` on a rollout that is ready to complete | returns `Ok` and writes nothing, where it ran the start phase again |
| `Rollout::start` on a rollout that is completing, or failed while completing | fails, pointing at `complete` |
| `Rollout::complete` on a rollout that failed before its start phase finished | fails, where it ran the complete phase |
| `Surreal<Any>` and `surrealdb_types` from `surrealdb` 3.3 | from `surrealdb` 4.0; your own dependency moves to 4.x (19) |

New: `tester::{run_test_report, ReportFormat, RunReport, SuiteReport, CaseReport,
AssertionReport}`, `typegen::write_json`, `selection::Selection` (the module and
target matrix the CLI resolves), `progress::{CaptureLogger, StderrLogger,
ProgressSink, capture, propagate}`, `paths::safe_join`, and two modules behind
features: `templates` (the `init` template engine, enabled by `cli`) and `mcp`
(the MCP server).

Those last two are internal plumbing for the pre-1.0.0-beta.2 manifest fallback
and are now `#[doc(hidden)]`. They were added in beta.2 and the fallback goes in
1.1.0, so neither is intended to be called directly. Pass the prefixes from
`schema_state::canonicalise_recorded_path` if you do.

`SchemaFile.path` changes meaning rather than shape. It was the file's path
relative to the process working directory and is now relative to the project
folder, so a value that read `database/schema/user.surql` now reads
`schema/user.surql`. If you construct `EmbeddedSchemaFile` or `EmbeddedSeedFile`
by hand rather than through `embed_schema!` / `embed_seed!`, use the same
convention or your entries will not match what the CLI tracks for the same files.
The macros were updated to emit it, so regenerating is enough.

## If you use the Vite plugin

- The package now declares `Apache-2.0` (it previously declared `Unlicense`,
  which did not match the repository).
- `@biomejs/biome` moved to `devDependencies`. It was never imported at runtime;
  as a dependency it forced consumers to download the Biome binary. Your lockfile
  will change.
- New `schemas`, `targets` and `all` options map to `--schema`, `--target` and
  `--all`. The default watch globs now cover `database/modules/*/schema`.

### Node 22.21.1 or later

`vite-plugin-surrealkit` now declares `engines.node` as `>=22.21.1`, raised
from `^20.19.0 || >=22.12.0`. Node 20 and Node 22 before 22.21.1 are no longer
supported or tested; move to Node 22.21.1 or later.

### 0.2.0 requires Vite 8

`vite-plugin-surrealkit@0.2.0` narrows its peer range to `vite@^8` and raises
its Node floor to `^20.19.0 || >=22.12.0`, matching Vite 8's own `engines`.
Staying on Vite 7 means staying on `0.1.x`.

**Do not run `0.1.x` on Vite 8.** It passed raw globs to Vite's file watcher.
Vite builds that watcher with chokidar globbing disabled, so each glob was
registered as a literal path that never exists — and on Vite 8 that suppresses
change events for the real files beside it. The result is a dev server that
runs the startup sync and then silently never syncs again. `0.2.0` registers
the globs' base directories instead, and the behaviour is now covered by tests
that boot a real dev server.

Two smaller fixes ship with it: teardown moved from `httpServer`'s `close`
event (always `null` in middleware mode, so nothing was ever cleaned up) to the
`closeBundle` hook, and the plugin no longer imports anything from `vite` at
runtime — only its types.
