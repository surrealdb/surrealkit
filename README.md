# SurrealKit

[![Crates.io](https://img.shields.io/crates/v/surrealkit.svg)](https://crates.io/crates/surrealkit) [![Documentation](https://docs.rs/surrealkit/badge.svg)](https://docs.rs/surrealkit)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

SurrealKit is a schema management and migration tool for SurrealDB. It lets you define your schema as `.surql` files and keeps your database in sync with them.

It provides two approaches to schema management:

- **Sync**: a fast, declarative push for development. Your schema files are the source of truth - add a definition and it gets created, change it and it gets updated, remove it and it gets deleted.
- **Rollouts**: controlled, phased migrations for shared and production databases. Changes are planned into reviewed manifests, applied in stages, and can be rolled back.

SurrealKit also includes a seeding system and a declarative testing framework for validating schemas, permissions, and API endpoints.

## Installation

| Method                                                           | Command                                                             | Notes                                                     |
| ---------------------------------------------------------------- | ------------------------------------------------------------------- | --------------------------------------------------------- |
| [`cargo binstall`](https://github.com/cargo-bins/cargo-binstall) | `cargo binstall surrealkit`                                         | Fastest, downloads a prebuilt binary. Recommended.        |
| Cargo (from source)                                              | `cargo install surrealkit`                                          | Compiles locally. Works anywhere Rust does.               |
| Prebuilt tarball                                                 | [GitHub Releases](https://github.com/surrealdb/surrealkit/releases) | Manual download. Each archive ships a matching `.sha256`. |
| Docker                                                           | `docker pull ghcr.io/surrealdb/surrealkit:latest`                   | Multi-arch image on GHCR. Distroless base.                |
| The `surreal` CLI                                                | `surreal install kit`                                               | Installs SurrealKit as `surreal kit`. See below.          |

Prebuilt binaries are published for:

- **Linux**: `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`
- **macOS**: `aarch64-apple-darwin` (Apple Silicon), `x86_64-apple-darwin` (Intel)
- **Windows**: `x86_64-pc-windows-msvc`

### Installing 1.0.0-rc.13

The commands above install the upstream release. Build this fork's CLI
from its source tag with the locked dependencies. See the
[streaming and generation changes](MIGRATING.md#30-streaming-and-generated-peers-100-rc11).

```sh
cargo install --git https://github.com/benpsnyder/surrealkit --tag surrealkit-1.0.0-rc.13 --locked surrealkit
surrealkit --version
```

- It needs **Rust 1.95 or later** (`rust-version` in `Cargo.toml`). `cargo
  install --git` does not read the repository's `rust-toolchain.toml`, so the
  toolchain that is active where you run it decides, and an older one is
  refused (`it requires rustc 1.95 or newer`). With rustup, `cargo +1.95.0
  install …` selects the version the repository pins and is tested with.
- `--locked` builds with the committed `Cargo.lock`, so the binary embeds the
  SurrealDB engine this release is tested on. Without it Cargo resolves the
  dependencies again and may build another engine.
- The features are the crate's defaults, as with `cargo install surrealkit`:
  the CLI with the in-memory engine. Add `--features mcp` for
  `surrealkit mcp`, which the prebuilt binaries include, and
  `--features kv-surrealkv` (or `embedded`) for a CLI that opens on-disk
  engines, as under [Embedded databases](#embedded-databases).

### Through the `surreal` CLI

SurrealKit is also the `kit` component of the [`surreal` CLI](https://github.com/surrealdb/cli),
which installs and upgrades it with the database and the other components:

```sh
surreal install kit
surreal kit sync
```

`surreal kit` is the same program as `surrealkit`; every command and flag below
works in either form.

### Docker

Multi-arch (`linux/amd64`, `linux/arm64`) images are published to GitHub Container Registry on every release. The image is based on `gcr.io/distroless/cc-debian12:nonroot` - minimal (~25 MB), no shell, runs as uid 65532.

```sh
docker pull ghcr.io/surrealdb/surrealkit:latest
docker run --rm -v "$(pwd)/database:/database:ro" ghcr.io/surrealdb/surrealkit:latest \
    --host http://host.docker.internal:8000 --ns my_ns --db my_db sync
```

Available tags: `X.Y.Z` (exact), `X.Y` (minor line), `latest`.

Use in Docker Compose for E2E testing alongside SurrealDB:

```yaml
services:
  surrealdb:
    image: surrealdb/surrealdb:latest
    command: start --user root --pass root memory
    healthcheck:
      test: ["CMD", "/surreal", "is-ready"]
      interval: 1s
      timeout: 5s
      retries: 30

  surrealkit:
    image: ghcr.io/surrealdb/surrealkit:latest
    depends_on:
      surrealdb:
        condition: service_healthy
    volumes:
      - ./database:/database:ro
    command:
      - --host=http://surrealdb:8000
      - --ns=my_ns
      - --db=my_db
      - --user=root
      - --pass=root
      - sync
```

`surrealkit` exits on completion, so Compose moves on, ideal for "apply schema then run tests" pipelines.

## Library

SurrealKit can also be used as a Rust library. See [`crates/surrealkit/README.md`](crates/surrealkit/README.md) for the full library API reference.

## Usage

Initialise a new project:

```sh
surrealkit init
```

This creates a `database/` directory with the project scaffolding and lets you pick optional features to include. See [Templates](#templates) for details.

Connection details can be provided via CLI arguments, environment variables, or a `.env` file. The resolution order is: CLI args > system env vars > `.env` file > defaults.

### CLI Arguments

```bash
surrealkit --host http://localhost:8000 --ns my_ns --db my_db --user root --pass root sync
```

| Flag           | Description                                                            | Default                 |
| -------------- | ---------------------------------------------------------------------- | ----------------------- |
| `--host`       | Database host URL                                                      | `http://localhost:8000` |
| `--ns`         | Database namespace                                                     | `db`                    |
| `--db`         | Database name                                                          | `test`                  |
| `--user`       | Database user                                                          | `root`                  |
| `--pass`       | Database password                                                      | `root`                  |
| `--auth-level` | Authentication level: `root`, `namespace` / `ns`, `database` / `db`, or `none` | `root`                  |
| `--token`      | Access token (JWT) to authenticate with instead of `--user` / `--pass` | none                    |

### Connecting with a token

Pass an access token with `--token`, or set `SURREALDB_TOKEN`, to authenticate
with it instead of signing in with a username and password. This suits a
deployment that already holds a token, such as a SurrealDB Cloud owner token,
and saves creating a user only for SurrealKit:

```bash
SURREALDB_TOKEN="$(cat token.jwt)" surrealkit --host wss://my-instance.example.com sync
```

When a token is set, `--user` and `--pass` are not used. `--auth-level` still
says what the token is for (`root` by default): `surrealkit test` reads it to
decide whether each suite gets its own namespace (`root`) or its own database
(`namespace`). A token that fails to authenticate is an error; SurrealKit does
not fall back to the username and password. `surrealkit test --exec` never
passes `SURREALDB_TOKEN` on to the command.

### Version and output for scripts

Like every component of the `surreal` CLI:

- `-v`, `--version` prints `<version> for <os> on <arch>`.
- `-j`, `--json` (or `SURREAL_KIT_JSON=1`) keeps stdout for JSON alone. `typegen`
  writes its schema document there and `test` its report; other commands write
  nothing there, and their progress goes to stderr. `--version --json` prints
  `{"arch", "os", "version"}`.
- A failure prints `error: <message>` on stderr and exits 1, or 2 for a usage
  error. Under `--json` it is one JSON object on stderr instead, with `kind`,
  `message`, `hint`, `command` and `exit_code` among its keys.

```sh
surrealkit --json typegen > schema.json
surrealkit --json test > report.json
```

### Embedded databases

SurrealKit can manage an in-process SurrealDB by pointing `--host` at an embedded endpoint. Authentication is skipped automatically (a fresh embedded datastore has no users):

```bash
surrealkit --host surrealkv://./data --ns my_ns --db my_db sync
surrealkit --host surrealkv://./data --ns my_ns --db my_db seed
```

Embedded schemes: `surrealkv://`, `rocksdb://`, `speedb://`, `mem://`, `file://`, `tikv://`. Pass `--auth-level none` to force the no-signin path on any endpoint.

The **prebuilt CLI bundles only the in-memory engine** to stay light. For a CLI that can open on-disk engines, build with the matching feature:

```bash
cargo install surrealkit --features kv-surrealkv   # or `embedded` for both
```

Embedded engines are single-process, so run the CLI while your application is stopped (it holds an exclusive lock on the datastore). For schema management inside your application at startup, use the [library](crates/surrealkit/README.md) instead, which needs no engine feature on SurrealKit itself.

### Environment Variables

- `SURREALDB_HOST`
- `SURREALDB_NAME`
- `SURREALDB_NAMESPACE`
- `SURREALDB_USER`
- `SURREALDB_PASSWORD`
- `SURREALDB_TOKEN`, an access token used instead of the user and password (see [Connecting with a token](#connecting-with-a-token))
- `SURREALDB_AUTH_LEVEL`, accepted values: `root`, `namespace` / `ns`, `database` / `db`, `none`

> The `DATABASE_*` aliases were removed in 1.0. If one is set without its
> `SURREALDB_*` replacement, SurrealKit fails with an explanatory error rather
> than ignoring it — ignoring it would silently fall back to the defaults and
> connect to the wrong database.
- `SURREALDB_FOLDER` — root folder for schema, rollouts, snapshots, seed, and tests (default: `./database`)
- `SURREALDB_CONNECT_TIMEOUT_SECS` — deadline for connect and sign-in (default: `30`; `0` waits indefinitely)
- `SURREALDB_QUERY_TIMEOUT_SECS` — deadline for a single rollout step's SQL (unset waits indefinitely)

These can be set as system environment variables or in a `.env` file.

SurrealKit creates and manages its internal sync and rollout metadata tables on your configured database.

## Templates

`surrealkit init` scaffolds a project from a template and lets you choose which optional features to include:

```sh
surrealkit init
```

In a terminal this shows a checklist of the template's features. Pick the ones you want and SurrealKit writes their schema, seed, and test files into `database/`. It always creates the base layout first: `schema/`, `rollouts/`, `snapshots/`, `seed/`, `tests/`, `setup.surql`, and `surrealkit.toml`.

### Choosing features without a prompt

When there is no terminal (such as CI) or you pass any of these flags, init runs without prompting:

| Flag             | Behaviour                                                            |
| ---------------- | ------------------------------------------------------------------- |
| `--feature <id>` | Enable a feature by id. Repeatable, and pulls in what it requires.  |
| `-y`, `--yes`    | Take the template's default features.                               |
| `--minimal`      | Scaffold the base project only, with no features.                   |
| `--force`        | Overwrite files that already exist. The default is to skip them.    |

```sh
surrealkit init --feature organizations --feature teams
surrealkit init -y
surrealkit init --minimal
```

A feature can depend on other features. Selecting one adds what it requires, and init prints what it added.

### Using your own template

Point `--from` at a local path or a git repository instead of the bundled template, or pick a bundled template by name with `--template`:

```sh
surrealkit init --from ./path/to/template
surrealkit init --from https://github.com/your-org/your-template.git
surrealkit init --from https://github.com/your-org/your-template.git#v1.0.0
surrealkit init --template default
```

Git sources are cloned with `git clone --depth 1`, so `git` must be on your PATH. Pin a branch, tag, or commit with `#rev`, and target a subdirectory with `#rev:subdir`.

### Template layout

A template is a directory with a `template.toml` manifest plus the files each feature contributes:

```toml
schema_version = 1
name = "default"
display_name = "My starter"
description = "Shown above the feature checklist"

[[features]]
id = "organizations"
name = "Organizations"
description = "Shown next to the feature in the checklist"
default = false
schema   = ["schema/organization/organization.surql"]
seed     = ["seed/organization_permissions.surql"]
suites   = ["tests/suites/organization.toml"]
fixtures = ["tests/fixtures/organization_seed.surql"]

[[features]]
id = "teams"
name = "Teams"
requires = ["organizations"]
schema = ["schema/team/team.surql"]
```

Each feature lists the files it adds, grouped by where they land:

- `schema` files are copied into `database/schema/`
- `seed` files into `database/seed/`
- `suites` files into `database/tests/suites/`
- `fixtures` files into `database/tests/fixtures/`

Set `default = true` to pre-check a feature in the prompt and include it with `-y`. Use `requires` to declare dependencies on other features.

### Bundled template

The bundled template provides an organization and access-control model with four opt-in features:

- **Organizations**: organizations, roles that bundle permissions, a per-app permission catalog, employees, and invitations.
- **Teams**: teams within an organization, with per-member roles.
- **Organization units**: a department and region hierarchy with unit-scoped permissions.
- **Subsidiaries and delegation**: parent and child organizations with cross-org delegated permissions.

Teams, units, and subsidiaries each require the organizations feature.

## Schema Modules and Targets

By default a project has one unnamed schema (`database/schema`) applied to one
database. That is still the default and needs no configuration.

For larger projects, declare **schema modules** — independently tracked sets of
schema files — and **targets** — named databases to apply them to.

```toml
# surrealkit.toml
[schema.core]

[schema.billing]
depends_on = ["core"]

[target.acme]
ns = "acme"
db = "prod"
primary = true

[target.globex]
ns = "globex"
db = "prod"
pass_env = "GLOBEX_DB_PASSWORD"   # never inline a password
```

```
database/
  schema/                    # the default module
  modules/
    core/schema/
    billing/schema/
```

```bash
surrealkit sync                              # every declared module, primary target
surrealkit sync --db scratch                 # every module, the ambient connection with db scratch
surrealkit sync --schema billing             # billing (and core, its dependency)
surrealkit sync --schema billing --no-deps   # billing alone
surrealkit sync --target acme                # every module, one target
surrealkit sync --all                        # the full matrix
surrealkit sync --all --keep-going           # don't stop at the first failure
```

In rc.10, `setup`, `seed`, `status`, `apply` and online `typegen` use one
database. Check the [target selection change](MIGRATING.md#27-verify-the-database-selected-by-each-command-100-rc10)
before upgrading. An explicit target wins, followed by the primary target, a
sole target, then the ambient connection. A selection of several databases
is refused. `test` uses its own per-suite databases and does not accept
`--target` or `--all`.

### Why modules matter

Each module owns its own metadata, so **a module only ever prunes its own
database objects**. Without modules, syncing one schema against a database that
another schema had populated would remove the other's tables.

Named modules live under `modules/<name>/` rather than inside `database/schema`,
because the default module walks its schema directory recursively — nesting would
make it collect the named module's files and claim ownership of them.

Configure a custom location with `[schema.<name>] path` if you need one.

Before opening any database connection, filesystem sync resolves every selected
module and refuses if one has no `.surql` sources. This prevents a wrong working
directory or `--folder` value from becoming setup or prune activity. Use
`--allow-empty-prune` only when an empty source set is intentional; a selection
where no module applies to any target remains an error rather than a successful
no-op.

When `[definitions] strict_duplicates = true` is set in `surrealkit.toml` (or
`--strict-duplicates` is passed to `sync`, `compile`, or `typegen`),
definitions of `table`, `field`, `index`, `event`, `function`, or `analyzer`
that span multiple schema files are refused before connecting or emitting outputs.
Duplicates within a single file and other definition kinds remain warnings.

### Dependencies

`depends_on` orders application, so a module is never applied before what it
depends on. Selecting a module pulls its dependencies in, like `cargo build -p`;
`--no-deps` opts out. Cycles are rejected before anything touches a database.

### Targets and credentials

A target inherits everything it does not set from the ambient configuration
(`--host`/`--ns`/`--db` and the `SURREALDB_*` variables), so it usually only needs
`ns` and `db`.

Passwords are read from the environment via `pass_env`. A literal `pass` or
`password` key in `surrealkit.toml` is rejected, and an unset `pass_env` fails
before any connection is opened rather than part-way through a fan-out.

A target can authenticate with an access token instead, read from the
environment via `token_env`. A literal `token` key is rejected like a password.
A target that inherits an ambient token (`--token` / `SURREALDB_TOKEN`) uses it,
unless it names its own `user` or `pass_env`, in which case it signs in with
those:

```toml
[target.globex]
ns = "globex"
db = "prod"
token_env = "GLOBEX_DB_TOKEN"
```

A target may restrict which modules apply to it:

```toml
[target.warehouse]
ns = "internal"
db = "analytics"
schemas = ["core", "analytics"]
```

It may also override the connection deadlines, which is useful when one target
is across a slower link than the rest:

```toml
[target.warehouse]
connect_timeout_secs = 60   # default 30; 0 waits indefinitely
query_timeout_secs = 900    # default unset, meaning no deadline on step SQL
```

Full key list for `[target.<name>]`: `host`, `ns`, `db`, `user`, `pass_env`,
`token_env`, `auth_level`, `schemas`, `primary`, `connect_timeout_secs`,
`query_timeout_secs`.

Without `--target` or `--all`, a command uses the target marked `primary =
true`, else the only declared target, else the ambient connection. Passing
`--host`, `--ns` or `--db` without `--target` names a connection, so the
command uses the ambient connection instead of the primary target. `sync`,
`seed`, `typegen` and the other single-database commands all resolve their
database this way, so a project's schema and seed data always land together.

**A value set here wins over the equivalent CLI flag and environment variable.**
That holds for every key, not just the timeouts: naming a target selects a
described connection, so `--host` does not override a target's `host`, and
`--connect-timeout-secs 5 --target warehouse` uses the target's
`connect_timeout_secs` if it sets one. Omit the key to inherit, where the order
is CLI flag, then environment variable, then `.env`, then the default.

### Fan-out semantics

Targets are applied one at a time. Modules within a target stop at the first
failure, since they are dependency-ordered and the rest would build on a broken
base; targets also stop at the first failure unless you pass `--keep-going`.

There is no cross-database transaction, so a failed run can leave some targets
applied and others not. Every operation is idempotent, so re-running after a fix
is safe. `surrealkit sync --all` exits non-zero if any pair failed.

## Type Generation

`surrealkit typegen` introspects the live database and emits a JSON description
of its tables, fields, functions and params — and, when configured, TypeScript
types.

```bash
surrealkit typegen                 # writes database/types/schema.json
surrealkit typegen --stdout        # print the JSON instead (TypeScript is still written)
surrealkit typegen --out types.json
surrealkit typegen --target staging
```

Typegen reads one database: the `--target` you name, else the ambient
connection when `--host`/`--ns`/`--db` is given, else the target marked
`primary = true`, else the only declared target, else the ambient connection.
With `--schema`, that target must accept the module (its `schemas` list).
Unknown keys in `[typegen]` are an error, so a misspelt key cannot silently turn
an output off.

When you run `typegen`, `sync` or `compile` from a subdirectory, the CLI uses
the nearest `surrealkit.toml` above it. Configured JSON and TypeScript destinations
are relative to that file. Explicit `--out` and `--typescript` paths stay relative
to your working directory. Source folders still use the usual `--folder` setting.

Run the CLI from the project root when generation would use a parent project's
formatter or external emitter. This includes `typegen --from`, `--check` and
`--stdout`, which can still render configured outputs. A database read with
`typegen --json` returns only the document. It and `sync --dry-run` can read
the parent settings from a subdirectory without running those commands.

Configure the outputs in `surrealkit.toml`:

```toml
[typegen]
# Where generated TypeScript goes. Setting this enables TS generation:
# `surrealkit typegen` and `surrealkit sync` both write it.
typescript = "src/types"

# The file to write in that directory (default: index.ts). Naming it leaves
# index.ts free to be your package's own barrel.
filename = "schema.generated.ts"

# Optional formatter run on the generated file. The path is appended as the
# final argument. Failures are warnings, not errors, unless `strict` is set.
format = "biome check --write"

# Follow each interface with a typed `Table` constant (default: false). Needs
# surrealdb JS SDK 2.1 or later. See "Table constants" below.
table_constants = true

# Where the JSON schema document goes (written as schema.json in that
# directory). Setting this makes `surrealkit sync` write it too, and
# `surrealkit typegen` writes it here instead of database/types.
json = "src/types"

# Fail instead of warning when an output cannot be produced exactly as
# configured: a failing formatter, a kind typegen cannot parse, and in
# `surrealkit sync`, any typegen failure after the schema was applied
# (default: false).
strict = true

# Leave the `generatedAt` timestamp out of the JSON, so the same schema always
# produces the same bytes (default: true).
generated_at = false

# Which schema document the JSON is: 1 (the default, unchanged) or 2, the
# semantic interchange format described below. TypeScript output is the same
# either way.
schema_version = 2
```

#### Table constants

With `table_constants = true`, each generated interface is followed by a
constant that carries both the table name and its record type:

```ts
import { Table } from 'surrealdb';
import type { RecordId } from 'surrealdb';

export interface User {
  id: RecordId<'user'>;
  name: string;
}
export const userTable = new Table<'user', User>('user');
```

SDK calls on the constant then infer the record type, so
`await db.select(userTable)` returns `User` records without a type argument.
The constant is named after the interface in camelCase, followed by `Table`
(`user_profile` gives `userProfileTable`). The option is off by default because
the file then imports `Table` as a value, and `Table` only takes a record type
from SDK 2.1.

Generated files are written atomically (to a temporary sibling, then renamed),
so a bundler or `tsc --watch` never reads half a file and a failure leaves the
previous version in place. A file whose bytes would not change is not rewritten.
The formatter runs on that temporary sibling, which has the same extension and
directory as the real file, so it finds the project's own configuration.

`surrealkit typegen --check` writes nothing and exits non-zero when any
configured output is missing or differs from what would be generated, which
suits a CI freshness check. It compares content: an unchanged schema passes even
though `generatedAt` would be a new time. `--strict` and `--no-generated-at`
turn on `strict` and `generated_at = false` for one run.

Typegen understands every SurrealDB 3.x kind: primitives (including `regex` and
`range`), `option`, `array` and `set` with their exact length, `record`, `table`,
`file` and `geometry` with their name lists, tuples `[A, B]`, object literals
`{ a: int }`, and literal strings, numbers, floats (`1.5f`), decimals (`10dec`),
durations (`1d`) and booleans. Anything it cannot represent is reported as a
diagnostic rather than typed `unknown` without a word: an unparseable kind is an
error (it fails a `strict` run), a `COMPUTED` field without `TYPE` or an `INFO`
category the document does not model (such as `DEFINE MODULE`) is a warning, and
a field without `TYPE` (still `unknown` in `schema.json` and TypeScript) is an
info logged with `--verbose`. The
codes are those of [schema document v2](docs/typegen/schema-document-v2.md#14-diagnostics).

`typescript` can also name the file itself, as in
`typescript = "src/types/database.ts"` (any `.ts`, `.mts` or `.cts` path), in
which case `filename` is not used. `surrealkit typegen --typescript <path>`
overrides the configured path for one run.

`json` can also name the file itself, as in `json = "src/types/database.json"`
(any `.json` path). `surrealkit typegen --out <path>` overrides the configured
path for one run.

With `typescript` or `json` set, `surrealkit sync` regenerates them after
applying schema changes, so the generated types never drift from the database.
Use `json` when you generate your own types from the schema document.

### Schema document v2

With `schema_version = 2` the JSON is [schema document v2](docs/typegen/schema-document-v2.md),
the format code generators read instead of SurrealQL. It describes what the
engine stored, clause by clause: kinds as trees, `DEFAULT`/`VALUE`/`COMPUTED`/
`ASSERT` (with the recognisable assertions structured), `REFERENCE`, permissions,
relation endpoints, record-id key kinds, indexes, events, functions and every
other `DEFINE` family, plus a diagnostic for anything not understood. It carries
no timestamp; `semanticDigest` is a SHA-256 over its semantic content, so the
same schema gives the same digest on every machine, and `provenance` records the
engine and adapter that read it.

Database access definitions carry their optional `AUTHENTICATE` expression, so
changing that policy changes the semantic digest. Older v2 documents without
the property still decode with their existing digest; regenerate them to
include any authentication expressions their schema declares.

The document is read through `INFO … STRUCTURE`, by an adapter for each
supported engine minor (SurrealDB 3.2.x, 3.3.x and 4.0.x). Any other minor is read from
plain `INFO` instead, with the error diagnostic `structure-unsupported-engine`,
so a `strict` run refuses it.

### Compiling without a database

`surrealkit compile` produces schema document v2 from the schema files alone. It
applies the selected modules, in `depends_on` order and the way `sync` would, to
a throwaway embedded in-memory engine, then reads that engine back:

```bash
surrealkit compile                       # writes [typegen] json (schema_version = 2), else database/types/schema.json
surrealkit compile --check               # CI: fail when the committed outputs are stale
surrealkit --schema billing compile      # billing and the modules it depends on
surrealkit compile --allow-experimental surrealism
```

It needs no server and reads no connection settings (`SURREALDB_*`, `.env`,
targets), so it runs in a build with no credentials and no network. Template
variables come from `surrealkit.toml [variables]` and `--var` only; compile
ignores `SURREALKIT_VAR_*` in the environment and `.env`, so a checkout compiles to the same
bytes everywhere. The engine itself has no network access (`http::*` is refused)
and no scripting. It is strict by default: an error diagnostic fails the command
(`--lenient` logs it instead). A configured `[typegen] typescript` is written too, from the same
engine, and what it cannot represent fails a strict compile as well. Because `sync` and `typegen`
write `[typegen] json` in the configured version, compile writes that file only when the project
sets `schema_version = 2` (otherwise use `--out` or `--stdout`). Accesses and users defined `ON
NAMESPACE` or `ON ROOT` are not part of the document, and each is reported as a warning. Schemas that use `DEFINE MODULE` need the `surrealism` capability, from
`--allow-experimental` or:

```toml
[typegen]
experimental = ["surrealism"]
```

SurrealDB 4.0 gates nothing else: `DEFINE BUCKET` and `DEFINE CONFIG GRAPHQL` need no
capability. `files` and `gql` are still accepted, change nothing and are recorded in
`provenance.capabilities`.

The compiled document equals what `surrealkit typegen` reads from a database
synced from the same files on the same engine minor: SurrealKit's test suite
checks it against a live SurrealDB 4.0.2 server. The embedded engine is
always SurrealKit's own `surrealdb` version (4.0), so a project deploying to 3.3
gets a document shaped by 4.0, and a nested field whose parent is not declared is
refused, as 4.0 refuses it. Name the minor you deploy to and compile
reports the error `compile-engine-mismatch` when it differs:

```toml
[typegen]
engine = "3.3"
```

A module that defines the same entity twice gets the warning
`definition-duplicate`, since raw SurrealQL and SurrealKit's `OVERWRITE` would
deploy it differently. Set `[definitions] strict_duplicates = true` in
`surrealkit.toml` (or pass `--strict-duplicates`) to promote cross-file
duplicates of `table`, `field`, `index`, `event`, `function`, or `analyzer` to
errors in `compile`, `sync`, and `typegen`. A `DEFINE PARAM` whose `VALUE` changes every time it is
evaluated (`time::now()`, `rand::uuid()`) gets the error
`param-value-nondeterministic`: its stored value would make every compile
different.

`surrealkit typegen --from <schema.json>` produces the configured outputs from a
document on disk instead of a database. A v2 document is decoded strictly and
its `semanticDigest` recomputed, so a hand-edited document is refused. The
TypeScript interfaces are generated from v1 documents only.

The machine-readable contract is the JSON Schema (draft 2020-12)
[`crates/surrealkit/schema/schema-document-v2.schema.json`](crates/surrealkit/schema/schema-document-v2.schema.json),
also exported as `surrealkit::typegen::SCHEMA_DOCUMENT_V2_JSON_SCHEMA`. Every
document SurrealKit generates for its golden corpus is validated against it in
the test suite.

### External emitters

Other generators plug in as external emitters: commands that read schema
document v2 on stdin and print the files they generate.

```toml
[typegen.emit.effect]
command = "effect-surrealkit --store app"
out = "src/generated/surreal"
```

`typegen`, `typegen --from`, `compile` and `sync` (each `sync --watch` change
included) run every configured emitter, then write its files into `out` with the
same guarantees as SurrealKit's own outputs: nothing is written unless every
output rendered, each file is replaced atomically and left alone when
unchanged, files an emitter stops producing are removed, and `--check` reports
missing, stale and extra files without writing. SurrealKit owns `out` and
records what it wrote in `out/.surrealkit-emit.json`; it never overwrites a file
it did not write. A failing emitter fails a strict run, `compile` (even with
`--lenient`, which tolerates diagnostics only) and any `--check`; otherwise it is
skipped with its files untouched. The protocol is specified in
[docs/typegen/external-emitters.md](docs/typegen/external-emitters.md).

An error diagnostic fails `compile` and every strict run. When one is expected and
acceptable, acknowledge its code, with the reason, instead of turning strictness
off; the diagnostic stays in the document, and emitters receive the list too
(`SURREALKIT_EMIT_ACKNOWLEDGE`):

```toml
[typegen]
acknowledge = { "param-value-nondeterministic" = "$started is informational only" }
```

### Effect schemas

[`effect-surrealkit`](packages/effect-surrealkit) is the reference emitter: it
turns schema document v2 into [Effect](https://effect.website) v4 schemas whose
`Type` and `Encoded` match what the JavaScript SDK (`surrealdb` 3.0) returns
and accepts, plus runtime codecs for every SurrealDB value.

`effect-surrealkit` is not published to npm yet. Build it from this repository
(`packages/effect-surrealkit`: `npm install && npm run build`) and depend on that
directory, or on the package from a Git checkout (its `prepare` script builds it),
with `effect` 4 (4.1.7 or later) and `surrealdb` 3.0 (3.0.0-alpha.3 or later) as
peers, on Node 22.21.1 or later.

```toml
# surrealkit.toml
[typegen.emit.effect]
command = "effect-surrealkit --store app"   # store: the brand of this schema's record ids
out = "src/generated/surreal"
```

`surrealkit compile` (or `typegen`, or a `sync` that changed something) then
writes, per table, a select schema for a stored row and one input schema per write
operation — `PersonCreate`, `PersonMerge`, `PersonContent` — derived from the
field-presence matrix of the contract, so a `READONLY` or `COMPUTED` field in a
merge, a missing required field on create, a record id of the wrong table, a
relation endpoint of the wrong table or a wrong function argument tuple are
compile-time errors. Record ids are branded per store, relations get endpoint
descriptors, `record<a | b>` a tagged representation, functions their argument
tuples, and `manifest.ts` the `semanticDigest` the modules came from.
Integers are safe JavaScript numbers by default and fail loudly beyond ±(2^53 − 1);
`--int bigint` switches to exact int64. See the
[package README](packages/effect-surrealkit/README.md) and the
[example project](examples/effect-typegen).

To test generated code against a real database, let `surrealkit test` prepare
one: `surrealkit test --exec "<your test command>"` syncs the schema into a
disposable database, hands the command its coordinates, a token scoped to that
database and the schema digest, and removes the database afterwards (see
[Running your own tests against the suite database](#running-your-own-tests-against-the-suite-database)).
effect-surrealkit's own round-trip properties run that way.

## MCP Server

`surrealkit mcp` exposes SurrealKit project tools to an AI coding agent over the
[Model Context Protocol](https://modelcontextprotocol.io), on stdio. Instead of
shelling out and parsing human output, an agent gets typed tools, structured
results, and the project's own files as MCP resources.

Point your editor at the binary. The server operates on the project it is started
in, so `cwd` matters:

```json
{
    "mcpServers": {
        "surrealkit": {
            "command": "surrealkit",
            "args": ["mcp"],
            "cwd": "/path/to/your/project"
        }
    }
}
```

That file is `.mcp.json` for Claude Code, `claude_desktop_config.json` for Claude
Desktop, and `.cursor/mcp.json` for Cursor. If you installed through the `surreal`
CLI, use `"command": "surreal"` with `"args": ["kit", "mcp"]`. Prebuilt binaries
and the Docker image ship with the server enabled; from source, build with
`--features mcp`.

Connection details come from the server's own environment and flags: the same
`SURREALDB_*` variables, `.env` file and `--host`/`--ns`/`--db` flags the CLI uses.
Flags passed to the server become its defaults. A tool that connects to a
database selects one target. For example, start the server with these defaults.

```bash
surrealkit --ns my_ns --db my_db mcp
```

### What it exposes

The 22 tools include `project_info`, `setup`, `sync`, `seed`, `apply`, `compile`,
`typegen`, `test`, `init`, `compat_status`, `compat_raise`, and the rollout family
(`rollout_baseline`, `rollout_plan`, `rollout_lint`, `rollout_start`,
`rollout_complete`, `rollout_rollback`, `rollout_repair`, `rollout_status`,
`rollout_up`, `rollout_freeze`, `rollout_discard`). `rollout_up` is the deploy path for a
database that is several rollouts behind, as `surrealkit rollout up` is.

Resources under `surrealkit://` cover the project config, schema and seed files,
rollout manifests and test suites, so an agent can read the project without
guessing at paths.

Prompts cover the workflows that need judgement rather than an API call:
`author_rollout`, `diagnose_rollout`, `review_sync` and `write_test_suite`.

### Inspect a schema offline

Call `compile` with empty arguments to read the local schema in dependency
order. The tool returns a v2 document with its semantic digest, source
provenance and diagnostics. To select a module, use a tool request like this
when the project declares a `billing` schema.

```json
{ "name": "compile", "arguments": { "schema": ["billing"] } }
```

The inputs are `schema`, `all`, `no_deps`, `folder` and `vars`. A call's
variables override startup `--var` values, which override project variables.
Offline compilation ignores ambient template variables and dotenv values.
It uses an isolated in-memory engine with networking disabled. It requires
`kv-mem` and returns an error when that engine is unavailable. A strict
diagnostic failure returns a tool error.

This tool never invokes formatters or emitters and never writes generated
files, even on a server that allows configured commands. It rejects target
and output arguments. Use `typegen` without `write` to inspect a live
database separately. Compiling files alone cannot establish live schema
agreement.

The engine can use system temporary storage. SurrealDB 4.0.2 creates a
temporary lock while compiling even small inputs. The compiler waits for
engine shutdown before replying. Use a system temporary directory outside
the project. Hosts requiring zero filesystem activity should leave this
tool unused.

### Configured commands

Project formatters and external emitters are disabled by default over MCP.
For a project where you have reviewed those tools, start the server with
`surrealkit mcp --allow-configured-commands`. Confirm the specific operation
in the host and pass `confirm_commands: true` on that call. For example,
to generate files after reviewing the configured commands, use

```json
{ "name": "typegen", "arguments": { "write": true, "confirm_commands": true } }
```

| Call | Command approval |
| --- | --- |
| `compile`, read-only `typegen` or `sync` with `dry_run: true` | No commands run. |
| Writing `typegen` or applying `sync` with no configured emitter or applicable formatter | No command approval needed. |
| Writing `typegen` or applying `sync` with a configured emitter or a formatter for TypeScript output | Both startup opt-in and per-call confirmation are required before connecting or writing. |

For `sync` the check runs before the server knows which outputs need a
refresh. The pruning flag `confirm` remains separate. Setting `no_prune`
only disables pruning. Neither approval permits the caller to choose a
command. Keep `test --exec` in the CLI. A confirmation field is supplied
by the caller, so review each request in the MCP host.

### Safety

Tools that can destroy data (`sync` when it would prune, `apply`, `seed --force`,
`compat_raise`, `rollout_up`, `rollout_complete`, `rollout_rollback`,
`rollout_baseline` and `rollout_discard`) refuse to run until they are called again with `confirm: true`.
The refusal names the destination and what would be removed, so the agent has
something concrete to show you.

Be clear about what that gate is, though: `confirm` is a field the caller fills
in, so it is not an authorization boundary. It exists to make the blast radius
impossible to miss and to give your editor's approval prompt something to render.
The real boundaries are that prompt, the transport (stdio means the server runs as
you, launched by your editor, with no network surface), and the permissions of the
database user it signs in as.

Three further guarantees are enforced by tests rather than convention:

- Credentials are never tool inputs. Databases are addressed by target name from
  `[target.<name>]`, so the reachable set is enumerated in source control and each
  password comes from the server's environment via `pass_env`. No tool can set a
  host, a namespace or a password. That is what keeps a destructive confirmation
  meaningful, since the target cannot be swapped after you approve it.
- Paths cannot escape the project. `apply`, the rollout selectors and every
  resource URI are resolved against the project root and canonicalised, so a
  symlink pointing outside is refused too. A rollout manifest's own `id` must be a
  plain name as well, since it names the directory `rollout_discard` deletes.
- Secrets are redacted from resources. Test suites are served with their inline
  `password`/`token` actor fields blanked, and `.env` is not reachable at all.

### Limitations

`sync --watch` is not exposed: a watch loop never returns, so it cannot be a tool
call. Run it in a terminal. `init --from <git-url>` is CLI-only, because fetching
an arbitrary git URL should be something you typed rather than something a model
chose.

A streamable-HTTP transport is deliberately not shipped yet. In MCP's stateless
HTTP mode there is no handshake requirement, so an unauthenticated port would let
a single POST invoke `apply`, which runs arbitrary SurrealQL, against whatever
the server can reach. It will land once its authentication story is designed.

## Vite Plugin

[`vite-plugin-surrealkit`](packages/vite-plugin-surrealkit) runs `surrealkit sync`
from a Vite dev server or build, so schema changes apply as you edit.

```bash
npm install --save-dev vite-plugin-surrealkit
```

```ts
// vite.config.ts
import { surrealkitPlugin } from "vite-plugin-surrealkit";

export default defineConfig({
    plugins: [
        surrealkitPlugin({
            schemas: ["core", "billing"],   // optional: restrict modules
            reloadOnSync: true,
        }),
    ],
});
```

With `mode: 'generate'` it runs `surrealkit compile` instead, never `sync`: generated
modules (for example the Effect schemas above) are rebuilt as you edit `.surql`
files, without a database.

Requires Vite 8. See the
[plugin README](packages/vite-plugin-surrealkit/README.md) for all options.

## Team Workflow

SurrealKit now separates schema authoring, dev sync, and shared/prod rollouts:

### Sync vs Rollouts

Try [a first rollout on a populated database](examples/first-rollout/README.md) for a complete index addition, rollback and readback.

- `surrealkit sync` is the fast desired-state reconciler for local, preview, and other disposable databases.
- `surrealkit sync` applies changed schema files and automatically removes SurrealKit-managed objects that were deleted from `database/schema`.
- `surrealkit rollout ...` is the production/shared-database migration path.
- `surrealkit rollout plan` turns the desired-state diff into a reviewed manifest in `database/rollouts/*.toml`.
- `surrealkit rollout start` applies the non-destructive expansion phase and records resumable state in the database.
- `surrealkit rollout complete` performs the destructive contract phase, including removing legacy objects after application cutover.
- Use `sync` when it is safe for the database to match local files immediately. Use `rollout` when changes need review, staged execution, rollback, or operator-controlled cutover.

1. Edit desired state in `database/schema/*.surql`
2. Reconcile local or disposable DBs with managed auto-prune:

```sh
surrealkit sync
```

3. Watch mode for local development, including file deletions:

```sh
surrealkit sync --watch
```

4. Baseline an existing shared/prod database before the first rollout:

```sh
surrealkit rollout baseline
```

5. Generate a rollout manifest from the current desired-state diff:

```sh
surrealkit rollout plan --name add_customer_indexes
```

`plan` handles additions and removals on its own. A change to an entity that
already exists — tightening an `ASSERT`, adjusting `PERMISSIONS` — needs
`--allow-modified`:

```sh
surrealkit rollout plan --name tighten_age_assert --allow-modified
```

The opt-in is about rollback, not about applying the change: applying it is just
`DEFINE ... OVERWRITE`. Undoing it means restoring the previous definition, which
`start` captures from the live database before the expand phase. That is a clean
undo for `ASSERT`, `PERMISSIONS` and `COMMENT`, and only a partial one for `TYPE`,
`VALUE` or `DEFAULT` changes, since it reverses the schema but not data written
under the new definition. Such a rollout is recorded as
`reversibility: definition_only` and `rollout status` says so.

`plan` freezes a copy of every schema file the rollout changes into a directory
beside the manifest, `database/rollouts/<id>/`, and records each file's sha256 in
the manifest. The rollout applies those copies, not whatever `database/schema`
holds when it runs, so a rollout planned for release 1.0.3 still applies 1.0.3's
SQL when a database catches up to 1.0.5. Frozen files are what was reviewed:
editing one fails the rollout with a hash mismatch; plan a new rollout instead.

`plan` also writes the snapshots, so commit the manifest, its directory and the
snapshots together. Reverting a plan you decided not to run means reverting all
three.

Steps you add to a manifest by hand (a `run_sql` backfill, an `assert_sql`
check) travel with it, and run wherever it runs.

6. Deploy with `rollout up`, let application cutover happen, then complete:

```sh
surrealkit rollout up               # every pending rollout, in order
# deploy the application
surrealkit rollout up --complete    # finish the newest
```

`up` works out where the database is (from its completed rollouts, or for a
database that has only been baselined, from the file hashes `baseline` stored)
and runs every rollout it has not run yet, in order. Each one is started and
completed, except the newest, which is started and left `ready_to_complete` so
the old and new application can overlap. Running `up` again leaves it waiting;
`up --complete` or `rollout complete <id>` finishes it.

Catching up across several releases runs the older rollouts' contract phases
straight away, so anything they remove is gone before the new application
starts. That is the same as running each release's deploy in turn.

Rollouts can still be driven one at a time:

```sh
surrealkit rollout start 20260302153045__add_customer_indexes
surrealkit rollout complete 20260302153045__add_customer_indexes
```

`start` refuses a rollout whose predecessors have not run here, and names them.

`surrealkit rollout up --dry-run` shows what would run. `--from <id>` names the
first rollout a database still needs, when its history cannot say: say, one
whose schema was applied by hand.

A new database should get its schema with `surrealkit sync` and then
`surrealkit rollout baseline`, after which `up` has nothing to do. If the first
rollout in the project was planned from an empty schema folder, `up` can also
build a database from nothing.

7. Roll back an in-flight rollout if needed:

```sh
surrealkit rollout rollback 20260302153045__add_customer_indexes
```

A rolled-back rollout leaves the database where it was before it, and nothing
planned after it can run until you decide what to do with it. `rollout up`
stops and asks; it does not re-run it on its own. Either:

- fix whatever made you roll it back, then run it again by name. `up` carries
  on from there:

  ```sh
  surrealkit rollout start 20260302153045__add_customer_indexes
  surrealkit rollout up
  ```

- or drop it from the project and plan again:

  ```sh
  surrealkit rollout discard 20260302153045__add_customer_indexes
  surrealkit rollout plan --name add_customer_indexes
  ```

  `discard` deletes the manifest and its directory, and puts `snapshots/` back
  to where they were before it was planned. Each rollout's directory keeps
  those snapshots for this. Deleting a manifest by hand leaves the snapshots at
  the end of the discarded rollout, so the next plan would find nothing to do.
  Only discard the newest rollout, and only one that no database has completed:
  a database that ran it can no longer be placed in the chain.

Generated rollout manifests are written to `database/rollouts/*.toml`.
Local snapshots are tracked in:

- `database/snapshots/schema_snapshot.json`
- `database/snapshots/catalog_snapshot.json`

To validate a rollout manifest without mutating the database:

```sh
surrealkit rollout lint 20260302153045__add_customer_indexes
```

Without an id, `lint` checks every manifest and how they chain, without
connecting. That suits a CI check:

```sh
surrealkit rollout lint
```

It fails on:
- two rollouts planned from the same snapshots (two branches each ran `plan`;
  delete the later one and plan it again after merging)
- a gap in the chain
- a frozen file that does not match its manifest
- schema files that no rollout plans yet

Manifests planned before 1.0.0-beta.6 do not carry their SQL, and can only run
against the schema they were planned from. `lint` lists them. To let a
database catch up across one, check out the commit that planned it and run:

```sh
surrealkit rollout freeze 20260302153045__add_customer_indexes
```

If you check out on Windows, keep git from converting line endings in frozen
files, which would change their hashes:

```gitattributes
database/rollouts/** -text
```

`rollout status` lists, after the rollout records:
- a rollout in flight (started, not completed) or rolled back here;
- what is still pending, in order;
- any rollout the database moved past without running, whose data steps never
  ran there.

To inspect rollout state stored in the database:

```sh
surrealkit rollout status
```

If managed destructive prune is enabled against a shared DB, SurrealKit requires explicit override:

```sh
surrealkit sync --allow-shared-prune
```

To allow non-`DEFINE` statements (e.g. `INSERT`, `UPDATE`, `CREATE`) in schema files:

```sh
surrealkit sync --allow-all-statements
```

### How schema files are applied

Sync and rollouts re-apply whole files, so every `DEFINE` is made safe to run
again: SurrealKit adds `OVERWRITE`, and turns `IF NOT EXISTS` into `OVERWRITE`
so a changed definition is applied. Everything else in the statement, comments
and regex literals included, reaches the server exactly as written.

`DEFINE SEQUENCE` is the exception, because a sequence's definition carries its
counter: `OVERWRITE` puts it back to `START`, and the ids it hands out next
collide with existing records.
A plain `DEFINE SEQUENCE` is applied as `IF NOT EXISTS`, and an explicit
`IF NOT EXISTS` is kept. A changed definition therefore does not reach a database
where the sequence exists, and sync says so. An explicit `OVERWRITE` is applied as
written, with a warning every time. Reposition a sequence deliberately, in a
rollout `run_sql` step or by hand.

A record `DEFINE ACCESS` with no `WITH JWT ... KEY` gets a new random signing key
every time it is overwritten, which signs every user out. SurrealKit warns when it
applies one. Give it a stable key, for example
`WITH JWT ALGORITHM HS512 KEY ${JWT_SECRET}` with `JWT_SECRET` set in `.env`
(see [Template Variables](#template-variables)).

A file SurrealKit cannot read (an unterminated string, an unmatched bracket, a
`DEFINE` that starts inside another statement) stops sync or plan with the file,
line and column, before anything is applied or pruned.

`surrealkit sync` is the local/dev reconciliation path. `surrealkit rollout ...` is the shared/prod migration path.

### Migrating existing records

SurrealKit needs SurrealDB 4.0 or later. On 4.0, a field definition can say what
the records a table already holds become:

```surql
DEFINE FIELD stock ON product TYPE int
    MIGRATE EXISTING ROWS AS stock_to_int USING <int> $value FALLBACK 0;
```

A database a 4.0 datastore creates is at compatibility level 4. There, a
`SCHEMAFULL` table that holds records refuses a field change they might not fit
unless the definition has this clause, and sync or `rollout start` reports the
refusal with the clause to add. Changing a field to a type that accepts every
value it held, such as `int` to `int | string`, needs no clause.

Keep the clause in the schema file. Each name runs once per table:

- Sync and rollouts check which names each table has run, and apply a statement
  whose name has run without its clause, so later changes to the field still
  land.
- A name reused for a different transform is refused. Give each transform a name
  of its own.
- `USING` reads only `$value`, the field's own value, so a rename needs an
  `UPDATE` that copies the values, which `rollout plan` proposes (see below).
- A field an index reads cannot be migrated while the index exists. SurrealKit
  removes such indexes, applies the file and defines them again. Define an index
  after the field it reads.
- `ALTER TABLE t MIGRATE EXISTING ROWS AS n REMOVE UNDECLARED FIELDS` may sit in a
  schema file, to clear the fields a table no longer declares.

In a rollout, a migrated field is planned without `--allow-modified`. Its
rollback is a reverse migration that you write: `rollout plan` adds a
`revert_migration` step with an empty `using` (and `fallback`), and `rollout
lint` and `rollout start` refuse the manifest until it is filled in with an
expression SurrealDB accepts. If the server refuses it when the rollback runs,
fix the step and run `rollout rollback` again. Delete the step instead to make
the rollout irreversible. A rollout started again after a rollback runs its
migration again under a new name, since SurrealDB runs each name once. The complete phase starts with an
`await_migrations` step, which waits for SurrealDB to finish rewriting and
checking the migrated tables.

A migration converts each record from the moment it commits, so code still
reading the old shape sees the new values at once. For a change without
downtime, add a new field, backfill it, and remove the old one in a later
rollout.

At level 4, `REMOVE FIELD` on a `SCHEMAFULL` table also clears the values the
field held. Sync's prune and a rollout's contract phase say so for each field
they remove.

#### Renaming a field

SurrealDB has no statement that renames a field or carries its values to a new
name, so a rename is a new field, a copy, and the removal of the old field.
When a plan removes one field and adds another on the same `SCHEMAFULL` table,
and the two are defined the same apart from the name, `rollout plan` proposes
the rename:

```toml
[[renames]]
kind = "field"
scope = "person"
from = "email"
to = "mail"
step = "copy_person_email_to_mail"
confirmed = false

[[steps]]
id = "copy_person_email_to_mail"
phase = "start"
kind = "run_sql"
sql = "UPDATE person SET mail = email WHERE email != NONE;"
```

The copy runs in the start phase, after the new field is defined. The old field
is removed in the complete phase, so between the two both fields hold the
values. `rollout lint`, `rollout start` and `rollout up` refuse the manifest
until you have checked the copy and set `confirmed = true`. They also refuse
an entry whose copy step is gone: without it the rollout would add the new
field empty and remove the old one with its values.

If it is not a rename, do not edit the manifest. Run `surrealkit rollout
discard <id>`, which deletes it and puts the snapshots back, and plan the
addition and the removal in separate rollouts.

- Only a `SCHEMAFULL` table gets a proposal, and only when the rollout leaves
  its `DEFINE TABLE` as it was. On a schemaless table `plan` proposes nothing
  and warns, naming the pair: a schemaless table can already hold values under
  the new name, which the copy would overwrite, and removing a field there
  does not clear its values, so a rollback would leave the copies behind.
  Neither can be undone without guessing which values were there first, so
  plan such a rename by hand. `rollout lint`, `rollout start` and `rollout up`
  hold a `[[renames]]` entry written by hand to the same rule: they refuse one
  whose table the rollout's schema files do not define as `SCHEMAFULL`, and
  `start` and `up` also refuse one whose table the database does not define
  as `SCHEMAFULL` yet.
- `rollout start` and `rollout up` refuse a rollout with a confirmed rename on
  a database below compatibility level 4, before anything runs. There
  `REMOVE FIELD` leaves a field's values too, so a rollback could not undo the
  copy, and a value a record already held under the new name would be lost.
  Raise the database with `surrealkit compat raise --yes --wait` (see below)
  and start the rollout again. These checks guard the copy, so they apply only
  while the start phase still has to run: a rollout already ready to complete
  (or completing) is judged by its state, as any other is, and `complete` and
  `up --complete` finish it.
- An entry with no `step` that is not confirmed is a legacy hint, as releases
  before rename proposals wrote one in the then-reserved `renames`. Nothing
  runs it, as before: `lint`, `start` and `up` accept the rollout and warn
  that the hint is ignored, and the rollout keeps its checksum. An entry with
  `confirmed = true` and no `step` is refused.
- Whitespace and comments do not count, and neither does a `MIGRATE EXISTING
  ROWS` clause on the new field, which level 4 needs when the table holds
  records and the field's `TYPE` does not accept `NONE`.
- Only top-level fields pair. A nested field moves with its parent.
- A field with `READONLY` gets no proposal, because SurrealDB refuses the
  copy. Neither does one with `VALUE`, which the `UPDATE` would evaluate again,
  or `COMPUTED`, which stores nothing.
- When the fields could pair in more than one way, `plan` proposes none of them
  and names the candidates.
- Without a proposal, `plan` refuses an add and a remove on one table as
  before. Rename one field per rollout, or write the manifest by hand.
- The copy is an `UPDATE`, so it fires `UPDATE` events, and it evaluates the
  `VALUE` clause of every field on each record it touches, an `updated_at`
  for example.
- A record the old application writes after `start` keeps that write only in
  the old field, which `complete` removes. Stop those writes during the
  rollout, or add your own copy for them before completing.

The `rollout_plan` MCP tool lists the proposals in its result as `renames`.

A database a 3.x datastore created stays at level 3 after the upgrade to 4.0.
`surrealkit compat status` shows the level and what SurrealDB is doing to each
table. `surrealkit compat raise --yes --wait` raises the database to level 4,
waits for SurrealDB to check every `SCHEMAFULL` table, and names the schema file
and clause to fix for each field whose records do not fit. Raise the level only
once every node runs 4.0.

### Recovering a stuck rollout

Connect and sign-in are bounded by `--connect-timeout-secs` (30s by default), so
an endpoint that accepts the connection and never responds fails with a message
naming it rather than blocking. Step SQL is not bounded by default — a legitimate
index build can take hours — but every step logs when it starts and every 15
seconds while it runs, so a slow step is distinguishable from a stuck one. Bound
it explicitly with `--query-timeout-secs` when you want to.

If `surrealkit rollout complete` (or `rollback`) is killed mid-flight, the
`__rollout` row can be left in an intermediate state — `running_complete`,
`running_rollback`, or `running_start` — even though the schema is already
materialised. Re-running `complete`/`rollback` will not always heal the
metadata because the SQL steps are already applied.

Use `repair` to finish the metadata transition without re-running any SQL:

```sh
surrealkit rollout repair 20260302153045__add_customer_indexes
```

Behaviour by stuck state:

- `running_complete` → flips to `completed`, restores `target_entities`.
- `running_rollback` → flips to `rolled_back`, restores `source_entities`.
- `running_start` → flips to `failed` with a note; re-run `start`
  (idempotent) or `rollback`.

Repair never re-executes per-step SQL — it only reconciles `__rollout` and
`__entity` so subsequent `sync` / `plan` runs see a clean state.

### Seeding

Seeding runs on demand and is **idempotent**. Each file is tracked in the `__seed` table by a content hash and runs only on first boot or when its content changes, so it is safe to run repeatedly (and on every deploy):

```sh
surrealkit seed           # applies new/changed seed files; skips unchanged ones
surrealkit seed --force   # re-run every seed file, ignoring the tracking table
```

Every `.surql` file under `database/seed/` runs, including files in subdirectories, so seeds can be grouped by area:

```text
database/seed/
├── 000_reference.surql
├── tenants/
│   ├── 010_acme.surql
│   └── 020_globex.surql
└── users/
    └── 010_admins.surql
```

Files run in path order, and a subdirectory sorts by its name: above, `000_reference.surql` runs first, then everything in `tenants/`, then everything in `users/`. Prefix names with numbers when the order matters. Each file is tracked by its path relative to the project folder (`seed/users/010_admins.surql`), so moving a file into or out of a subdirectory runs it again. `embed_seed!` and `surrealkit test` seed the same files in the same order.

To ship seeds inside a binary (no filesystem at runtime), use the library's `embed_seed!` macro. See the [library README](crates/surrealkit/README.md#embedded-seeds-embed_seed--seed).

## Template Variables

Use `${VAR_NAME}` tokens in any `.surql` file (schema, seed, or rollout SQL) and bind values to them at runtime. Useful for credentials, table prefixes, or environment names that differ between dev, staging, and prod.

```sql
-- database/schema/access.surql
REMOVE USER IF EXISTS ${talent_username} ON DATABASE;
DEFINE USER ${talent_username} ON DATABASE PASSWORD "${talent_password}" ROLES EDITOR;

-- database/schema/tables.surql
DEFINE TABLE IF NOT EXISTS ${schema_prefix}_users SCHEMAFULL;
```

### Resolution Priority

Values are resolved in this order (highest wins):

| Source                                      | Example                                             |
| ------------------------------------------- | --------------------------------------------------- |
| `--var KEY=VALUE` CLI flag                  | `surrealkit sync --var schema_prefix=acme`          |
| `SURREALKIT_VAR_<KEY>` environment variable | `SURREALKIT_VAR_SCHEMA_PREFIX=acme surrealkit sync` |
| `KEY` in `.env` / `.env.local`              | `SCHEMA_PREFIX=acme` in `.env`                      |
| `[variables]` section in `surrealkit.toml`  | _(see below)_                                       |

Variable names are case-insensitive: `${FOO}`, `${foo}`, and `${Foo}` all match key `FOO`.

### `surrealkit.toml`

Place a `surrealkit.toml` at the project root (created by `surrealkit init`):

```toml
[variables]
schema_prefix = "myapp"
talent_username = "talent_rw"
talent_password = "change_me_in_prod"
environment = "development"
```

### CLI Flag

`--var` works on `sync`, `seed`, `apply`, and `rollout start/complete/rollback`. Repeatable:

```sh
surrealkit sync --var schema_prefix=acme --var talent_username=talent_rw
surrealkit rollout start my_rollout --var schema_prefix=acme
```

### Environment Variables

Any environment variable prefixed with `SURREALKIT_VAR_` is picked up automatically:

```sh
export SURREALKIT_VAR_SCHEMA_PREFIX=acme
export SURREALKIT_VAR_TALENT_USERNAME=talent_rw
surrealkit sync
```

### `.env` File

A variable is also read, under its own name, from the `.env` file SurrealKit already loads
for its connection settings (`.env.local` instead, when it exists in the working directory):

```sh
# .env
SURREALDB_HOST=http://localhost:8000
JWT_SECRET=change_me
```

```sql
DEFINE ACCESS account ON DATABASE TYPE RECORD
    ...
    WITH JWT ALGORITHM HS512 KEY '${JWT_SECRET}';
```

Keys match case-insensitively, like every other source, and an empty value (`JWT_SECRET=`)
counts as unset. Only the file is read: a plain `JWT_SECRET` exported in your shell is not a
source, so use `SURREALKIT_VAR_JWT_SECRET` or `--var` for that. `surrealkit compile` does not
read `.env` (see [Compiling without a database](#compiling-without-a-database)).

### Escape Sequence

To emit a literal `${...}` (no substitution), double the dollar sign:

```sql
-- $${literal} becomes ${literal} in the output sent to SurrealDB
SET note = 'pass $${MY_VAR} literally';
```

### Where Substitution Runs

Applied: `sync`, `seed`, `apply`, `rollout start`, `rollout complete`, `rollout rollback`.

Not applied: `rollout plan`, `rollout baseline`, `rollout status`, `rollout lint` (no user SQL is executed).

### Undefined Variables

An undefined variable is always a hard error. Surrealkit will not silently skip or leave the token in the SQL:

```
error: template variable 'SCHEMA_PREFIX' is not defined
       (set via --var SCHEMA_PREFIX=VALUE, SURREALKIT_VAR_SCHEMA_PREFIX env var, SCHEMA_PREFIX in .env / .env.local, or surrealkit.toml [variables])
```

### Known Limitations

- **Hash-based re-sync**: `surrealkit sync` tracks schema files by content hash. Changing a variable value does not change the file hash, so sync will not re-apply the file. Touch the file or remove its tracking entry to force re-application.
- **Watch mode**: variables are resolved once at startup. Edits to `surrealkit.toml` or `.env` during `--watch` require a restart.
- **Catalog snapshots**: entity names containing `${VAR}` tokens appear literally in `catalog_snapshot.json` and are not substituted. This affects drift detection for template-named tables; prefer fixed entity names in production schemas.
- **String literals**: substitution is textual, so `${VAR}` inside a SurrealQL string literal is also replaced.

## Testing Framework

[Test cases, fixtures, required fields and failure reports](examples/testing/README.md)

```sh
surrealkit test
```

The runner executes declarative TOML suites from `database/tests/suites/*.toml` and supports:

- SQL assertion tests (`sql_expect`)
- Permission rule matrices (`permissions_matrix`)
- Schema metadata assertions (`schema_metadata`)
- Schema behavior assertions (`schema_behavior`)
- HTTP API endpoint assertions (`api_request`)

By default, each suite runs in an isolated ephemeral namespace/database and fails CI on any test failure.
The runner performs filesystem sync first, so the same non-empty source preflight
applies. Each suite database gets every schema module `surrealkit sync` would
apply, in dependency order; `--schema <NAME>` and `--no-deps` narrow that the
same way. Use `--no-sync` when the suite's fixtures intentionally own the complete
schema instead.

### Testing against replayed rollouts

A suite can get its database's schema from the rollouts instead of sync, the
way production got it:

```toml
# database/tests/config.toml
[defaults]
schema_from = "both"   # "sync" (the default), "rollouts", or "both"
```

With `rollouts`, each suite's database is built by replaying every rollout in
order from an empty database, which needs the first rollout to have been
planned from an empty schema folder. With `both`, every suite runs once on each,
reported as `name [sync]` and `name [rollouts]`. A suite can set `schema_from`
itself, and `surrealkit test --schema-from <source>` overrides both.

Whenever rollouts are replayed, a parity check runs first. It builds one
database with sync and one from the rollouts, and fails on any definition they
disagree on. That is how a schema change nobody planned a rollout for shows up.
Turn it off with:

```toml
[rollouts]
parity = false
```

See [examples/rollout-testing](examples/rollout-testing).

### CLI Flags

`surrealkit test` supports:

- `--suite <glob>`
- `--case <glob>`
- `--tag <tag>` (repeatable)
- `--fail-fast`
- `--parallel <N>`
- `--json-out <path>`
- `--no-setup`
- `--no-sync`
- `--no-seed`
- `--base-url <url>`
- `--timeout-ms <ms>`
- `--keep-db`
- `--schema-from <sync|rollouts|both>` (wins over `schema_from` in a suite and in `[defaults]`)
- `--exec <cmd>` (see below)
- `--exec-root-token` (pass the server-wide root token to `--exec` too)

### Running your own tests against the suite database

`--exec <cmd>` runs a command against each suite's prepared database — set up,
synced (or replayed) and seeded, after the suite's own cases — and before it is
removed. Test code in any language can then run against exactly the schema
SurrealKit prepared, with no credentials of its own:

```bash
surrealkit test --exec "npm run test:db"
```

The command is split on whitespace, with no quoting, so no argument can contain
a space: put such a command in a script. It runs from the current directory, with
the runner's stdin, stdout and stderr. On Windows the program is started
directly, so an npm shim (`name.cmd`) must be named with its extension. It gets the
parent environment without SurrealKit's credentials (`SURREALDB_USER` and
`SURREALDB_PASSWORD`, and their `DATABASE_*` forms), and:

| Variable | Value |
| --- | --- |
| `SURREALKIT_EXEC_ENDPOINT` | the server, as configured (`ws://127.0.0.1:8000`) |
| `SURREALKIT_EXEC_NAMESPACE`, `SURREALKIT_EXEC_DATABASE` | the suite's disposable database |
| `SURREALKIT_EXEC_TOKEN` | a token for `__surrealkit_exec`, a user SurrealKit defines as owner of that database only (valid for an hour) |
| `SURREALKIT_EXEC_TOKEN_<ACTOR>` | an access token per actor of the suite (name upper-cased, other characters as `_`); the root actor's only with `--exec-root-token` |
| `SURREALKIT_EXEC_ACTORS` | the names of those actors, comma-separated |
| `SURREALKIT_EXEC_SCHEMA_DIGEST` | the `semanticDigest` of the database's [schema document v2](docs/typegen/schema-document-v2.md), equal to what `surrealkit compile` reports for the same files |
| `SURREALKIT_EXEC_SUITE`, `SURREALKIT_EXEC_SCHEMA_FROM` | the suite name; `sync` or `rollouts` |
| `SURREALKIT_EXEC_API_URL` | the suite's `/api/<ns>/<db>` base, when `--base-url` is set |

The root actor's token (`SURREALKIT_EXEC_TOKEN_ROOT`) is valid for the whole
server for its lifetime, not just the suite database, so it is passed only with
`--exec-root-token`; prefer `SURREALKIT_EXEC_TOKEN`, especially against a shared
server. The `__surrealkit_exec` user is defined after the schema digest is taken
and goes away with the database.

Its exit status is reported as one more case (`exec: <cmd>`). Without suite files,
one implicit suite named `exec` runs it; a suite with no cases of its own still
runs it. Teardown is unconditional: the database is removed (unless `--keep-db`)
whether preparation, a case or the command failed, and Ctrl-C stops the command
first, then removes the databases before exiting.

### Global Config

Global test settings live in `database/tests/config.toml`.

Example:

```toml
[defaults]
timeout_ms = 10000
base_url = "http://localhost:8000"

[actors.root]
kind = "root"
```

Optional env fallbacks:

- `SURREALKIT_TEST_BASE_URL`
- `SURREALKIT_TEST_TIMEOUT_MS`
- `SURREALDB_HOST` (used as API base URL fallback when test-specific base URL is not set)

### Fixtures and hooks

Fixtures and hooks run SurrealQL against a suite's database. Declare them in
`database/tests/config.toml` to apply them to every suite, or in a suite file to
apply them to that suite only. Each entry takes:

| Field | |
| --- | --- |
| `name` | Shown in errors. Optional. |
| `actor` | The actor that runs it. Defaults to `root`. |
| `sql` | Inline SurrealQL. |
| `file` | A `.surql` file instead of `sql`: relative to `database/tests/` in `config.toml`, and to the suite file's directory in a suite. |

Each entry needs exactly one of `sql` and `file`. A hook that has neither or both
is rejected when the suite loads. `${VAR}` [template variables](#template-variables)
are substituted as in other SurrealQL.

```toml
# database/tests/suites/orders.toml
name = "orders"

[[fixtures]]
name = "access method"
file = "../fixtures/access.surql"

[[before_all]]
name = "reference data"
sql = "CREATE currency:gbp SET symbol = '£';"

[[before_each]]
name = "empty basket"
sql = "DELETE basket; CREATE basket:main SET items = [];"

[[after_each]]
name = "drop orders"
sql = "DELETE order;"

[[after_all]]
name = "audit"
actor = "root"
file = "audit.surql"

[[cases]]
name = "an empty basket totals zero"
kind = "sql_expect"
sql = "RETURN math::sum(basket:main.items.price);"
assertions = [{ path = ".", equals = 0 }]
```

A suite runs them in this order:

1. Setup, sync and seed.
2. `fixtures`: those run as `root` first, then the rest once every actor is signed
   in. Fixtures can therefore define the access methods that record actors sign up through.
3. `before_all`, once, with every actor signed in.
4. For each case: `before_each`, the case, then `after_each`.
5. The `--exec` command, if given.
6. `after_all`, once.
7. Teardown: the database is removed (unless `--keep-db`).

Hooks from `config.toml` wrap a suite's own hooks, in the same way as in other test
frameworks. For `before_all` and `before_each`, the `config.toml` hooks run first and
then the suite's hooks. For `after_each` and `after_all`, the suite's hooks run first
and then the `config.toml` hooks. Within one file, hooks run in the order they are
written.

Cases in a suite share one database. Use `before_each` and `after_each` when every case
must start from the same state.

When a hook fails:

| Hook | Result |
| --- | --- |
| `fixtures` or `before_all` | The suite fails, as when setup or sync fails. No case runs, and `after_all` does not run. |
| `before_each` | That case fails with the hook's error and is not run. `after_each` still runs. |
| `after_each` | That case fails, with the hook's error added to its message. |
| `after_all` | It is reported as one more failed case, named `after_all`, of kind `hook`. |

Hooks are not counted as cases. `after_all` runs after a failed case and after
`--fail-fast` stops a suite early. It does not run when the run is interrupted
(Ctrl-C), because teardown removes the database anyway.

### Example Suite

```toml
name = "security_smoke"
tags = ["smoke", "security"]

[[cases]]
name = "guest_cannot_create_order"
kind = "sql_expect"
actor = "guest"
sql = "CREATE order CONTENT { total: 10 };"
allow = false
error_contains = "permission"

[[cases]]
name = "orders_api_returns_200"
kind = "api_request"
actor = "root"
method = "GET"
path = "/api/orders"
expected_status = 200

[[cases.body_assertions]]
path = "0.id"
exists = true
```

A `sql_expect` case asserts against the result of the first statement in its
`sql`. To check something a write produced, select it in a single statement
(`CREATE ... RETURN AFTER`), or put the write in a fixture and the check in the
case.

An assertion whose `path` (or `header_assertions` `name`) is not present in the result
**fails** with `path '<path>' not found`. This catches typos and queries that matched
zero rows, which would otherwise report a pass without ever running the comparison. To
assert that a field is genuinely absent, state it explicitly with `exists = false` —
that is the only spec that passes on a missing path. TOML has no null, so a field
that is present but `NONE` (JSON `null`) is best checked in the query itself,
e.g. `sql = "RETURN (SELECT VALUE nickname FROM ONLY person:ann) IS NONE"` with
`{ path = ".", equals = true }`.

To compare a returned field against the authenticated actor, use `equals_auth` with `$auth` or `$auth.<property>`:

```toml
[[cases]]
name = "user_can_create_calendar"
kind = "sql_expect"
actor = "user_alice"
sql = "CREATE calendar CONTENT { name: 'Alice Personal' };"
allow = true

[[cases.assertions]]
path = "0.owner"
equals_auth = "$auth.id"
```

### Actor Example (Namespace / Database / Record / Token / Headers)

```toml
[actors.reader]
kind = "database"
namespace = "app"
database = "main"
username_env = "TEST_DB_READER_USER"
password_env = "TEST_DB_READER_PASS"

[actors.access_user]
kind = "record"
access = "app_access"
signup_params = { email = "viewer@example.com", password = "viewer-password" }
signin_params = { email = "viewer@example.com", password = "viewer-password" }

[actors.jwt_actor]
kind = "token"
token_env = "TEST_API_JWT"

[actors.idp_user]
kind = "token"
access = "app"
claims = { sub = "user_123", email = "alice@example.com", "https://example.com/org" = "org_1" }

[actors.custom_client]
kind = "headers"
headers = { "x-tenant-id" = "tenant_a" }
```

For record access actors, `signup_params` is optional and runs before authentication. `signin_params` is used for the actual signin step, and legacy `params` still works as a signin alias for backward compatibility.

### Token actors with claims

A token actor can carry a token you supply (`token` / `token_env`), or have
SurrealKit mint one from `claims`. Minting is for an application that signs
users in with an external identity provider, whose tokens a test cannot get
signed:

```toml
[actors.alice]
kind = "token"
access = "app"            # the DEFINE ACCESS ... ON DATABASE the token is for
claims = { sub = "user_alice", "https://example.com/org" = "org_1" }

[actors.bob]
kind = "token"
access = "app"
claims = { sub = "user_bob", "https://example.com/org" = "org_2" }
```

Each suite generates its own HS512 signing key. Before any actor signs in, every
access method a claims actor names is redefined, in the suite's database only,
to verify tokens with that key: its `URL` or `ALGORITHM ... KEY` clause is
replaced, and its `AUTHENTICATE`, `AUDIENCE`, `DURATION` and other clauses stay
as written. The token is then signed with the suite key. So the access method's
own `AUTHENTICATE` decides who the bearer is, and `$token`, `$auth` and
`$access` hold what they would hold in production. Your project's databases are
never changed.

A minted token carries `iss`, `iat`, `nbf`, `exp` (one hour), `NS`, `DB` and
`AC`, then the actor's `claims`, which take precedence over those defaults. Use
uppercase for SurrealDB's own claims, such as `ID` for a record access without
`AUTHENTICATE`. The access method must be a `JWT` or `RECORD` access defined
`ON DATABASE`; a bearer access has no key to replace and is refused. Token
actors work in every case kind, `permissions_matrix` included, and an actor
whose `AUTHENTICATE` returns a record can be used with `record_id = "$auth"`.

### Permission Matrix Example

```toml
[[cases]]
name = "reader_permissions"
kind = "permissions_matrix"
actor = "reader"
table = "order"
record_id = "perm_test"

[[cases.rules]]
name = "reader can see orders"
action = "select"
allow = true

[[cases.rules]]
action = "update"
allow = false
error_contains = "permission"
```

A rule's `name` is what the report shows; without one it reads `action:update (#2)`.

Update and delete rules act on a copy of the record, with a new id, so the
record itself is untouched. Create rules create a new record with its content.

`record_id = "$auth"` targets the record the actor is signed in as:

```toml
[actors.record]
kind = "record"
access = "human_passphrase"
signup_params = { email = "user@example.test", passphrase = "abc" }
signin_params = { email = "user@example.test", passphrase = "abc" }

[[cases]]
name = "user can be created and signed in and read its own record"
kind = "permissions_matrix"
actor = "record"
table = "user"
record_id = "$auth"

[[cases.rules]]
name = "reads its own record"
action = "select"
allow = true

[[cases.rules]]
name = "updates its own record"
action = "update"
allow = true
```

With `$auth`, update and delete rules act on the record itself, because a
permission written as `WHERE id = $auth` can never match a copy. Root puts the
record back afterwards: an update is reverted with the record's original content
(fields computed with `VALUE` are recomputed then), and a deleted record is
created again (anything the delete cascaded to through `REFERENCE ... ON DELETE`
is not). `table` must be the table of the signed-in record. A create rule on
`$auth` is rejected when the suite loads, since signup already created it.

On a table with a `UNIQUE` index, a copy of a record duplicates the original in
that index, and SurrealDB refuses to create it. Update and delete rules then act
on the record itself and root puts it back afterwards, the same way as for
`$auth` above. A table without a unique index, or one whose copy doesn't
collide, still gets a copy.

A create rule has no record to fall back on. A permission that refuses a create
makes SurrealDB return no record, so an `allow = false` create rule still
passes when the permission says no. When the create is refused by a unique
index instead, the rule fails with a message naming the index, whatever `allow`
says, so a collision is never counted as a denial. To test that a create is
allowed on such a table, use a `sql_expect` case that sets its own unique
values:

```toml
[[cases]]
name = "an admin can create an account"
kind = "sql_expect"
actor = "admin"
sql = "CREATE ONLY account SET email = 'new@example.test', passphrase = 'x'"
assertions = [{ path = "email", equals = "new@example.test" }]
```

### JSON Reports for CI

Generate machine-readable output:

```sh
surrealkit test --json-out database/tests/report.json
```

The command exits non-zero if any case fails. `surrealkit --json test` writes
the same report to stdout instead of the summary.
