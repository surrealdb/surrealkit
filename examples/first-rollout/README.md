# The first rollout on a populated database

This walkthrough uses a disposable SurrealDB 4.x database and the 1.0.0-rc.10 CLI.
It adds an index to a table with one existing row. It exercises both directions
before completing the rollout. Keep a separate verified backup of data and
permissions before adopting any existing database. Rehearse on a copy.

## Choose a starting point

Run the CLI from the directory containing `surrealkit.toml`. Put the desired
schema in `database/schema/`. The CLI's `--folder` selects a different database
directory and takes precedence over `SURREALDB_FOLDER` for connected commands.
For offline compilation supply `--folder` explicitly when using another directory.
Check the [target selection rules](../../MIGRATING.md#27-verify-the-database-selected-by-each-command-100-rc10)
and keep the same connection throughout. Use a scratch project with an empty
`surrealkit.toml` and one verified disposable connection for this exercise.

Save these definitions as `database/schema/01_listing.surql`.

```surql
DEFINE TABLE listing SCHEMAFULL;
DEFINE FIELD title ON listing TYPE string;
```

- On a new, disposable database, run `surrealkit sync` to create the schema.
  Sync can remove objects it previously managed when their source disappears.
- On an existing database, first match every definition in the files with its
  live counterpart. Check indexes, permissions and functions as well as fields.
  Keep earlier migration records and stop the previous migration writer.
  The baseline records the chosen files and their hashes. It cannot reconstruct
  history or prove that existing data satisfies a changed definition.

For a reproducible existing database, apply the two definitions above once in
the database console and insert the following row. Skip this insert when
working with a populated copy that has its own data.

```surql
CREATE listing:example SET title = 'before';
```

## Review the change

Run `surrealkit rollout baseline` while the files still describe the current
schema. Then add `database/schema/02_title.surql` with one new definition.

```surql
DEFINE INDEX by_title ON listing FIELDS title;
```

```sh
surrealkit rollout plan --name index_title
surrealkit rollout up --dry-run
```

Inspect the manifest under `database/rollouts/` and the frozen SQL it names.
Expect one addition, no table removal and a rollback that drops only the index.
Save the manifest, snapshots and referenced SQL with the source. Set `id` to
the generated manifest filename without the `.toml` suffix.

## Prove rollback, then complete

Use `surrealkit rollout start "$id"` to apply the addition. In a separate
connection read the data and inspect the live catalog.

```surql
SELECT VALUE title FROM listing;
INFO FOR TABLE listing;
```

The row still reads `before`. The index list includes `by_title`. Run
`surrealkit rollout rollback "$id"` and repeat the reads. The title is
unchanged and the index is gone. Then reapply the reviewed rollout.

```sh
surrealkit rollout start "$id"
surrealkit rollout complete "$id"
surrealkit rollout up --dry-run
```

Check the title and index once more. Expect no pending rollout. This exercise
only reverses a new index. A completed destructive change may require a
separate data restore or a new forward migration. If a step stops, inspect
`surrealkit rollout status` and [the recovery guide](../../README.md#recovering-a-stuck-rollout)
before attempting another rollout.
