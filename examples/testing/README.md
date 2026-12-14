# Testing Examples (Root + Access User)

This folder provides a full example for SurrealKit's `surrealkit test` runner that covers:

- Tables and field type checks (`string`, `number`, `datetime`)
- Computed field assertions
- Function assertions
- Graph/edge assertions (`RELATE` with relation table)
- Root user vs record access-user permissions
- Record access account provisioning through `SIGNUP`, followed by authentication through `SIGNIN`
- API endpoint examples for both root and access user

## Files

- `config.toml`: global test config with `root` and `access_user` actors
- `fixtures/root_and_access_setup.surql`: schema/access/function/api setup
- `suites/root_access_full_stack.toml`: end-to-end suite

## Run all 14 cases

Use a disposable 4.x server with the test connection configured. Set
`SURREALKIT_TEST_BASE_URL` to its HTTP origin for the two API cases.
From the checkout root, copy these files into a fresh directory with no
other project configuration.

```sh
set -e
project=./testing-example
mkdir "$project"
mkdir -p "$project/database/tests"
cp -R examples/testing/config.toml examples/testing/fixtures examples/testing/suites "$project/database/tests/"
cd "$project"
surrealkit test --no-sync --no-seed --suite '*root_access_full_stack*' --json-out database/tests/report.json
```

The root fixture owns this example's schema. The flags skip the ordinary
schema and seed steps. Keep them off for a project testing its own schema
and seed files. Leave the example's test actors and data in the disposable
project only.

## Write a case

Put `config.toml` under `database/tests/`. A minimal file with a root actor is

```toml
[actors.root]
kind = "root"
```

Save `DEFINE TABLE flag SCHEMALESS;` as `database/tests/fixtures/flag.surql`.
Use this suite as `database/tests/suites/reading.toml`.

```toml
name = "reading"
[[fixtures]]
file = "../fixtures/flag.surql"
[[before_each]]
sql = "CREATE flag:one SET state = 'ready';"
[[after_each]]
sql = "DELETE flag:one;"
[[cases]]
name = "reads the fixture"
kind = "sql_expect"
sql = "RETURN flag:one.state;"
assertions = [{ path = ".", equals = "ready" }]
[[cases]]
name = "runs in a clean slot"
kind = "schema_metadata"
table = "flag"
contains = ["fields"]
```

Run `surrealkit --json test --no-sync --no-seed --suite reading`. Both
cases pass. The second setup creates the same record again, so omitting
the teardown would break it. Paths in a suite are relative to its
directory. Global fixture paths start at the directory of `config.toml`.

Every `[[cases]]` needs a `name` and a `kind`. It accepts optional `tags`
and an `actor`, defaulting to the root actor. The remaining fields depend
on the kind. Use these exact spellings.

| Kind | Required inputs | Other inputs and defaults |
| --- | --- | --- |
| `sql_expect` | `sql` | `allow` defaults to true. Use `error_contains`, `error_code` and `assertions`. The result is the first statement's value. |
| `schema_metadata` | `table` or `sql` | `sql` takes precedence. Use `contains` and `assertions` to check the result. |
| `schema_behavior` | `action_sql` | `setup_sql` is an array. `expect_success` defaults to true. Use `expect_error_contains`, `verify_sql` and `assertions`. |
| `permissions_matrix` | `table` and nonempty `rules` | `record_id` selects a key. Each rule needs `action`, one of `create`, `select`, `update`, `delete` and `query`. Give `query` its `sql`. Rules also take `name`, `allow` (true by default) and `error_contains`. |
| `api_request` | `path` and `expected_status` | `method` defaults to `GET`. Use `headers`, `body`, `timeout_ms`, `body_assertions` and `header_assertions`. |

A JSON assertion takes a `path` and a check such as `equals`, `exists`,
`contains`, `regex` or `equals_auth`. Use `.` for the whole value. A header
assertion takes its `name` and a check such as `equals` or `exists`.

## Read a failure

Change `equals = "ready"` to `equals = "complete"` and rerun. The command
exits nonzero. The JSON report on stdout identifies the failed case and
lists each assertion under `suites[].cases[].assertions[]`. Here the query
succeeds but the assertion at `.` reports expected `complete` and actual
`ready`. The second case still runs. Restore the expected value and verify
both pass. A missing `kind` or misspelled field instead reports the suite
path and a TOML location on stderr. A missing fixture names the path it
tried to read. Keep reports with the test data they may contain.

## Notes

- The suite uses a `record` access actor (`kind = "record"`) with `access = "app_access"`.
- `access_user` is created by the runner with `signup_params`, then authenticated with `signin_params`, so the test setup exercises the access method instead of relying on a pre-created fixture account.
- JSON assertions can compare a returned field to the authenticated actor with `equals_auth = "$auth.id"` or another `$auth.<property>` reference.
- The fixture defines `/test` for the two API cases. The runner resolves it against the configured HTTP origin.
- The runner uses ephemeral namespace/database isolation by default.
