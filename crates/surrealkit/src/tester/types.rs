use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default)]
pub struct TestOpts {
	pub suite: Option<String>,
	pub case: Option<String>,
	pub tags: Vec<String>,
	pub fail_fast: bool,
	pub parallel: usize,
	pub json_out: Option<PathBuf>,
	pub no_setup: bool,
	pub no_sync: bool,
	pub no_seed: bool,
	pub base_url: Option<String>,
	pub timeout_ms: Option<u64>,
	pub keep_db: bool,
	/// How each suite's database gets its schema, overriding the config files.
	pub schema_from: Option<SchemaSource>,
	/// Schema modules `sync` applies to each suite database, with their dependencies
	/// unless [`TestOpts::no_deps`]. Empty: every module `surrealkit.toml` declares, else
	/// the default module, as `surrealkit sync` selects them.
	pub schema: Vec<String>,
	/// Apply only the [`TestOpts::schema`] modules, not the modules they depend on.
	pub no_deps: bool,
	/// The `surrealkit.toml` declaring the schema modules. `None` looks for one in the
	/// working directory and its parents.
	pub config: Option<PathBuf>,
	/// A command (program and arguments) run against each suite's prepared database, after
	/// its cases and before the database is removed; empty for none. Besides the parent's
	/// environment it receives:
	///
	/// - `SURREALKIT_EXEC_ENDPOINT`: the server, as configured (`ws://127.0.0.1:8000`);
	/// - `SURREALKIT_EXEC_NAMESPACE`, `SURREALKIT_EXEC_DATABASE`: the suite's disposable database;
	/// - `SURREALKIT_EXEC_TOKEN`: a token for a user SurrealKit defines on that database
	///   (`__surrealkit_exec`, owner of that database only, valid for an hour);
	/// - `SURREALKIT_EXEC_TOKEN_<ACTOR>`: an access token for every actor of the suite but the
	///   root one, `ROOT` too with [`TestOpts::exec_root_token`] (the name upper-cased, every
	///   character but A–Z and 0–9 as `_`), and `SURREALKIT_EXEC_ACTORS`, those actors' names,
	///   comma-separated and sorted;
	/// - `SURREALKIT_EXEC_SCHEMA_DIGEST`: the `semanticDigest` of the prepared database's schema
	///   document v2, so a command can check it runs against the schema its code was generated
	///   from;
	/// - `SURREALKIT_EXEC_SUITE`, `SURREALKIT_EXEC_SCHEMA_FROM` (`sync` or `rollouts`);
	/// - `SURREALKIT_EXEC_API_URL`: the suite's `/api/<ns>/<db>` base, when a base URL is set.
	pub exec: Vec<String>,
	/// Also pass the root actor's token, `SURREALKIT_EXEC_TOKEN_ROOT`, to [`TestOpts::exec`].
	/// That token is valid for the whole server, not just the suite database:
	/// `--exec-root-token`.
	pub exec_root_token: bool,
}

/// How a suite's database gets its schema: the command line wins, then the suite, then
/// `[defaults]`, then `sync`.
pub fn effective_schema_source(
	cli: Option<SchemaSource>,
	suite: Option<SchemaSource>,
	defaults: Option<SchemaSource>,
) -> SchemaSource {
	cli.or(suite).or(defaults).unwrap_or(SchemaSource::Sync)
}

/// How a suite's database gets its schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "cli", derive(clap::ValueEnum))]
pub enum SchemaSource {
	/// `surrealkit sync` from the schema folder. The default.
	Sync,
	/// Every rollout in `rollouts/`, replayed in order from an empty database,
	/// the way a production database got its schema.
	Rollouts,
	/// Each suite twice, once on each, reported separately.
	Both,
}

impl SchemaSource {
	/// The single sources this expands to.
	pub fn sources(self) -> &'static [SchemaSource] {
		match self {
			Self::Sync => &[Self::Sync],
			Self::Rollouts => &[Self::Rollouts],
			Self::Both => &[Self::Sync, Self::Rollouts],
		}
	}

	pub fn label(self) -> &'static str {
		match self {
			Self::Sync => "sync",
			Self::Rollouts => "rollouts",
			Self::Both => "both",
		}
	}
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct GlobalTestConfig {
	#[serde(default)]
	pub defaults: GlobalDefaults,
	#[serde(default)]
	pub rollouts: RolloutTestConfig,
	#[serde(default)]
	pub actors: BTreeMap<String, ActorSpec>,
	#[serde(default)]
	pub fixtures: Vec<FixtureSpec>,
	/// Run once, after the fixtures, before the first case. See [`HookPoint`].
	#[serde(default)]
	pub before_all: Vec<FixtureSpec>,
	/// Run before every case.
	#[serde(default)]
	pub before_each: Vec<FixtureSpec>,
	/// Run after every case, whether it passed or not.
	#[serde(default)]
	pub after_each: Vec<FixtureSpec>,
	/// Run once, after the last case and the `--exec` command.
	#[serde(default)]
	pub after_all: Vec<FixtureSpec>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct GlobalDefaults {
	pub base_url: Option<String>,
	pub timeout_ms: Option<u64>,
	/// How suites get their schema unless a suite says otherwise.
	pub schema_from: Option<SchemaSource>,
}

/// The `[rollouts]` section of `tests/config.toml`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RolloutTestConfig {
	/// Before any suite runs on replayed rollouts, build one database with sync
	/// and one from the rollouts, and fail if their schemas differ. On by
	/// default.
	pub parity: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuiteSpec {
	pub name: Option<String>,
	/// How this suite's database gets its schema, overriding `[defaults]`.
	pub schema_from: Option<SchemaSource>,
	#[serde(default)]
	pub tags: Vec<String>,
	#[serde(default)]
	pub actors: BTreeMap<String, ActorSpec>,
	#[serde(default)]
	pub fixtures: Vec<FixtureSpec>,
	/// Run once, after the fixtures, before the first case. See [`HookPoint`].
	#[serde(default)]
	pub before_all: Vec<FixtureSpec>,
	/// Run before every case.
	#[serde(default)]
	pub before_each: Vec<FixtureSpec>,
	/// Run after every case, whether it passed or not.
	#[serde(default)]
	pub after_each: Vec<FixtureSpec>,
	/// Run once, after the last case and the `--exec` command.
	#[serde(default)]
	pub after_all: Vec<FixtureSpec>,
	#[serde(default)]
	pub cases: Vec<CaseSpec>,
}

/// SurrealQL run against a suite's database: a fixture, or a hook.
///
/// Exactly one of `sql` and `file` is set. `file` is relative to `tests/` in
/// `tests/config.toml`, and to the suite file's directory in a suite. `actor`
/// defaults to `root`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixtureSpec {
	pub name: Option<String>,
	pub actor: Option<String>,
	pub sql: Option<String>,
	pub file: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorSpec {
	pub kind: ActorKind,
	pub username: Option<String>,
	pub username_env: Option<String>,
	pub password: Option<String>,
	pub password_env: Option<String>,
	pub namespace: Option<String>,
	pub namespace_env: Option<String>,
	pub database: Option<String>,
	pub database_env: Option<String>,
	pub access: Option<String>,
	pub access_env: Option<String>,
	pub signup_params: Option<toml::Value>,
	pub signin_params: Option<toml::Value>,
	pub params: Option<toml::Value>,
	pub token: Option<String>,
	pub token_env: Option<String>,
	/// For `kind = "token"`: claims to mint a token with, in place of `token`.
	///
	/// The token is signed with a key generated for the suite, and `access` names
	/// the access method it is for, which the suite redefines to verify with that
	/// key. See [`super::jwt`].
	pub claims: Option<toml::Value>,
	#[serde(default)]
	pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActorKind {
	Root,
	Namespace,
	Database,
	Record,
	Token,
	Headers,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CaseSpec {
	pub name: String,
	#[serde(default)]
	pub tags: Vec<String>,
	#[serde(flatten)]
	pub kind: CaseKind,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CaseKind {
	SqlExpect(SqlExpectCase),
	PermissionsMatrix(PermissionsMatrixCase),
	SchemaMetadata(SchemaMetadataCase),
	SchemaBehavior(SchemaBehaviorCase),
	ApiRequest(ApiRequestCase),
}

impl CaseKind {
	pub fn label(&self) -> &'static str {
		match self {
			Self::SqlExpect(_) => "sql_expect",
			Self::PermissionsMatrix(_) => "permissions_matrix",
			Self::SchemaMetadata(_) => "schema_metadata",
			Self::SchemaBehavior(_) => "schema_behavior",
			Self::ApiRequest(_) => "api_request",
		}
	}
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlExpectCase {
	pub actor: Option<String>,
	pub sql: String,
	#[serde(default = "default_true")]
	pub allow: bool,
	pub error_contains: Option<String>,
	pub error_code: Option<String>,
	#[serde(default)]
	pub assertions: Vec<JsonAssertionSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionsMatrixCase {
	pub actor: Option<String>,
	pub table: String,
	/// The record the rules act on, by key. `"$auth"` means the record the actor
	/// is signed in as.
	pub record_id: Option<String>,
	#[serde(default)]
	pub rules: Vec<PermissionRuleSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionRuleSpec {
	/// Shown in the report instead of `action:<action> (#n)`.
	pub name: Option<String>,
	pub action: PermissionAction,
	#[serde(default = "default_true")]
	pub allow: bool,
	pub sql: Option<String>,
	pub error_contains: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionAction {
	Create,
	Select,
	Update,
	Delete,
	Query,
}

impl PermissionAction {
	pub fn label(&self) -> &'static str {
		match self {
			Self::Create => "create",
			Self::Select => "select",
			Self::Update => "update",
			Self::Delete => "delete",
			Self::Query => "query",
		}
	}
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaMetadataCase {
	pub actor: Option<String>,
	pub table: Option<String>,
	pub sql: Option<String>,
	#[serde(default)]
	pub contains: Vec<String>,
	#[serde(default)]
	pub assertions: Vec<JsonAssertionSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaBehaviorCase {
	pub actor: Option<String>,
	#[serde(default)]
	pub setup_sql: Vec<String>,
	pub action_sql: String,
	#[serde(default = "default_true")]
	pub expect_success: bool,
	pub expect_error_contains: Option<String>,
	pub verify_sql: Option<String>,
	#[serde(default)]
	pub assertions: Vec<JsonAssertionSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiRequestCase {
	pub actor: Option<String>,
	#[serde(default = "default_get")]
	pub method: String,
	pub path: String,
	pub expected_status: u16,
	#[serde(default)]
	pub headers: BTreeMap<String, String>,
	pub body: Option<serde_json::Value>,
	pub timeout_ms: Option<u64>,
	#[serde(default)]
	pub body_assertions: Vec<JsonAssertionSpec>,
	#[serde(default)]
	pub header_assertions: Vec<HeaderAssertionSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonAssertionSpec {
	pub path: String,
	pub exists: Option<bool>,
	pub equals: Option<serde_json::Value>,
	pub equals_auth: Option<String>,
	pub contains: Option<String>,
	pub regex: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeaderAssertionSpec {
	pub name: String,
	pub exists: Option<bool>,
	pub equals: Option<String>,
	pub contains: Option<String>,
	pub regex: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LoadedSpecs {
	pub global: GlobalTestConfig,
	pub suites: Vec<LoadedSuite>,
}

#[derive(Debug, Clone)]
pub struct LoadedSuite {
	pub path: PathBuf,
	pub spec: SuiteSpec,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunReport {
	pub started_at: String,
	pub finished_at: String,
	pub duration_ms: u128,
	pub suites_total: usize,
	pub suites_failed: usize,
	pub cases_total: usize,
	pub cases_passed: usize,
	pub cases_failed: usize,
	pub suites: Vec<SuiteReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SuiteReport {
	pub suite_file: String,
	pub suite_name: String,
	pub namespace: String,
	pub database: String,
	pub duration_ms: u128,
	pub cases_total: usize,
	pub cases_passed: usize,
	pub cases_failed: usize,
	pub cases: Vec<CaseReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CaseReport {
	pub name: String,
	pub kind: String,
	pub duration_ms: u128,
	pub passed: bool,
	pub message: Option<String>,
	pub assertions: Vec<AssertionReport>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AssertionReport {
	pub name: String,
	pub passed: bool,
	pub message: String,
}

#[derive(Debug, Clone)]
pub struct FilterInput {
	pub suite_pattern: Option<String>,
	pub case_pattern: Option<String>,
	pub tags: Vec<String>,
	/// An --exec command runs: a suite without cases of its own is still a suite to run it
	/// in.
	pub exec: bool,
}

impl FilterInput {
	/// Build the suite/case/tag filter set from the CLI options.
	pub fn from_opts(opts: &TestOpts) -> Self {
		Self {
			suite_pattern: opts.suite.clone(),
			case_pattern: opts.case.clone(),
			tags: opts.tags.clone(),
			exec: !opts.exec.is_empty(),
		}
	}
}

pub fn default_true() -> bool {
	true
}

fn default_get() -> String {
	"GET".to_string()
}

#[cfg(test)]
mod tests {
	use super::{CaseKind, GlobalTestConfig, SchemaSource, SuiteSpec, effective_schema_source};

	#[test]
	fn signup_params_toml_native_datetime_preserved() {
		// Regression test for https://github.com/surrealdb/surrealkit/issues/35:
		// TOML native datetimes in signup_params must survive deserialization as
		// toml::Value::Datetime so they can later be converted to a proper SurrealDB
		// datetime (not a plain string).
		let raw = r#"
[actors.member]
kind = "record"
access = "test_access"

[actors.member.signup_params]
birth_date = 1968-10-18T00:00:00Z
email = "user@example.com"
"#;
		let config: GlobalTestConfig = toml::from_str(raw).expect("config should parse");
		let actor = config.actors.get("member").expect("actor must exist");
		let params = actor.signup_params.as_ref().expect("signup_params must be present");
		let table = params.as_table().expect("signup_params must be a table");
		assert!(
			table["birth_date"].is_datetime(),
			"native TOML datetime must parse as toml::Value::Datetime, not a string"
		);
		assert!(table["email"].is_str());
	}

	#[test]
	fn parses_case_kind_inside_cases_array() {
		let raw = r#"
name = "calendar"
tags = ["security"]

[[cases]]
name = "guest_cannot_create_file"
kind = "sql_expect"
actor = "guest"
sql = "CREATE calendar CONTENT { name: 'x' };"
allow = false
error_contains = "permission"
"#;

		let suite: SuiteSpec = toml::from_str(raw).expect("suite should parse");
		assert_eq!(suite.cases.len(), 1);
		assert!(matches!(suite.cases[0].kind, CaseKind::SqlExpect(_)));
	}

	#[test]
	fn the_issue_example_suite_parses_with_named_rules() {
		let raw = r#"
name = "user"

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
action = "select"
"#;
		let suite: SuiteSpec = toml::from_str(raw).expect("suite should parse");
		let CaseKind::PermissionsMatrix(matrix) = &suite.cases[0].kind else {
			panic!("expected a permissions_matrix case");
		};
		assert_eq!(matrix.record_id.as_deref(), Some("$auth"));
		assert_eq!(matrix.rules[0].name.as_deref(), Some("reads its own record"));
		assert_eq!(matrix.rules[1].name, None);
		assert!(matrix.rules[1].allow, "allow defaults to true");
	}

	#[test]
	fn the_command_line_schema_source_wins_over_the_suite_and_the_defaults() {
		use SchemaSource::{Both, Rollouts, Sync};
		assert_eq!(effective_schema_source(Some(Sync), Some(Rollouts), Some(Both)), Sync);
		assert_eq!(effective_schema_source(Some(Both), Some(Sync), None), Both);
		assert_eq!(effective_schema_source(None, Some(Rollouts), Some(Both)), Rollouts);
		assert_eq!(effective_schema_source(None, None, Some(Both)), Both);
		assert_eq!(effective_schema_source(None, None, None), Sync);
	}

	#[test]
	fn schema_from_parses_at_both_levels() {
		use super::SchemaSource;
		let global: GlobalTestConfig =
			toml::from_str("[defaults]\nschema_from = \"both\"\n\n[rollouts]\nparity = false\n")
				.unwrap();
		assert_eq!(global.defaults.schema_from, Some(SchemaSource::Both));
		assert_eq!(global.rollouts.parity, Some(false));
		let suite: SuiteSpec = toml::from_str("schema_from = \"rollouts\"\n").unwrap();
		assert_eq!(suite.schema_from, Some(SchemaSource::Rollouts));
		assert!(toml::from_str::<SuiteSpec>("schema_from = \"migrations\"\n").is_err());
		assert!(toml::from_str::<GlobalTestConfig>("[rollouts]\nparty = true\n").is_err());
		assert_eq!(SchemaSource::Both.sources(), &[SchemaSource::Sync, SchemaSource::Rollouts]);
	}
}

/// When a hook runs, for reports and error messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookPoint {
	/// Once per suite, after the fixtures and once every actor is signed in,
	/// before the first case.
	BeforeAll,
	/// Before every case. A failure fails that case, which then does not run.
	BeforeEach,
	/// After every case, whether it passed or not. A failure fails that case.
	AfterEach,
	/// Once per suite, after the last case and the `--exec` command, whenever
	/// `before_all` succeeded. A failure is reported as one more failed case.
	AfterAll,
}

impl HookPoint {
	pub fn label(self) -> &'static str {
		match self {
			Self::BeforeAll => "before_all",
			Self::BeforeEach => "before_each",
			Self::AfterEach => "after_each",
			Self::AfterAll => "after_all",
		}
	}
}
