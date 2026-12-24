use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb_types::SurrealValue;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

use crate::constants::{catalog_snapshot_path, rollouts_dir};
use crate::core::{exec_surql, sha256_hex};
use crate::module::{Module, Partition};
use crate::schema_state::{
	CatalogChange, CatalogDiff, CatalogEntity, CatalogSnapshot, EntityKey, EntityKind, FileDiff,
	SchemaFile, build_catalog_snapshot, canonicalise_recorded_path, collect_schema_files,
	diff_catalog, diff_schema, ensure_local_state_dirs, hash_schema_snapshot,
	load_catalog_snapshot, load_schema_snapshot, overwrite_sequences, prepare_schema_sql,
	render_remove_sql, save_catalog_snapshot, save_schema_snapshot, snapshot_from_files,
	strip_folder_prefix, verify_schema_hash,
};
use crate::setup::run_setup;
use crate::variables::TemplateVars;

mod chain;
mod discard;
mod freeze;
mod frozen;
pub(crate) mod migrations;
mod renames;
mod up;

#[doc(hidden)]
pub use discard::run_discard;
#[doc(hidden)]
pub use freeze::run_freeze;
use frozen::{TargetCatalog, preflight_frozen};
pub use up::UpReport;
#[doc(hidden)]
pub use up::{RolloutUpOpts, run_up};

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct RolloutPlanOpts {
	pub name: Option<String>,
	pub dry_run: bool,
	/// Plan changes to entities that already exist, not just additions and
	/// removals. Off by default: rollback restores the previous *definition*, so
	/// the operator has to decide whether that is a real undo for this change.
	pub allow_modified: bool,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct RolloutExecutionOpts {
	pub selector: Option<String>,
	/// Deadline for a single step's SQL. `None` waits indefinitely, which stays
	/// the default because a legitimate index build can take hours.
	pub query_timeout: Option<Duration>,
}

impl RolloutExecutionOpts {
	/// Select a rollout by id, with no step deadline.
	pub fn new(selector: Option<String>) -> Self {
		Self {
			selector,
			query_timeout: None,
		}
	}
}

/// Everything step execution needs beyond the database handle.
///
/// Bundled rather than passed as three more parameters because `folder` and
/// `query_timeout` have to reach `execute_step` through the same three
/// `start`/`complete`/`rollback` call chains that already thread `vars`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StepContext<'a> {
	pub(crate) vars: &'a TemplateVars,
	/// Project folder, for resolving an `apply_files` step's recorded paths.
	/// `None` for the embedded/library path, which reads no files.
	pub(crate) folder: Option<&'a str>,
	pub(crate) query_timeout: Option<Duration>,
	/// Report each step at debug level rather than info, for callers that
	/// replay rollouts as setup (the tester), where one line per rollout is
	/// enough.
	pub(crate) quiet: bool,
}

impl<'a> StepContext<'a> {
	pub(crate) fn new(
		vars: &'a TemplateVars,
		folder: Option<&'a str>,
		query_timeout: Option<Duration>,
	) -> Self {
		Self {
			vars,
			folder,
			query_timeout,
			quiet: false,
		}
	}

	pub(crate) fn quiet(mut self, quiet: bool) -> Self {
		self.quiet = quiet;
		self
	}

	/// The level for routine progress lines.
	fn progress(&self) -> log::Level {
		if self.quiet {
			log::Level::Debug
		} else {
			log::Level::Info
		}
	}
}

/// Which phase of a rollout a step belongs to.
///
/// A rollout runs in two forward phases plus an undo phase:
/// - `Start` — the non-destructive expand phase (add/modify schema).
/// - `Complete` — the destructive contract phase (remove what's no longer needed).
/// - `Rollback` — undo the `Start` phase.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RolloutPhase {
	Start,
	Complete,
	Rollback,
}

impl RolloutPhase {
	/// The persisted spelling of this phase (e.g. `"start"`).
	pub fn as_str(&self) -> &'static str {
		match self {
			Self::Start => "start",
			Self::Complete => "complete",
			Self::Rollback => "rollback",
		}
	}
}

/// The migration strategy for a rollout — how its `start` and `complete` phases
/// relate.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum RolloutCompatibility {
	/// Expand/contract. The `start` phase is non-destructive (it adds or updates
	/// schema); the `complete` phase performs the destructive changes (it removes
	/// entities that are no longer needed). `rollback` undoes the `start` phase.
	/// This lets old and new application code run side-by-side between `start` and
	/// `complete`. Serializes as `"phased"`.
	#[default]
	Phased,
}

/// What a rollout step does. Each variant carries exactly the data it needs, so
/// invalid combinations (e.g. an assertion with no expected value, or schema SQL
/// mixed with a file list) cannot be represented. Construct steps with the
/// [`RolloutStep`] constructors rather than building this directly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RolloutAction {
	/// Apply inline SurrealQL DDL. `DEFINE` statements are made idempotent
	/// (`OVERWRITE` is injected) so the step is always safe to retry.
	ApplySchema {
		sql: String,
	},
	/// Apply `.surql` files. `rollout plan` freezes a copy of each one beside the
	/// manifest ([`FileRef::Frozen`]), so the step applies exactly what was
	/// planned however the schema has moved on since. Manifests planned before
	/// 1.0.0-beta.6 name paths into the schema folder ([`FileRef::Path`]) and read
	/// whatever is there when the step runs. In code prefer
	/// [`RolloutAction::ApplySchema`] with inline SQL.
	ApplyFiles {
		files: Vec<FileRef>,
	},
	/// Execute SurrealQL that mutates data (e.g. a backfill). The SQL must be safe
	/// to re-run: on retry the step executes again from scratch.
	RunSql {
		sql: String,
	},
	/// Run a query and assert its stringified output equals `expect`; fails the
	/// rollout otherwise.
	AssertSql {
		sql: String,
		expect: String,
	},
	/// Issue `REMOVE … IF EXISTS` for named database objects (tables, fields,
	/// indexes, …).
	RemoveEntities {
		entities: Vec<EntityKey>,
	},
	/// Re-apply the definitions these entities had before the rollout's expand
	/// phase, undoing a modification.
	///
	/// The statement text is not in the manifest: a catalog snapshot records only
	/// a `statement_hash`, never the SQL. `start` reads the live definitions with
	/// `INFO FOR DB` / `INFO FOR TABLE` and stores them on the `__rollout` record,
	/// so the text always describes the database this rollout actually ran
	/// against.
	///
	/// This restores *definitions*, not data. Tightening an `ASSERT` and rolling
	/// back leaves the loosened constraint, which is correct; narrowing a `TYPE`
	/// and rolling back restores the wider type but not any value coerced on the
	/// way in.
	RestoreDefinitions {
		entities: Vec<EntityKey>,
	},
	/// Turn the values a start-phase `MIGRATE EXISTING ROWS` rewrote back into
	/// what the field held before, for the rollback phase.
	///
	/// `start` captures the field's live definition before it runs anything.
	/// The step re-applies that definition with a second migration, `name`, whose
	/// `using` says what a migrated value becomes again. A table runs a name
	/// once, so `name` differs from the migration it reverts. `rollout plan`
	/// writes this step with an empty `using`; `rollout lint` and `rollout start`
	/// refuse it until it is filled in or deleted.
	RevertMigration {
		table: String,
		field: String,
		name: String,
		using: String,
		/// The value stored when `using` fails. Empty or absent means none.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		fallback: Option<String>,
	},
	/// Wait until SurrealDB has finished rewriting and checking the records of
	/// `tables` after a migration, and fail if any record does not fit its
	/// definition. Correct reads never depend on it: a record is migrated when
	/// it is read. It is for what should come after the rewrite, such as
	/// removing the fields a contract phase drops.
	AwaitMigrations {
		tables: Vec<String>,
		/// How long to wait, in seconds. One hour when absent.
		#[serde(default, skip_serializing_if = "Option::is_none")]
		timeout_secs: Option<u64>,
	},
}

/// A file an [`RolloutAction::ApplyFiles`] step applies.
///
/// In a manifest it is either a bare string (a path) or a table (a frozen file):
///
/// ```toml
/// files = ["schema/user.surql"]                                  # Path
/// files = [{ path = "schema/user.surql", hash = "9f2c..." }]      # Frozen
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum FileRef {
	/// A path into the project folder, read when the step runs. This is what
	/// manifests planned before 1.0.0-beta.6 contain, and it can only run against
	/// the schema it was planned from.
	Path(String),
	/// A copy frozen beside the manifest when it was planned, at
	/// `rollouts/<id>/<path>`, and checked against `hash` before it is applied.
	Frozen(FrozenFile),
}

/// One file `rollout plan` froze, and the sha256 of its contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenFile {
	/// The file's key in the project, e.g. `schema/user.surql`. The frozen copy
	/// lives at the same path under `rollouts/<id>/`.
	pub path: String,
	/// The sha256 of the frozen copy, as lowercase hex.
	pub hash: String,
}

impl FileRef {
	/// The project key this entry names.
	pub fn path(&self) -> &str {
		match self {
			Self::Path(path) => path,
			Self::Frozen(frozen) => &frozen.path,
		}
	}
}

impl From<String> for FileRef {
	fn from(path: String) -> Self {
		Self::Path(path)
	}
}

impl From<&str> for FileRef {
	fn from(path: &str) -> Self {
		Self::Path(path.to_string())
	}
}

impl From<FrozenFile> for FileRef {
	fn from(frozen: FrozenFile) -> Self {
		Self::Frozen(frozen)
	}
}

// Written by hand so a malformed entry says what it should look like, rather
// than serde's "data did not match any variant of untagged enum FileRef".
impl<'de> Deserialize<'de> for FileRef {
	fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		struct Visitor;
		impl<'de> serde::de::Visitor<'de> for Visitor {
			type Value = FileRef;

			fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
				f.write_str(
					"a file path, or a frozen file entry `{ path = \"...\", hash = \"...\" }`",
				)
			}

			fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<FileRef, E> {
				Ok(FileRef::Path(v.to_string()))
			}

			fn visit_string<E: serde::de::Error>(self, v: String) -> Result<FileRef, E> {
				Ok(FileRef::Path(v))
			}

			fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<FileRef, A::Error> {
				FrozenFile::deserialize(serde::de::value::MapAccessDeserializer::new(map))
					.map(FileRef::Frozen)
					.map_err(|err| {
						serde::de::Error::custom(format!(
							"frozen file entry needs exactly `path` and `hash`: {err}"
						))
					})
			}
		}
		deserializer.deserialize_any(Visitor)
	}
}

impl RolloutAction {
	/// The persisted discriminator string for this action (e.g. `"apply_schema"`).
	fn kind_str(&self) -> &'static str {
		match self {
			Self::ApplySchema {
				..
			} => "apply_schema",
			Self::ApplyFiles {
				..
			} => "apply_files",
			Self::RunSql {
				..
			} => "run_sql",
			Self::AssertSql {
				..
			} => "assert_sql",
			Self::RemoveEntities {
				..
			} => "remove_entities",
			Self::RestoreDefinitions {
				..
			} => "restore_definitions",
			Self::RevertMigration {
				..
			} => "revert_migration",
			Self::AwaitMigrations {
				..
			} => "await_migrations",
		}
	}
}

/// The lifecycle state of a rollout.
///
/// Happy path:
/// `Planned → RunningStart → ReadyToComplete → RunningComplete → Completed`.
///
/// Rollback path: from `ReadyToComplete` (or a recovered state)
/// `→ RunningRollback → RolledBack`.
///
/// `Completed` and `RolledBack` are terminal (see [`RolloutStatus::is_terminal`]).
/// `Failed` and the three `Running*` states are intermediate/stuck states left by
/// an interrupted run; recover them with the CLI `repair` command or
/// [`Rollout::abandon`]. Only one rollout may be in a non-terminal state at a time.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RolloutStatus {
	Planned,
	RunningStart,
	ReadyToComplete,
	RunningComplete,
	Completed,
	RunningRollback,
	RolledBack,
	Failed,
}

impl RolloutStatus {
	/// The persisted lowercase string for this status (e.g. `"running_start"`).
	pub fn as_str(&self) -> &'static str {
		match self {
			Self::Planned => "planned",
			Self::RunningStart => "running_start",
			Self::ReadyToComplete => "ready_to_complete",
			Self::RunningComplete => "running_complete",
			Self::Completed => "completed",
			Self::RunningRollback => "running_rollback",
			Self::RolledBack => "rolled_back",
			Self::Failed => "failed",
		}
	}

	/// Parse a persisted status string, or `None` if unrecognized.
	pub fn from_storage(s: &str) -> Option<Self> {
		Some(match s {
			"planned" => Self::Planned,
			"running_start" => Self::RunningStart,
			"ready_to_complete" => Self::ReadyToComplete,
			"running_complete" => Self::RunningComplete,
			"completed" => Self::Completed,
			"running_rollback" => Self::RunningRollback,
			"rolled_back" => Self::RolledBack,
			"failed" => Self::Failed,
			_ => return None,
		})
	}

	/// Whether this is a terminal state (`completed` or `rolled_back`).
	pub fn is_terminal(&self) -> bool {
		matches!(self, Self::Completed | Self::RolledBack)
	}
}

/// A complete rollout definition: an identity, a migration strategy, and the
/// ordered steps to run across its `start`, `complete`, and `rollback` phases.
///
/// Prefer [`RolloutSpec::builder`] over constructing this directly — it defaults
/// the bookkeeping fields (`source_schema_hash`, `target_schema_hash`, `renames`)
/// that only the CLI's filesystem drift-detection uses.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RolloutSpec {
	/// Stable, unique identifier stored in the database. Must be identical across
	/// the `start`, `complete`, and `rollback` calls for one rollout (e.g. a
	/// timestamp-prefixed migration name).
	pub id: String,
	/// Human-readable name shown in status output.
	pub name: String,
	/// Schema hash before this rollout. Set by the CLI filesystem workflow; left
	/// empty for code-driven rollouts.
	#[serde(default)]
	pub source_schema_hash: String,
	/// Desired schema hash after this rollout. When non-empty it is verified
	/// against the supplied target files before `start`. Left empty for code-driven
	/// rollouts.
	#[serde(default)]
	pub target_schema_hash: String,
	/// The schema module this rollout belongs to. Defaults to the unnamed default
	/// module, so manifests written before v1 load unchanged.
	///
	/// `skip_serializing_if` is not cosmetic: `manifest_checksum` is computed from
	/// the serialized spec, so emitting this field for a default-module rollout
	/// would change the checksum of every existing in-flight rollout.
	#[serde(default = "default_module_name", skip_serializing_if = "is_default_module")]
	pub module: String,
	/// The migration strategy. See [`RolloutCompatibility`].
	#[serde(default)]
	pub compatibility: RolloutCompatibility,
	/// The renames `rollout plan` inferred. Each names the `run_sql` step that
	/// copies its values, and holds whether the author has confirmed it: `lint`,
	/// `start` and `up` refuse a rollout with an unconfirmed entry, or with one
	/// whose copy step is gone. An entry with no `step` that is not confirmed
	/// is a legacy hint, which they ignore with a warning, as execution always
	/// ignored this field before rename proposals.
	///
	/// Deliberately serialized even when empty, as `renames = []`: every manifest
	/// and code-defined rollout written so far carries it, and their checksums
	/// are hashes of that text.
	#[serde(default)]
	pub renames: Vec<RolloutRename>,
	/// The steps to execute, grouped by [`RolloutPhase`].
	#[serde(default)]
	pub steps: Vec<RolloutStep>,
}

fn default_module_name() -> String {
	Module::DEFAULT_NAME.to_string()
}

fn is_default_module(name: &String) -> bool {
	name == Module::DEFAULT_NAME
}

impl RolloutSpec {
	/// The validated schema module this rollout targets.
	pub fn module(&self) -> Result<Module> {
		Module::new(self.module.clone())
	}

	/// Every file entry in this rollout's `apply_files` steps.
	pub(crate) fn file_refs(&self) -> impl Iterator<Item = &FileRef> {
		self.steps.iter().flat_map(|step| match &step.action {
			RolloutAction::ApplyFiles {
				files,
			} => files.as_slice(),
			_ => &[],
		})
	}

	/// Whether this rollout carries everything it applies: no `apply_files` entry
	/// reads the schema folder. Such a rollout can run whatever the schema folder
	/// holds now, which is what lets an older one run after newer ones were
	/// planned.
	pub fn is_frozen(&self) -> bool {
		self.file_refs().all(|file| matches!(file, FileRef::Frozen(_)))
	}

	/// Whether any `apply_files` entry is frozen.
	pub(crate) fn has_frozen_files(&self) -> bool {
		self.file_refs().any(|file| matches!(file, FileRef::Frozen(_)))
	}

	/// Whether an `apply_files` path predates folder-relative keys
	/// (1.0.0-beta.2): anything not under `schema/` or `modules/`.
	pub(crate) fn has_legacy_paths(&self) -> bool {
		self.file_refs().any(|file| match file {
			FileRef::Path(path) => !(path.starts_with("schema/") || path.starts_with("modules/")),
			FileRef::Frozen(_) => false,
		})
	}
}

/// A rename `rollout plan` inferred: a field removed and another added on the
/// same table that are defined the same apart from the name, as
/// `kind = "field"` with the table as `scope`.
///
/// The pairing is inferred, so the rollout does not start until the author has
/// checked the copy and set `confirmed = true`. The entry and its step stand
/// together: a rollout whose entry names no start-phase `run_sql` step is
/// refused, so deleting the step does not turn the rename into a removal of the
/// old field and its values.
///
/// An entry with neither `step` nor `confirmed = true` is a rename hint as
/// releases before rename proposals carried it, when this type was reserved and
/// execution ignored it. It is still ignored, with a warning, and serializes
/// without `confirmed`, so a rollout that carries one keeps its checksum.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
pub struct RolloutRename {
	/// The entity kind, as [`EntityKind`] spells it.
	pub kind: String,
	/// The table, for a field.
	pub scope: Option<String>,
	/// The name the schema had before, as written there.
	pub from: String,
	/// The name it has now, as written there.
	pub to: String,
	/// The id of the start-phase `run_sql` step that copies the values.
	/// `None` on a legacy hint.
	#[serde(default)]
	pub step: Option<String>,
	/// Whether the author has checked the copy step. `rollout plan` writes
	/// `false`. Serialized only with a `step`, or when `true`.
	#[serde(default)]
	pub confirmed: bool,
}

impl RolloutRename {
	/// The rename of field `from` to `to` on `table`, with no copy step and
	/// unconfirmed. Name the copy with [`RolloutRename::copied_by`].
	pub fn field(table: impl Into<String>, from: impl Into<String>, to: impl Into<String>) -> Self {
		Self {
			kind: renames::FIELD.to_string(),
			scope: Some(table.into()),
			from: from.into(),
			to: to.into(),
			step: None,
			confirmed: false,
		}
	}

	/// This rename, copied by the start-phase `run_sql` step `step`.
	pub fn copied_by(mut self, step: impl Into<String>) -> Self {
		self.step = Some(step.into());
		self
	}

	/// Whether this is a hint as releases before rename proposals carried it:
	/// no copy step and not confirmed. Execution ignores it.
	pub fn is_legacy_hint(&self) -> bool {
		self.step.is_none() && !self.confirmed
	}
}

/// By hand rather than derived, so that a legacy hint serializes exactly as it
/// did when the type had only its first four fields: `confirmed` is written
/// only on an entry that is not one. A code-defined rollout's checksum is a
/// hash of this serialization.
impl Serialize for RolloutRename {
	fn serialize<S: serde::Serializer>(
		&self,
		serializer: S,
	) -> std::result::Result<S::Ok, S::Error> {
		use serde::ser::SerializeStruct;
		let legacy = self.is_legacy_hint();
		let len = 4 + usize::from(self.step.is_some()) + usize::from(!legacy);
		let mut state = serializer.serialize_struct("RolloutRename", len)?;
		state.serialize_field("kind", &self.kind)?;
		state.serialize_field("scope", &self.scope)?;
		state.serialize_field("from", &self.from)?;
		state.serialize_field("to", &self.to)?;
		match &self.step {
			Some(step) => state.serialize_field("step", step)?,
			None => state.skip_field("step")?,
		}
		if legacy {
			state.skip_field("confirmed")?;
		} else {
			state.serialize_field("confirmed", &self.confirmed)?;
		}
		state.end()
	}
}

/// What `rollout plan` planned, for a caller that reports it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct RolloutPlanned {
	/// The renames it proposed, unconfirmed, each with its copy step in the
	/// manifest.
	pub renames: Vec<RolloutRename>,
}

/// One step in a rollout. Build steps with the constructors
/// ([`RolloutStep::apply_schema`], [`RolloutStep::run_sql`],
/// [`RolloutStep::assert_sql`], [`RolloutStep::remove_entities`]) so the action
/// and its data always match.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RolloutStep {
	/// Stable identifier, unique within the rollout. Used to track per-step
	/// execution state so a re-run skips already-completed steps.
	pub id: String,
	/// Which phase runs this step: `Start`, `Complete`, or `Rollback`.
	pub phase: RolloutPhase,
	/// What the step does and the data it needs.
	#[serde(flatten)]
	pub action: RolloutAction,
}

impl RolloutStep {
	/// Apply inline SurrealQL DDL during `phase`.
	pub fn apply_schema(
		id: impl Into<String>,
		phase: RolloutPhase,
		sql: impl Into<String>,
	) -> Self {
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::ApplySchema {
				sql: sql.into(),
			},
		}
	}

	/// Apply `.surql` files during `phase`: paths into the project folder, or
	/// [`FrozenFile`]s. Used by the CLI; in code prefer
	/// [`RolloutStep::apply_schema`].
	pub fn apply_files<I, F>(id: impl Into<String>, phase: RolloutPhase, files: I) -> Self
	where
		I: IntoIterator<Item = F>,
		F: Into<FileRef>,
	{
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::ApplyFiles {
				files: files.into_iter().map(Into::into).collect(),
			},
		}
	}

	/// Execute data-mutation SQL during `phase`. The SQL must be safe to re-run.
	pub fn run_sql(id: impl Into<String>, phase: RolloutPhase, sql: impl Into<String>) -> Self {
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::RunSql {
				sql: sql.into(),
			},
		}
	}

	/// Assert a query's stringified output equals `expect` during `phase`.
	pub fn assert_sql(
		id: impl Into<String>,
		phase: RolloutPhase,
		sql: impl Into<String>,
		expect: impl Into<String>,
	) -> Self {
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::AssertSql {
				sql: sql.into(),
				expect: expect.into(),
			},
		}
	}

	/// Remove named database objects during `phase`.
	pub fn remove_entities(
		id: impl Into<String>,
		phase: RolloutPhase,
		entities: Vec<EntityKey>,
	) -> Self {
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::RemoveEntities {
				entities,
			},
		}
	}

	/// Restore the definitions these entities had before the expand phase.
	pub fn restore_definitions(
		id: impl Into<String>,
		phase: RolloutPhase,
		entities: Vec<EntityKey>,
	) -> Self {
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::RestoreDefinitions {
				entities,
			},
		}
	}

	/// Revert the migration of `table.field` during rollback: re-apply the
	/// definition `start` captured, migrating each value with `using`.
	pub fn revert_migration(
		id: impl Into<String>,
		table: impl Into<String>,
		field: impl Into<String>,
		name: impl Into<String>,
		using: impl Into<String>,
	) -> Self {
		Self {
			id: id.into(),
			phase: RolloutPhase::Rollback,
			action: RolloutAction::RevertMigration {
				table: table.into(),
				field: field.into(),
				name: name.into(),
				using: using.into(),
				fallback: None,
			},
		}
	}

	/// Wait during `phase` until SurrealDB has finished rewriting `tables`.
	pub fn await_migrations<I, T>(id: impl Into<String>, phase: RolloutPhase, tables: I) -> Self
	where
		I: IntoIterator<Item = T>,
		T: Into<String>,
	{
		Self {
			id: id.into(),
			phase,
			action: RolloutAction::AwaitMigrations {
				tables: tables.into_iter().map(Into::into).collect(),
				timeout_secs: None,
			},
		}
	}
}

impl RolloutSpec {
	/// Start building a code-driven rollout with the given stable `id`.
	///
	/// Defaults `name` to `id` and `compatibility` to [`RolloutCompatibility::Phased`].
	/// The CLI-only bookkeeping fields (`source_schema_hash`, `target_schema_hash`,
	/// `renames`) are left empty — they are not needed for code-driven rollouts.
	pub fn builder(id: impl Into<String>) -> RolloutSpecBuilder {
		RolloutSpecBuilder {
			id: id.into(),
			name: None,
			compatibility: RolloutCompatibility::default(),
			steps: Vec::new(),
		}
	}
}

/// Builder for [`RolloutSpec`]. Create one with [`RolloutSpec::builder`].
#[derive(Debug, Clone)]
pub struct RolloutSpecBuilder {
	id: String,
	name: Option<String>,
	compatibility: RolloutCompatibility,
	steps: Vec<RolloutStep>,
}

impl RolloutSpecBuilder {
	/// Set the human-readable name (defaults to the id).
	pub fn name(mut self, name: impl Into<String>) -> Self {
		self.name = Some(name.into());
		self
	}

	/// Set the migration strategy (defaults to [`RolloutCompatibility::Phased`]).
	pub fn compatibility(mut self, compatibility: RolloutCompatibility) -> Self {
		self.compatibility = compatibility;
		self
	}

	/// Append a step. Build steps with the [`RolloutStep`] constructors.
	pub fn step(mut self, step: RolloutStep) -> Self {
		self.steps.push(step);
		self
	}

	/// Append several steps.
	pub fn steps(mut self, steps: impl IntoIterator<Item = RolloutStep>) -> Self {
		self.steps.extend(steps);
		self
	}

	/// Finish building the [`RolloutSpec`].
	pub fn build(self) -> RolloutSpec {
		let name = self.name.unwrap_or_else(|| self.id.clone());
		RolloutSpec {
			id: self.id,
			module: default_module_name(),
			name,
			source_schema_hash: String::new(),
			target_schema_hash: String::new(),
			compatibility: self.compatibility,
			renames: Vec::new(),
			steps: self.steps,
		}
	}
}

/// A code-driven rollout: a [`RolloutSpec`] plus the desired end-state schema, with
/// methods to drive its lifecycle.
///
/// This is the primary entry point for running rollouts from your own code (as
/// opposed to the CLI's filesystem workflow). Construct one with [`Rollout::new`]
/// and call [`Rollout::start`] / [`Rollout::complete`] / [`Rollout::rollback`].
///
/// Only one rollout may be active (in any non-terminal state) at a time. If a
/// rollout becomes wedged, recover it with [`Rollout::abandon`].
///
/// ```no_run
/// # use surrealkit::{Rollout, RolloutSpec, RolloutStep, RolloutPhase, EmbeddedSchemaFile, Surreal, engine::any::Any};
/// # async fn run(db: &Surreal<Any>) -> anyhow::Result<()> {
/// static TARGET: &[EmbeddedSchemaFile] = &[];
/// let spec = RolloutSpec::builder("20260604__add_account")
///     .step(RolloutStep::apply_schema("create", RolloutPhase::Start, "DEFINE TABLE account SCHEMAFULL;"))
///     .build();
/// let rollout = Rollout::new(spec, TARGET);
/// rollout.start(db).await?;
/// rollout.complete(db).await?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct Rollout<'a> {
	spec: RolloutSpec,
	target_files: &'a [crate::sync::EmbeddedSchemaFile],
	vars: TemplateVars,
	folder: Option<String>,
}

impl<'a> Rollout<'a> {
	/// Create a code-driven rollout.
	///
	/// `target_files` is the desired schema after the rollout completes; it is used
	/// to compute the managed-entity catalog recorded on complete/rollback. Pass
	/// `&[]` when the rollout's steps fully describe the entity changes.
	pub fn new(spec: RolloutSpec, target_files: &'a [crate::sync::EmbeddedSchemaFile]) -> Self {
		Self {
			spec,
			target_files,
			vars: TemplateVars::default(),
			folder: None,
		}
	}

	/// Opt into the filesystem-backed workflow, scaffolding `<folder>/setup.surql`
	/// when it is missing.
	///
	/// Without this a rollout is purely in-database and writes nothing to disk.
	/// Before v1 the folder defaulted to `./database` unconditionally, so running a
	/// code-driven rollout from a library created `./database/setup.surql` in the
	/// caller's working directory.
	pub fn folder(mut self, folder: impl Into<String>) -> Self {
		self.folder = Some(folder.into());
		self
	}

	/// Set template variables applied to step SQL before execution.
	pub fn vars(mut self, vars: TemplateVars) -> Self {
		self.vars = vars;
		self
	}

	/// The spec this rollout will run.
	pub fn spec(&self) -> &RolloutSpec {
		&self.spec
	}

	/// Run the `start` (expand) phase. Errors if another rollout is already active,
	/// if this rollout is already in a terminal state, or if a step fails (the
	/// rollout is left in the `failed` state).
	pub async fn start(&self, db: &Surreal<Any>) -> Result<()> {
		crate::core::ensure_supported_server(db).await?;
		run_start_with_spec(db, self.folder.as_deref(), &self.spec, self.target_files, &self.vars)
			.await
	}

	/// Run the `complete` (contract) phase, applying destructive changes and marking
	/// the rollout completed.
	pub async fn complete(&self, db: &Surreal<Any>) -> Result<()> {
		crate::core::ensure_supported_server(db).await?;
		run_complete_with_spec(db, self.folder.as_deref(), &self.spec, &self.vars).await
	}

	/// Run the `rollback` phase, undoing the `start` phase and marking the rollout
	/// rolled back.
	pub async fn rollback(&self, db: &Surreal<Any>) -> Result<()> {
		crate::core::ensure_supported_server(db).await?;
		run_rollback_with_spec(db, self.folder.as_deref(), &self.spec, &self.vars).await
	}

	/// Fetch this rollout's current status, or `None` if it has never been started.
	pub async fn status(&self, db: &Surreal<Any>) -> Result<Option<RolloutStatusReport>> {
		load_rollout_status_report(db, &self.spec.id).await
	}

	/// Force a stuck or failed rollout (by id) to the terminal `rolled_back` state
	/// without running rollback SQL. See [`run_abandon_rollout`] for the full
	/// semantics — this does not revert applied schema changes.
	pub async fn abandon(db: &Surreal<Any>, rollout_id: &str) -> Result<()> {
		run_abandon_rollout(db, &Module::default_module(), rollout_id).await
	}
}

/// Every rollout in a project's `rollouts/` directory, run in order: the library
/// counterpart of `surrealkit rollout up`.
///
/// Manifests chain by schema hash, and each one carries the SQL it applies, so a
/// database several releases behind runs each missing rollout as it was planned,
/// data steps included.
///
/// ```no_run
/// # use surrealkit::{Rollouts, Surreal, engine::any::Any};
/// # async fn run(db: &Surreal<Any>) -> anyhow::Result<()> {
/// let rollouts = Rollouts::load("./database")?;
/// let report = rollouts.up(db).await?;
/// if let Some(id) = report.waiting {
///     // Cut the application over, then:
///     rollouts.complete_newest(true).up(db).await?;
///     # let _ = id;
/// }
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
pub struct Rollouts {
	folder: String,
	vars: TemplateVars,
	query_timeout: Option<Duration>,
	complete_newest: bool,
}

/// Where a database is in the chain of rollouts, and what it has left.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RolloutChainReport {
	/// How the position was worked out, e.g. `after rollout '<id>'`.
	pub position: String,
	pub applied: Vec<String>,
	/// In order. A rollout already in progress, or rolled back here, comes first.
	pub pending: Vec<String>,
	/// The first pending rollout, if it has started here: `(id, status)`, where
	/// the status is an in-progress one or `rolled_back`.
	pub in_flight: Option<(String, String)>,
	/// Never run here, although the database moved past them.
	pub skipped: Vec<String>,
	/// From before the database's history began.
	pub untracked: Vec<String>,
}

impl Rollouts {
	/// Load and order the manifests in `<folder>/rollouts/`. Forks, gaps and
	/// unreadable manifests are reported here, before anything touches a database.
	pub fn load(folder: impl Into<String>) -> Result<Self> {
		let folder = folder.into();
		chain::RolloutChain::load(&rollouts_dir(&folder))?;
		Ok(Self {
			folder,
			vars: TemplateVars::default(),
			query_timeout: None,
			complete_newest: false,
		})
	}

	/// Set template variables applied to step SQL before execution.
	pub fn vars(mut self, vars: TemplateVars) -> Self {
		self.vars = vars;
		self
	}

	/// Bound each step's SQL. Unbounded by default, since an index build can take
	/// hours.
	pub fn query_timeout(mut self, timeout: Duration) -> Self {
		self.query_timeout = Some(timeout);
		self
	}

	/// Complete the newest pending rollout too. Off by default: it is started and
	/// left ready to complete, so the application can cut over first.
	pub fn complete_newest(mut self, complete: bool) -> Self {
		self.complete_newest = complete;
		self
	}

	/// What this database has run and what it has left, without running anything.
	pub async fn pending(&self, db: &Surreal<Any>) -> Result<RolloutChainReport> {
		crate::core::ensure_supported_server(db).await?;
		run_setup(db, &self.folder).await?;
		let chain = chain::RolloutChain::load(&rollouts_dir(&self.folder))?;
		let plan = chain::plan_for(db, &self.folder, &chain, None).await?;
		let ids = |list: &[&LoadedRolloutSpec]| list.iter().map(|m| m.spec.id.clone()).collect();
		Ok(RolloutChainReport {
			position: plan.position.describe(),
			applied: ids(&plan.applied),
			pending: ids(&plan.pending),
			in_flight: plan
				.pending
				.first()
				.zip(plan.head_status.as_ref())
				.map(|(m, status)| (m.spec.id.clone(), status.clone())),
			skipped: ids(&plan.skipped),
			untracked: ids(&plan.untracked),
		})
	}

	/// Run every pending rollout, in order.
	pub async fn up(&self, db: &Surreal<Any>) -> Result<UpReport> {
		crate::core::ensure_supported_server(db).await?;
		run_up(
			db,
			&self.folder,
			RolloutUpOpts {
				complete_newest: self.complete_newest,
				from: None,
				dry_run: false,
				query_timeout: self.query_timeout,
				quiet: false,
			},
			&self.vars,
		)
		.await
	}
}

/// The recorded state of one step within a rollout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutStepStatus {
	pub step_id: String,
	pub phase: String,
	pub kind: String,
	pub status: String,
	pub error: Option<String>,
}

/// A structured snapshot of a rollout's recorded execution state, returned by
/// [`Rollout::status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutStatusReport {
	pub id: String,
	pub name: String,
	/// The parsed status, or `None` if the stored value is unrecognized.
	pub status: Option<RolloutStatus>,
	pub started_at: Option<String>,
	pub completed_at: Option<String>,
	pub last_error: Option<String>,
	pub steps: Vec<RolloutStepStatus>,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct LoadedRolloutSpec {
	pub path: PathBuf,
	pub checksum: String,
	pub spec: RolloutSpec,
	/// Where this rollout's frozen files live, `rollouts/<id>/`, when known. A
	/// rollout defined in code with no project folder has none.
	pub frozen_root: Option<PathBuf>,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ManagedEntityRecord {
	pub entity: CatalogEntity,
	pub active_rollout_id: Option<String>,
	pub state: String,
}

#[doc(hidden)]
pub async fn run_baseline(db: &Surreal<Any>, folder: &str, module: &Module) -> Result<()> {
	if !module.is_default() {
		bail!(
			"rollouts operate on the default schema folder ({folder}/schema), not named \
			 schema module {:?}; use `surrealkit sync` for named modules",
			module.name()
		);
	}
	run_setup(db, folder).await?;
	ensure_local_state_dirs(folder)?;
	if rollout_rows_exist(db).await? {
		bail!("rollout state already exists; baseline can only be run once");
	}

	let files = collect_schema_files(folder)?;
	let schema_snapshot = snapshot_from_files(&files);
	let catalog_snapshot = build_catalog_snapshot(&files, false)?;

	replace_managed_entities(db, module, &catalog_snapshot.entities, None, "active").await?;
	replace_sync_hashes(db, module, &files).await?;
	save_schema_snapshot(folder, &schema_snapshot)?;
	save_catalog_snapshot(folder, &catalog_snapshot)?;

	log::info!(
		"Seeded managed entity baseline with {} schema file(s) and {} managed object(s).",
		files.len(),
		catalog_snapshot.entities.len()
	);
	Ok(())
}

#[doc(hidden)]
pub async fn run_plan(folder: &str, opts: RolloutPlanOpts) -> Result<RolloutPlanned> {
	ensure_local_state_dirs(folder)?;
	let files = collect_schema_files(folder)?;
	let old_schema = load_schema_snapshot(folder)?;
	let mut old_catalog = load_catalog_snapshot(folder)?;
	let new_schema = snapshot_from_files(&files);
	let new_catalog = build_catalog_snapshot(&files, false)?;
	// A snapshot from before 1.0.0-beta.6 can hold cut-short quoted names, which
	// would otherwise read as a removal plus an addition: a rename, refused.
	crate::schema_state::reconcile_garbled(
		&mut old_catalog.entities,
		&new_catalog.entities,
		crate::schema_state::Unmatched::Drop,
	);
	let file_diff = diff_schema(&old_schema, &new_schema);
	let catalog_diff = diff_catalog(&old_catalog, &new_catalog);

	let renames = renames::find(&catalog_diff, &files)?;
	validate_autoplan(
		&catalog_diff,
		opts.allow_modified,
		&overwrite_sequences(&files),
		&renames::paired_keys(&renames),
	)?;

	let name = opts.name.unwrap_or_else(|| "schema_rollout".to_string());
	let slug = slugify(&name);
	let ts = OffsetDateTime::now_utc()
		.format(&format_description!("[year][month][day][hour][minute][second]"))?;
	let rollout_id = format!("{ts}__{slug}");
	let rollouts = rollouts_dir(folder);
	let path = rollouts.join(format!("{rollout_id}.toml"));
	if path.exists() || rollouts.join(&rollout_id).exists() {
		bail!(
			"rollout '{rollout_id}' already exists in {}. Two plans with the same name in the same \
			 second collide; wait a second or pick another --name.",
			rollouts.display()
		);
	}

	let mut spec = build_rollout_spec(
		&rollout_id,
		&name,
		&files,
		&file_diff,
		&catalog_diff,
		&old_schema,
		&new_schema,
	)?;
	renames::apply(&mut spec, &renames);
	let planned = RolloutPlanned {
		renames: spec.renames.clone(),
	};
	check_plan_delta(&spec, &files, &old_catalog, &new_catalog)?;
	if let Ok(existing) = chain::RolloutChain::load(&rollouts)
		&& let Some(tail) = existing.order.last()
		&& tail.spec.target_schema_hash != spec.source_schema_hash
	{
		log::warn!(
			"the snapshots this plan starts from are not where the newest rollout, '{}', leaves \
			 the schema, so the new rollout will not follow it in the chain and `rollout lint` will \
			 report a gap. A rollout deleted by hand leaves its snapshots behind; `surrealkit \
			 rollout discard <id>` puts them back. Otherwise the snapshots were edited or merged \
			 by hand.",
			tail.spec.id
		);
	}

	let raw = toml::to_string_pretty(&spec).context("serializing rollout spec")?;

	if opts.dry_run {
		log::info!("Pending rollout plan:");
		log::info!(
			"  files: +{} ~{} -{}",
			file_diff.added.len(),
			file_diff.modified.len(),
			file_diff.removed.len()
		);
		log::info!(
			"  entities: +{} ~{} -{}",
			catalog_diff.added.len(),
			catalog_diff.modified.len(),
			catalog_diff.removed.len()
		);
		log::info!("  would create: {}", path.display());
		log::info!("  would freeze into: {}", rollouts.join(&rollout_id).display());
		return Ok(planned);
	}

	// Frozen files first, then the manifest: a manifest only ever exists with all
	// of its frozen files beside it.
	let frozen_paths: BTreeSet<&str> = spec.file_refs().map(FileRef::path).collect();
	let frozen_files: Vec<&SchemaFile> =
		files.iter().filter(|file| frozen_paths.contains(file.path.as_str())).collect();
	// The snapshots this plan starts from, kept so `rollout discard` can put them
	// back. They are exactly what the diff above was taken against.
	let base = [
		(frozen::BASE_SCHEMA_SNAPSHOT, format!("{}\n", serde_json::to_string_pretty(&old_schema)?)),
		(
			frozen::BASE_CATALOG_SNAPSHOT,
			format!("{}\n", serde_json::to_string_pretty(&old_catalog)?),
		),
	];
	frozen::write_frozen_dir(&rollouts, &rollout_id, &frozen_files, &base)?;
	if let Err(err) = fs::write(&path, raw) {
		let _ = fs::remove_dir_all(rollouts.join(&rollout_id));
		return Err(err).with_context(|| format!("writing rollout file {}", path.display()));
	}
	// Snapshots are written here, next to the manifest, because `plan` is the only
	// command in the lifecycle that runs where the repository is. `complete` runs
	// on the server, typically inside a container whose filesystem nobody commits,
	// so writing them there would advance state the developer never sees and leave
	// the next `plan` diffing from a stale snapshot.
	//
	// The cost is that abandoning a plan leaves the snapshots ahead of the
	// database. Reverting the manifest and the snapshots together (they are all
	// tracked files) is the fix, and is why they are written as a pair.
	save_schema_snapshot(folder, &new_schema)?;
	save_catalog_snapshot(folder, &new_catalog)?;

	log::info!("Generated rollout manifest {}", path.display());
	if !frozen_files.is_empty() {
		log::info!(
			"Froze {} schema file(s) into {}",
			frozen_files.len(),
			rollouts.join(&rollout_id).display()
		);
	}
	log::info!("Updated {}", catalog_snapshot_path(folder).display());
	log::info!(
		"Commit the manifest, its directory and the snapshots together; reverting means reverting \
		 all three."
	);
	Ok(planned)
}

/// Rewrite a loaded manifest's recorded file paths onto this project's canonical
/// keys, returning the legacy prefixes they carried.
///
/// Doing it once, here, is what lets hash verification and file resolution share
/// a single answer. Resolving each path independently at execution time meant
/// stripping leading segments until something happened to exist, which for a
/// module file could land on the same-named file in the default module and apply
/// the wrong DDL.
///
/// A path that matches nothing is left as recorded, so the step still fails with
/// the path the manifest actually named.
fn canonicalise_manifest_paths(spec: &mut RolloutSpec, files: &[SchemaFile]) -> Vec<String> {
	let canonical: Vec<String> = files.iter().map(|file| file.path.clone()).collect();
	let mut prefixes: Vec<String> = Vec::new();

	for step in &mut spec.steps {
		if let RolloutAction::ApplyFiles {
			files,
		} = &mut step.action
		{
			// Frozen entries are canonical by construction: `plan` wrote them from
			// this project's own keys. Only paths from older manifests need this.
			for recorded in files.iter_mut().filter_map(|file| match file {
				FileRef::Path(path) => Some(path),
				FileRef::Frozen(_) => None,
			}) {
				let Some((key, prefix)) = canonicalise_recorded_path(recorded, &canonical) else {
					continue;
				};
				if !prefix.is_empty() && !prefixes.contains(&prefix) {
					prefixes.push(prefix);
				} else if prefix.is_empty() && !prefixes.iter().any(|p| p.is_empty()) {
					// The filesystem root is a prefix like any other.
					prefixes.push(String::new());
				}
				*recorded = key;
			}
		}
	}
	prefixes
}

/// Check manifests without touching a database.
///
/// With an id, that one manifest: a frozen one must have every frozen file
/// present and unchanged; one without frozen files must match the schema folder,
/// as `start` would require. Without an id, every manifest, and how they chain:
/// forks, gaps, frozen files, leftovers in `rollouts/`, and schema changes that
/// no manifest plans yet.
#[doc(hidden)]
pub async fn run_lint(folder: &str, opts: RolloutExecutionOpts) -> Result<()> {
	ensure_local_state_dirs(folder)?;
	match opts.selector.as_deref() {
		Some(selector) => lint_one(folder, selector),
		None => lint_all(folder),
	}
}

fn lint_one(folder: &str, selector: &str) -> Result<()> {
	let mut rollout = load_rollout_spec(resolve_rollout_path(folder, Some(selector))?)?;
	validate_rollout_spec(&rollout.spec)?;
	renames::check_renames(&rollout.spec)?;
	if rollout.spec.has_frozen_files() {
		preflight_frozen(&rollout)?;
		migrations::check_steps(&rollout)?;
	} else {
		let files = collect_schema_files(folder)?;
		let legacy_prefixes = canonicalise_manifest_paths(&mut rollout.spec, &files);
		verify_schema_hash(
			&snapshot_from_files(&files),
			folder,
			&rollout.spec.target_schema_hash,
			&rollout.spec.id,
			&legacy_prefixes,
		)?;
	}
	renames::check_tables(&rollout, || collect_schema_files(folder))?;
	log::info!("Rollout {} is valid (checksum {}).", rollout.spec.id, rollout.checksum);
	Ok(())
}

fn lint_all(folder: &str) -> Result<()> {
	let dir = rollouts_dir(folder);
	let chain = chain::RolloutChain::load(&dir)?;
	if chain.order.is_empty() && chain.unchained.is_empty() {
		log::info!("No rollout manifests in {}.", dir.display());
		return Ok(());
	}
	for warning in &chain.warnings {
		log::warn!("{warning}");
	}

	let mut legacy = Vec::new();
	for rollout in chain.order.iter().chain(&chain.unchained) {
		validate_rollout_spec(&rollout.spec)?;
		renames::check_renames(&rollout.spec)?;
		lint_base_snapshot(rollout);
		if rollout.spec.has_frozen_files() {
			preflight_frozen(rollout)?;
			migrations::check_steps(rollout)?;
		} else if rollout.spec.file_refs().next().is_some() {
			legacy.push(rollout.spec.id.as_str());
		}
		renames::check_tables(rollout, || collect_schema_files(folder))?;
	}
	if !legacy.is_empty() {
		log::warn!(
			"{} rollout(s) were planned before 1.0.0-beta.6 and do not carry their SQL, so they can \
			 only run against the schema they were planned from: {}. To let a database catch up \
			 across them, check out each one's planning commit and run `surrealkit rollout freeze \
			 <id>` there.",
			legacy.len(),
			legacy.join(", ")
		);
	}
	for rollout in &chain.unchained {
		log::warn!(
			"rollout '{}' has no schema hashes, so it is not part of the chain; `rollout up` will \
			 not run it",
			rollout.spec.id
		);
	}
	lint_leftovers(&dir, &chain)?;

	if let Some(newest) = chain.order.last() {
		let files = collect_schema_files(folder)?;
		let mut spec = newest.spec.clone();
		let prefixes = canonicalise_manifest_paths(&mut spec, &files);
		verify_schema_hash(
			&snapshot_from_files(&files),
			folder,
			&spec.target_schema_hash,
			&spec.id,
			&prefixes,
		)
		.map_err(|_| {
			anyhow!(
				"the schema folder has changes that no rollout plans: it does not match where \
					 the newest rollout, '{}', leaves it. Run `surrealkit rollout plan`, and commit \
					 the manifest with its directory and the snapshots.",
				spec.id
			)
		})?;
	}
	log::info!(
		"{} rollout(s) are valid, in order: {}",
		chain.order.len(),
		chain.order.iter().map(|m| m.spec.id.as_str()).collect::<Vec<_>>().join(", ")
	);
	Ok(())
}

/// Warn when the snapshots a rollout keeps from its planning do not hash to
/// where it starts: `rollout discard` would refuse to put them back.
fn lint_base_snapshot(rollout: &LoadedRolloutSpec) {
	let Some(root) = rollout.frozen_root.as_deref() else {
		return;
	};
	let Ok(raw) = fs::read_to_string(root.join(frozen::BASE_SCHEMA_SNAPSHOT)) else {
		return;
	};
	let hash = serde_json::from_str(&raw).ok().and_then(|s| hash_schema_snapshot(&s).ok());
	if hash.as_deref() != Some(rollout.spec.source_schema_hash.as_str()) {
		log::warn!(
			"rollout '{}' keeps snapshots that do not hash to where it starts, so `rollout discard` \
			 could not put them back",
			rollout.spec.id
		);
	}
}

/// Warn about directories in `rollouts/` that belong to no manifest, and files in
/// a manifest's directory that it does not apply.
fn lint_leftovers(dir: &Path, chain: &chain::RolloutChain) -> Result<()> {
	let manifests: BTreeMap<&str, &LoadedRolloutSpec> =
		chain.order.iter().chain(&chain.unchained).map(|m| (m.spec.id.as_str(), m)).collect();
	for entry in fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
		let path = entry?.path();
		if !path.is_dir() {
			continue;
		}
		let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
		if name.starts_with('.') && name.ends_with(".tmp") {
			log::warn!(
				"{} is left over from an interrupted plan or freeze; delete it",
				path.display()
			);
			continue;
		}
		let Some(manifest) = manifests.get(name.as_str()) else {
			log::warn!(
				"{} has no manifest beside it; delete it if its rollout is gone",
				path.display()
			);
			continue;
		};
		let referenced: BTreeSet<PathBuf> = manifest
			.spec
			.file_refs()
			.map(FileRef::path)
			.chain([frozen::BASE_SCHEMA_SNAPSHOT, frozen::BASE_CATALOG_SNAPSHOT])
			.map(|rel| path.join(rel))
			.collect();
		for file in walkdir::WalkDir::new(&path).into_iter().filter_map(Result::ok) {
			if file.file_type().is_file() && !referenced.contains(file.path()) {
				log::warn!(
					"{} is not one of rollout '{}''s frozen files and is never applied",
					file.path().display(),
					name
				);
			}
		}
	}
	Ok(())
}

/// Load a single rollout's recorded state as a structured report (used by
/// [`Rollout::status`]). Returns `None` if no record exists for `rollout_id`.
async fn load_rollout_status_report(
	db: &Surreal<Any>,
	rollout_id: &str,
) -> Result<Option<RolloutStatusReport>> {
	let Some(row) = load_rollout_record(db, rollout_id).await? else {
		return Ok(None);
	};
	let steps = row
		.get("steps")
		.and_then(|v| v.as_array())
		.cloned()
		.unwrap_or_default()
		.iter()
		.map(|step| RolloutStepStatus {
			step_id: string_field(step, "step_id").unwrap_or_default(),
			phase: string_field(step, "phase").unwrap_or_default(),
			kind: string_field(step, "kind").unwrap_or_default(),
			status: string_field(step, "status").unwrap_or_default(),
			error: string_field(step, "error"),
		})
		.collect();
	Ok(Some(RolloutStatusReport {
		id: string_field(&row, "id").unwrap_or_else(|| rollout_id.to_string()),
		name: string_field(&row, "name").unwrap_or_default(),
		status: string_field(&row, "status").as_deref().and_then(RolloutStatus::from_storage),
		started_at: string_field(&row, "started_at"),
		completed_at: string_field(&row, "completed_at"),
		last_error: string_field(&row, "last_error"),
		steps,
	}))
}

#[doc(hidden)]
pub async fn run_status(db: &Surreal<Any>, folder: &str, selector: Option<String>) -> Result<()> {
	run_setup(db, folder).await?;
	crate::compat::log_server(db).await;
	if let Some(id) = &selector {
		log_migration_progress(db, folder, id).await;
	}
	let from = if selector.is_some() {
		"type::record('__rollout', $id)"
	} else {
		"__rollout"
	};
	let query = format!(
		"SELECT id, name, status, started_at, completed_at, last_error, reversibility, steps \
		 FROM {from} ORDER BY started_at DESC;"
	);

	let whole_chain = selector.is_none();
	let mut req = db.query(query);
	if let Some(id) = selector {
		req = req.bind(("id", id));
	}
	let mut resp = req.await?;
	let raw_rows: Vec<surrealdb_types::Value> = resp.take(0)?;
	let rows: Vec<Value> =
		raw_rows.into_iter().map(|v| Value::from_value(v).unwrap_or(Value::Null)).collect();
	if rows.is_empty() {
		log::info!("No rollout records found.");
	}
	log_records(&rows);
	if whole_chain && let Err(err) = log_chain(db, folder).await {
		log::warn!("could not work out which rollouts are pending: {err:#}");
	}
	Ok(())
}

/// Report what SurrealDB is still doing to the tables a rollout migrates.
async fn log_migration_progress(db: &Surreal<Any>, folder: &str, selector: &str) {
	let Ok(rollout) = resolve_rollout_path(folder, Some(selector)).and_then(load_rollout_spec)
	else {
		return;
	};
	let Ok(started) = migrations::start_migrations(&rollout) else {
		return;
	};
	let mut tables: Vec<String> = started.into_iter().map(|item| item.migration.table).collect();
	tables.sort();
	tables.dedup();
	for table in tables {
		let Ok(info) = info_json(db, "INFO FOR TABLE $table;", Some(&table)).await else {
			continue;
		};
		let now = migrations::progress(&table, &info);
		for line in now.running {
			log::info!("migration still running: {line}");
		}
		for line in now.failed {
			log::warn!("migration finished with records that do not fit: {line}");
		}
	}
}

/// Report where this database is in the manifest chain, and what is left.
async fn log_chain(db: &Surreal<Any>, folder: &str) -> Result<()> {
	let chain = chain::RolloutChain::load(&rollouts_dir(folder))?;
	if chain.order.is_empty() {
		return Ok(());
	}
	let plan = chain::plan_for(db, folder, &chain, None).await?;
	log::info!("");
	log::info!("This database is {}.", plan.position.describe());
	log::info!("  applied: {}", plan.applied.len());
	let mut waiting = plan.pending.as_slice();
	match (plan.head_status.as_deref(), plan.pending.first()) {
		(Some("rolled_back"), Some(head)) => {
			log::info!(
				"  rolled back: {} (run it again with `surrealkit rollout start {}`, or drop it with \
				 `surrealkit rollout discard {}`)",
				head.spec.id,
				head.spec.id,
				head.spec.id
			);
			waiting = &plan.pending[1..];
		}
		(Some(status), Some(head)) => {
			log::info!("  in flight: {} ({status})", head.spec.id);
			waiting = &plan.pending[1..];
		}
		_ => {}
	}
	if waiting.is_empty() {
		log::info!("  pending: none");
	} else {
		log::info!("  pending, in order:");
		for m in waiting {
			log::info!("    - {}", m.spec.id);
		}
	}
	up::report_history(&plan);
	Ok(())
}

fn log_records(rows: &[Value]) {
	for row in rows {
		let id = string_field(row, "id").unwrap_or_else(|| "<unknown>".to_string());
		let name = string_field(row, "name").unwrap_or_else(|| "<unnamed>".to_string());
		let status = string_field(row, "status").unwrap_or_else(|| "<unknown>".to_string());
		log::info!("{} [{}] {}", id, status, name);
		if let Some(started_at) = string_field(row, "started_at") {
			log::info!("  started_at: {}", started_at);
		}
		if let Some(completed_at) = string_field(row, "completed_at") {
			log::info!("  completed_at: {}", completed_at);
		}
		if let Some(last_error) = string_field(row, "last_error") {
			log::info!("  last_error: {}", last_error);
		}
		if string_field(row, "reversibility").as_deref() == Some("definition_only") {
			log::info!(
				"  reversibility: definition_only (rollback restores the previous \
				 definitions, not data written under the new ones)"
			);
		}

		let steps = row.get("steps").and_then(|v| v.as_array()).cloned().unwrap_or_default();
		for step in steps {
			let step_id = string_field(&step, "step_id").unwrap_or_else(|| "<step>".to_string());
			let phase = string_field(&step, "phase").unwrap_or_else(|| "?".to_string());
			let kind = string_field(&step, "kind").unwrap_or_else(|| "?".to_string());
			let status = string_field(&step, "status").unwrap_or_else(|| "?".to_string());
			log::info!("  - {} [{}:{}] {}", step_id, phase, kind, status);
			if let Some(err) = string_field(&step, "error") {
				log::info!("    error: {}", err);
			}
		}
	}
}

#[doc(hidden)]
pub async fn run_start(
	db: &Surreal<Any>,
	folder: &str,
	opts: RolloutExecutionOpts,
	vars: &TemplateVars,
) -> Result<()> {
	run_setup(db, folder).await?;
	ensure_local_state_dirs(folder)?;
	let mut rollout = load_rollout_spec(resolve_rollout_path(folder, opts.selector.as_deref())?)?;
	validate_rollout_spec(&rollout.spec)?;
	let target = if rollout.spec.is_frozen() {
		// A frozen rollout carries what it applies, so the schema folder does not
		// have to match it. What has to hold instead is order: it must be the next
		// rollout this database is due.
		preflight_frozen(&rollout)?;
		migrations::check_steps(&rollout)?;
		chain::require_next(db, folder, &rollout).await?;
		TargetCatalog::frozen(&rollout)?
	} else {
		let files = collect_schema_files(folder)?;
		let legacy_prefixes = canonicalise_manifest_paths(&mut rollout.spec, &files);
		verify_schema_hash(
			&snapshot_from_files(&files),
			folder,
			&rollout.spec.target_schema_hash,
			&rollout.spec.id,
			&legacy_prefixes,
		)?;
		chain::warn_if_not_next(db, folder, &rollout).await;
		TargetCatalog::Full(build_catalog_snapshot(&files, false)?)
	};
	let mut source_catalog = live_catalog(db, &rollout.spec.module()?, Some(folder)).await?;
	repair_live_catalog(&mut source_catalog, folder)?;
	let ctx = StepContext::new(vars, Some(folder), opts.query_timeout);
	start_inner(db, &rollout, &source_catalog, &target, || collect_schema_files(folder), &ctx).await
}

/// Rename entries an older release recorded under cut-short quoted names to the
/// names the schema folder gives them. The folder is only a lookup here: an
/// entry it does not explain is kept, since a frozen rollout does not have to
/// match the folder.
pub(crate) fn repair_live_catalog(catalog: &mut CatalogSnapshot, folder: &str) -> Result<()> {
	let disk = build_catalog_snapshot(&collect_schema_files(folder)?, false)?;
	crate::schema_state::reconcile_garbled(
		&mut catalog.entities,
		&disk.entities,
		crate::schema_state::Unmatched::Keep,
	);
	Ok(())
}

/// The catalog the database records now, as a snapshot.
async fn live_catalog(
	db: &Surreal<Any>,
	module: &Module,
	folder: Option<&str>,
) -> Result<CatalogSnapshot> {
	let source_entities = load_managed_entities(db, module, folder).await?;
	Ok(CatalogSnapshot {
		version: 2,
		entities: source_entities.into_iter().map(|r| r.entity).collect(),
		operations: Vec::new(),
	})
}

/// Runs the start phase of a rollout defined entirely in code.
///
/// `spec` describes the rollout steps. `target_files` is the desired schema state;
/// it is used to build the entity catalog and verify `spec.target_schema_hash`
/// when that field is non-empty.
///
/// `ApplySchema` steps in `spec` should carry their SurrealQL in the `sql` field
/// rather than in `files`, since no filesystem is read during execution.
///
/// `vars` is applied to step SQL (`ApplySchema`, `RunSql`, `AssertSql`) before execution.
/// Pass `&TemplateVars::default()` if no substitution is needed.
pub(crate) async fn run_start_with_spec(
	db: &Surreal<Any>,
	folder: Option<&str>,
	spec: &RolloutSpec,
	target_files: &[crate::sync::EmbeddedSchemaFile],
	vars: &TemplateVars,
) -> Result<()> {
	// `Some` selects the CLI's filesystem workflow, which scaffolds
	// `<folder>/setup.surql` when missing. Code-driven rollouts pass `None` so
	// nothing is written into the caller's working directory.
	match folder {
		Some(folder) => run_setup(db, folder).await?,
		None => crate::setup::run_setup_embedded(db).await?,
	}
	validate_rollout_spec(spec)?;
	// The checksum is taken here, of the caller's spec, so it matches what
	// `complete` and `rollback` compute from the same spec. It used to be taken
	// after the paths below were canonicalised, which made `complete` fail with a
	// checksum mismatch for any spec whose paths needed it.
	let mut rollout = make_loaded_spec(spec, folder);

	let target = if spec.has_frozen_files() {
		preflight_frozen(&rollout)?;
		migrations::check_steps(&rollout)?;
		if !target_files.is_empty() {
			log::warn!(
				"rollout '{}' is frozen, so its catalog comes from its frozen files; the target \
				 files passed to Rollout::new are not used",
				spec.id
			);
		}
		TargetCatalog::frozen(&rollout)?
	} else {
		let schema_files = embedded_to_schema_files(target_files);
		let legacy_prefixes = canonicalise_manifest_paths(&mut rollout.spec, &schema_files);
		if !spec.target_schema_hash.is_empty() {
			// Same verification the CLI performs, including the pre-1.0.0-beta.2
			// fallback. An embedded caller shipping a manifest that CI planned has
			// the same foreign-prefix problem, and had no way through it while this
			// path compared hashes directly.
			verify_schema_hash(
				&snapshot_from_files(&schema_files),
				folder.unwrap_or(crate::constants::DEFAULT_ROOT_DIR),
				&spec.target_schema_hash,
				&spec.id,
				&legacy_prefixes,
			)?;
		}
		TargetCatalog::Full(build_catalog_snapshot(&schema_files, false)?)
	};
	let source_catalog = live_catalog(db, &spec.module()?, folder).await?;
	let ctx = StepContext::new(vars, folder, None);
	let files = || Ok(embedded_to_schema_files(target_files));
	start_inner(db, &rollout, &source_catalog, &target, files, &ctx).await
}

/// `files` is the schema a rename's table is looked up in where the rollout's
/// frozen files do not cover it: the schema folder, or a library caller's target
/// files.
async fn start_inner(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	source_catalog: &CatalogSnapshot,
	target: &TargetCatalog,
	files: impl FnOnce() -> Result<Vec<SchemaFile>>,
	ctx: &StepContext<'_>,
) -> Result<()> {
	let lock = acquire_lock(db, &rollout.spec.module()?, "global").await?;
	let keep_alive = LockKeepAlive::spawn(db, &lock);
	let result = async {
		ensure_no_conflicting_active_rollout(db, &rollout.spec.id).await?;
		let mut record = load_rollout_record(db, &rollout.spec.id).await?;
		let id = &rollout.spec.id;
		match record.as_ref().and_then(|row| string_field(row, "status")).as_deref() {
			Some("completed") => bail!("rollout '{id}' is already completed"),
			// Rollback put the database back where it was before this rollout, so
			// starting it again is a first run: a fresh record, and a fresh capture
			// of what a rollback would restore.
			Some("rolled_back") => {
				log::info!("Rollout {id} was rolled back; starting it again.");
				record = None;
			}
			// Start has finished. Running it again would only write `running_start`
			// and then `ready_to_complete`, and a failure between the two would
			// strand a finished start back in `running_start`.
			Some("ready_to_complete") => {
				if let Some(row) = &record {
					verify_rollout_record_matches(row, rollout)?;
				}
				log::log!(
					ctx.progress(),
					"Rollout {id} has already started and is ready to complete."
				);
				return Ok(());
			}
			// Completing has begun, and may have removed what start relied on, so
			// the start phase must not run again.
			Some("running_complete") => bail!(
				"rollout '{id}' is completing (status=running_complete). Run `surrealkit rollout \
				 complete {id}` to resume it, or `surrealkit rollout repair {id}` if its complete \
				 steps all ran."
			),
			Some("failed")
				if record
					.as_ref()
					.is_some_and(|row| phase_recorded(row, RolloutPhase::Complete)) =>
			{
				bail!(
					"rollout '{id}' failed while completing. Run `surrealkit rollout complete {id}` to \
				 resume it."
				)
			}
			_ => {}
		}
		// The rollout's state is judged first: the rename checks guard the copy,
		// which runs in the start phase, so a rollout already past it is not held
		// to them. A rollout ready to complete has run its copy, and refusing it
		// for the level now would only strand it. They run before anything is
		// recorded, so a refusal leaves no record behind.
		renames::check_renames(&rollout.spec)?;
		renames::check_tables(rollout, files)?;
		renames::check_database(db, &rollout.spec).await?;
		// Capture what a rollback would restore *before* anything else, including
		// before the record exists. The previous definition of a modified entity
		// lives nowhere on disk (the catalog snapshot keeps only a hash), so the
		// live database is the only source for it.
		//
		// Ordering matters more than it looks. If the capture ran after
		// `create_rollout_record` and then failed, the record would exist with no
		// definitions, the operator's re-run would see a resume and skip the
		// capture, and `rollout rollback` would be permanently unavailable for that
		// rollout with no way to recover it. Capturing first means a failure here
		// leaves no record at all, so re-running `start` is still a first run.
		// Sequences, users, access methods and models are never restored (see
		// `unrestorable`), so there is nothing to capture for them, and no point
		// warning that their live definition is missing.
		let restorable: Vec<EntityKey> = rollout
			.spec
			.steps
			.iter()
			.filter_map(|step| match &step.action {
				RolloutAction::RestoreDefinitions {
					entities,
				} => Some(entities.clone()),
				_ => migrations::revert_capture(step).map(|entity| vec![entity]),
			})
			.flatten()
			.filter(|entity| restorable_kind(&entity.kind))
			.collect();

		match record.as_ref() {
			// A resume. The opening run already captured; re-reading now would pick
			// up whatever the expand phase wrote and overwrite the originals.
			Some(row) => {
				verify_rollout_record_matches(row, rollout)?;
				log::debug!(
					"rollout '{}' is resuming; keeping the rollback definitions the opening \
					 run captured",
					rollout.spec.id
				);
			}
			None => {
				let restored = restore_wiped_catalog(db, rollout, source_catalog).await?;
				let source_entities = restored.as_deref().unwrap_or(&source_catalog.entities);
				let captured = if restorable.is_empty() {
					BTreeMap::new()
				} else {
					capture_definitions(db, &restorable).await?
				};
				let missing: Vec<String> = restorable
					.iter()
					.map(|e| entity_key_string(&e.kind, e.scope.as_deref(), &e.name))
					.filter(|key| !captured.contains_key(key))
					.collect();
				// Say this now, not at rollback time. A modified entity is one the
				// snapshot says already existed, so finding it absent in the live
				// database means real drift, and that rollback cannot restore it.
				if !missing.is_empty() {
					log::warn!(
						"no live definition found for {}, so `rollout rollback` will not be \
						 able to restore {}. The catalog snapshot says they already existed, \
						 so this database has drifted from it -- check that it is the one you \
						 meant, and that the schema was ever applied here.",
						missing.join(", "),
						if missing.len() == 1 {
							"it"
						} else {
							"them"
						}
					);
				}
				if !restorable.is_empty() {
					log::info!(
						"captured {} definition(s) for rollback of {} modified entit{}",
						captured.len(),
						restorable.len(),
						if restorable.len() == 1 {
							"y"
						} else {
							"ies"
						}
					);
				}
				// Resolved against the source the record keeps, so a frozen rollout's
				// target is exactly that source with this rollout's changes applied.
				let target_entities = target.resolve(source_entities);
				create_rollout_record(
					db,
					rollout,
					source_entities,
					&target_entities,
					RolloutStatus::Planned,
					&captured,
				)
				.await?;
			}
		}

		set_rollout_status(db, &rollout.spec.id, RolloutStatus::RunningStart, None, None).await?;
		if let Err(err) = execute_phase(db, rollout, RolloutPhase::Start, ctx).await {
			set_rollout_status(
				db,
				&rollout.spec.id,
				RolloutStatus::Failed,
				Some(&format!("{err:#}")),
				None,
			)
			.await?;
			return Err(err);
		}
		set_rollout_status(db, &rollout.spec.id, RolloutStatus::ReadyToComplete, None, None)
			.await?;
		log::log!(ctx.progress(), "Rollout {} is ready to complete.", rollout.spec.id);
		Ok(())
	}
	.await;
	drop(keep_alive);
	finish_locked(db, &lock, result).await
}

#[doc(hidden)]
pub async fn run_complete(
	db: &Surreal<Any>,
	folder: &str,
	opts: RolloutExecutionOpts,
	vars: &TemplateVars,
) -> Result<()> {
	run_setup(db, folder).await?;
	let mut rollout = load_rollout_spec(resolve_rollout_path(folder, opts.selector.as_deref())?)?;
	validate_rollout_spec(&rollout.spec)?;
	// Same rewrite as `start`: a manifest planned elsewhere records foreign paths,
	// and `complete` / `rollback` execute steps too.
	canonicalise_manifest_paths(&mut rollout.spec, &collect_schema_files(folder)?);
	let ctx = StepContext::new(vars, Some(folder), opts.query_timeout);
	complete_inner(db, &rollout, &ctx).await
}

/// Runs the complete phase of a rollout defined entirely in code.
///
/// The `spec` must be identical to the one passed to [`run_start_with_spec`].
/// `vars` is applied to step SQL before execution; pass `&TemplateVars::default()`
/// if no substitution is needed.
pub(crate) async fn run_complete_with_spec(
	db: &Surreal<Any>,
	folder: Option<&str>,
	spec: &RolloutSpec,
	vars: &TemplateVars,
) -> Result<()> {
	// `Some` selects the CLI's filesystem workflow, which scaffolds
	// `<folder>/setup.surql` when missing. Code-driven rollouts pass `None` so
	// nothing is written into the caller's working directory.
	match folder {
		Some(folder) => run_setup(db, folder).await?,
		None => crate::setup::run_setup_embedded(db).await?,
	}
	validate_rollout_spec(spec)?;
	let ctx = StepContext::new(vars, folder, None);
	complete_inner(db, &make_loaded_spec(spec, folder), &ctx).await
}

async fn complete_inner(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	ctx: &StepContext<'_>,
) -> Result<()> {
	let lock = acquire_lock(db, &rollout.spec.module()?, "global").await?;
	let keep_alive = LockKeepAlive::spawn(db, &lock);
	let result = async {
		let row = load_rollout_record(db, &rollout.spec.id)
			.await?
			.ok_or_else(|| anyhow!("rollout '{}' has not been started", rollout.spec.id))?;
		verify_rollout_record_matches(&row, rollout)?;
		match string_field(&row, "status").as_deref() {
			Some("ready_to_complete") | Some("running_complete") => {}
			// A failure while completing resumes here. A failure while starting
			// does too once every start step ran, which is a start that failed
			// only on its final status write.
			Some("failed")
				if phase_recorded(&row, RolloutPhase::Complete)
					|| start_phase_finished(&row, &rollout.spec) => {}
			Some("failed") => bail!(
				"rollout '{}' failed before its start phase finished, so it cannot complete. Re-run \
				 `surrealkit rollout start {}`, which carries on from the first step that did not \
				 finish, or roll it back.",
				rollout.spec.id,
				rollout.spec.id
			),
			Some(other) => {
				bail!("rollout '{}' is not ready to complete (status={})", rollout.spec.id, other)
			}
			None => bail!("rollout '{}' has no status", rollout.spec.id),
		}
		set_rollout_status(db, &rollout.spec.id, RolloutStatus::RunningComplete, None, None)
			.await?;
		if let Err(err) = execute_phase(db, rollout, RolloutPhase::Complete, ctx).await {
			set_rollout_status(
				db,
				&rollout.spec.id,
				RolloutStatus::Failed,
				Some(&format!("{err:#}")),
				None,
			)
			.await?;
			return Err(err);
		}
		let target_entities = deserialize_entities_field(&row, "target_entities")?;
		if let Err(err) =
			replace_managed_entities(db, &rollout.spec.module()?, &target_entities, None, "active")
				.await
		{
			return Err(catalog_write_failed(
				db,
				&rollout.spec.id,
				RolloutStatus::RunningComplete,
				err,
			)
			.await);
		}
		set_rollout_status(
			db,
			&rollout.spec.id,
			RolloutStatus::Completed,
			None,
			Some(OffsetDateTime::now_utc().format(&Rfc3339)?),
		)
		.await?;
		log::info!("Completed rollout {}.", rollout.spec.id);
		Ok(())
	}
	.await;
	drop(keep_alive);
	finish_locked(db, &lock, result).await
}

#[doc(hidden)]
pub async fn run_rollback(
	db: &Surreal<Any>,
	folder: &str,
	opts: RolloutExecutionOpts,
	vars: &TemplateVars,
) -> Result<()> {
	run_setup(db, folder).await?;
	let mut rollout = load_rollout_spec(resolve_rollout_path(folder, opts.selector.as_deref())?)?;
	validate_rollout_spec(&rollout.spec)?;
	// Same rewrite as `start`: a manifest planned elsewhere records foreign paths,
	// and `complete` / `rollback` execute steps too.
	canonicalise_manifest_paths(&mut rollout.spec, &collect_schema_files(folder)?);
	let ctx = StepContext::new(vars, Some(folder), opts.query_timeout);
	rollback_inner(db, &rollout, &ctx).await
}

/// Runs the rollback phase of a rollout defined entirely in code.
///
/// The `spec` must be identical to the one passed to [`run_start_with_spec`].
/// `vars` is applied to step SQL before execution; pass `&TemplateVars::default()`
/// if no substitution is needed.
pub(crate) async fn run_rollback_with_spec(
	db: &Surreal<Any>,
	folder: Option<&str>,
	spec: &RolloutSpec,
	vars: &TemplateVars,
) -> Result<()> {
	// `Some` selects the CLI's filesystem workflow, which scaffolds
	// `<folder>/setup.surql` when missing. Code-driven rollouts pass `None` so
	// nothing is written into the caller's working directory.
	match folder {
		Some(folder) => run_setup(db, folder).await?,
		None => crate::setup::run_setup_embedded(db).await?,
	}
	validate_rollout_spec(spec)?;
	let ctx = StepContext::new(vars, folder, None);
	rollback_inner(db, &make_loaded_spec(spec, folder), &ctx).await
}

async fn rollback_inner(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	ctx: &StepContext<'_>,
) -> Result<()> {
	let lock = acquire_lock(db, &rollout.spec.module()?, "global").await?;
	let keep_alive = LockKeepAlive::spawn(db, &lock);
	let result = async {
		let row = load_rollout_record(db, &rollout.spec.id)
			.await?
			.ok_or_else(|| anyhow!("rollout '{}' has not been started", rollout.spec.id))?;
		verify_rollout_record_for_rollback(&row, rollout)?;
		migrations::check_steps(rollout)?;
		match string_field(&row, "status").as_deref() {
			Some("completed") => bail!("rollout '{}' is already completed", rollout.spec.id),
			Some("rolled_back") => {
				log::info!("Rollout {} is already rolled back.", rollout.spec.id);
				return Ok(());
			}
			_ => {}
		}
		migrations::refuse_unrevertable_rollback(rollout, |step_id| {
			step_logged_completed(&row, step_id)
		})?;
		set_rollout_status(db, &rollout.spec.id, RolloutStatus::RunningRollback, None, None)
			.await?;
		if let Err(err) = execute_phase(db, rollout, RolloutPhase::Rollback, ctx).await {
			set_rollout_status(
				db,
				&rollout.spec.id,
				RolloutStatus::Failed,
				Some(&format!("{err:#}")),
				None,
			)
			.await?;
			return Err(err);
		}
		let source_entities = deserialize_entities_field(&row, "source_entities")?;
		if let Err(err) =
			replace_managed_entities(db, &rollout.spec.module()?, &source_entities, None, "active")
				.await
		{
			return Err(catalog_write_failed(
				db,
				&rollout.spec.id,
				RolloutStatus::RunningRollback,
				err,
			)
			.await);
		}
		set_rollout_status(
			db,
			&rollout.spec.id,
			RolloutStatus::RolledBack,
			None,
			Some(OffsetDateTime::now_utc().format(&Rfc3339)?),
		)
		.await?;
		log::info!("Rolled back rollout {}.", rollout.spec.id);
		Ok(())
	}
	.await;
	drop(keep_alive);
	finish_locked(db, &lock, result).await
}

/// Heal a rollout left in an intermediate state without re-running SQL steps.
#[doc(hidden)]
pub async fn run_repair(db: &Surreal<Any>, folder: &str, opts: RolloutExecutionOpts) -> Result<()> {
	run_setup(db, folder).await?;
	let rollout = load_rollout_spec(resolve_rollout_path(folder, opts.selector.as_deref())?)?;
	validate_rollout_spec(&rollout.spec)?;
	repair_inner(db, &rollout).await
}

async fn repair_inner(db: &Surreal<Any>, rollout: &LoadedRolloutSpec) -> Result<()> {
	let lock = acquire_lock(db, &rollout.spec.module()?, "global").await?;
	let result = async {
		let row = load_rollout_record(db, &rollout.spec.id)
			.await?
			.ok_or_else(|| anyhow!("rollout '{}' has no __rollout record", rollout.spec.id))?;
		verify_rollout_record_matches(&row, rollout)?;
		let status = string_field(&row, "status").unwrap_or_default();
		match status.as_str() {
			"running_complete" => {
				let target_entities = deserialize_entities_field(&row, "target_entities")?;
				if let Err(err) = replace_managed_entities(
					db,
					&rollout.spec.module()?,
					&target_entities,
					None,
					"active",
				)
				.await
				{
					return Err(catalog_write_failed(
						db,
						&rollout.spec.id,
						RolloutStatus::RunningComplete,
						err,
					)
					.await);
				}
				set_rollout_status(
					db,
					&rollout.spec.id,
					RolloutStatus::Completed,
					None,
					Some(OffsetDateTime::now_utc().format(&Rfc3339)?),
				)
				.await?;
				log::info!(
					"Repaired rollout {}: running_complete → completed.",
					rollout.spec.id
				);
			}
			"running_rollback" => {
				let source_entities = deserialize_entities_field(&row, "source_entities")?;
				if let Err(err) = replace_managed_entities(
					db,
					&rollout.spec.module()?,
					&source_entities,
					None,
					"active",
				)
				.await
				{
					return Err(catalog_write_failed(
						db,
						&rollout.spec.id,
						RolloutStatus::RunningRollback,
						err,
					)
					.await);
				}
				set_rollout_status(
					db,
					&rollout.spec.id,
					RolloutStatus::RolledBack,
					None,
					Some(OffsetDateTime::now_utc().format(&Rfc3339)?),
				)
				.await?;
				log::info!(
					"Repaired rollout {}: running_rollback → rolled_back.",
					rollout.spec.id
				);
			}
			// Every start step ran, and only the final status write is missing:
			// make it, rather than call a finished start a failure.
			"running_start" if start_phase_finished(&row, &rollout.spec) => {
				set_rollout_status(
					db,
					&rollout.spec.id,
					RolloutStatus::ReadyToComplete,
					None,
					None,
				)
				.await?;
				log::info!(
					"Repaired rollout {}: running_start → ready_to_complete (every start step had \
					 run).",
					rollout.spec.id
				);
			}
			"running_start" => {
				set_rollout_status(
					db,
					&rollout.spec.id,
					RolloutStatus::Failed,
					Some(
						"repair: rollout was killed mid-start; re-run `rollout start` (idempotent) or `rollout rollback`",
					),
					None,
				)
				.await?;
				log::info!(
					"Repaired rollout {}: running_start → failed (re-run start or rollback).",
					rollout.spec.id
				);
			}
			"completed" | "rolled_back" => {
				log::info!("Rollout {} is already in a terminal state ({}); nothing to repair.", rollout.spec.id, status);
			}
			other => bail!(
				"rollout '{}' is not in a repairable state (status={})",
				rollout.spec.id,
				other
			),
		}
		Ok(())
	}
	.await;
	finish_locked(db, &lock, result).await
}

/// Force a stuck or failed rollout to the terminal `rolled_back` state by id,
/// without running any rollback SQL and without needing the original spec.
///
/// Use this as a last-resort recovery when a rollout is wedged in `failed`,
/// `running_start`, `ready_to_complete`, `running_complete`, or `running_rollback`
/// and is blocking new rollouts (only one may be active at a time). It does **not**
/// undo any schema changes the rollout already applied — reconcile those with a
/// fresh sync or a new rollout afterwards. Already-terminal rollouts are a no-op.
#[doc(hidden)]
pub async fn run_abandon_rollout(
	db: &Surreal<Any>,
	module: &Module,
	rollout_id: &str,
) -> Result<()> {
	let lock = acquire_lock(db, module, "global").await?;
	let result = async {
		let row = load_rollout_record(db, rollout_id)
			.await?
			.ok_or_else(|| anyhow!("rollout '{}' has no __rollout record", rollout_id))?;
		match string_field(&row, "status").as_deref() {
			Some("completed") => {
				bail!("rollout '{}' is already completed; nothing to abandon", rollout_id)
			}
			Some("rolled_back") => {
				log::info!("Rollout {} is already rolled back.", rollout_id);
				return Ok(());
			}
			_ => {}
		}
		set_rollout_status(
			db,
			rollout_id,
			RolloutStatus::RolledBack,
			Some("abandoned: force-transitioned to rolled_back; schema changes were not reverted"),
			Some(OffsetDateTime::now_utc().format(&Rfc3339)?),
		)
		.await?;
		log::info!("Abandoned rollout {} (forced → rolled_back).", rollout_id);
		Ok(())
	}
	.await;
	finish_locked(db, &lock, result).await
}

pub(crate) async fn load_active_rollout_id(db: &Surreal<Any>) -> Result<Option<String>> {
	let mut resp = db
		.query(
			"SELECT record::id(id) AS rollout_id, started_at FROM __rollout \
			 WHERE status INSIDE ['planned', 'running_start', 'ready_to_complete', 'running_complete', 'running_rollback', 'failed'] \
			 ORDER BY started_at DESC LIMIT 1;",
		)
		.await?;
	let raw: Option<surrealdb_types::Value> = resp.take(0)?;
	let row = raw.map(|v| Value::from_value(v).unwrap_or(Value::Null));
	Ok(row.and_then(|value| string_field(&value, "rollout_id")))
}

pub(crate) async fn load_managed_entities(
	db: &Surreal<Any>,
	module: &Module,
	folder: Option<&str>,
) -> Result<Vec<ManagedEntityRecord>> {
	let mut resp = db
		.query("SELECT key, val FROM __entity WHERE ns = $ns;")
		.bind(("ns", module.partition(Partition::Schema)))
		.await?;
	let rows: Vec<Value> = resp.take(0)?;
	let mut out = Vec::with_capacity(rows.len());
	for row in rows {
		let key = string_field_req(&row, "key")?;
		let val = row.get("val").cloned().unwrap_or(Value::Null);

		// key format: "kind:scope:name" (scope may be empty)
		let parts: Vec<&str> = key.splitn(3, ':').collect();
		if parts.len() < 3 {
			continue;
		}
		let kind = EntityKind::from_storage(parts[0]);
		let scope = if parts[1].is_empty() {
			None
		} else {
			Some(parts[1].to_string())
		};
		let name = parts[2].to_string();

		// Written by an older release, `source_path` may still be
		// working-directory-relative. Normalise so it compares against the
		// folder-relative paths the catalog now produces.
		let raw_source_path = val.get("source_path").and_then(|v| v.as_str()).unwrap_or_default();
		let source_path = match folder {
			Some(folder) => strip_folder_prefix(folder, raw_source_path),
			None => raw_source_path.to_string(),
		};
		let statement_hash =
			val.get("statement_hash").and_then(|v| v.as_str()).unwrap_or_default().to_string();
		let file_hash =
			val.get("file_hash").and_then(|v| v.as_str()).unwrap_or_default().to_string();
		let active_rollout_id =
			val.get("active_rollout_id").and_then(|v| v.as_str()).map(str::to_string);
		let state = val.get("state").and_then(|v| v.as_str()).unwrap_or("active").to_string();

		out.push(ManagedEntityRecord {
			entity: CatalogEntity {
				kind,
				scope,
				name,
				source_path,
				statement_hash,
				file_hash,
				migration: None,
			},
			active_rollout_id,
			state,
		});
	}
	out.sort_by(|a, b| a.entity.cmp(&b.entity));
	Ok(out)
}

/// Most rows a single `__entity` write puts in one transaction.
///
/// `complete` used to rewrite the whole catalog in one `FOR` statement, so the
/// transaction grew with every object the schema had ever defined. A few hundred
/// rows in, SurrealDB Cloud stopped committing it. Chunking keeps every
/// transaction this size however large the schema grows, at the cost of one
/// round trip per chunk rather than the one per row that hung in issue #55.
const ENTITY_WRITE_CHUNK: usize = 50;

/// How many write passes [`write_partition`] makes before giving up. A chunk that
/// loses a retryable transaction conflict commits nothing, so the next pass
/// re-reads the partition and carries on from where the last one stopped.
const ENTITY_WRITE_PASSES: u32 = 4;

/// What [`write_partition`] does with stored keys that are not in `desired`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionWrite {
	/// Delete them, so the partition ends up holding exactly `desired`.
	Replace,
	/// Leave them alone.
	Merge,
}

/// Bring one `__entity` partition to `desired` (key → `val`) without ever losing
/// a row.
///
/// This replaces deleting the whole partition and then creating every row. Those
/// ran as two transactions, so when the second failed the first had already
/// committed and the catalog was left empty. Here:
///
/// - only the difference is written, so a rollout touches its own delta rather
///   than the whole catalog;
/// - an existing row is updated in place, so it is never absent and its
///   `by_ns_key` entry is never rewritten;
/// - stale keys are deleted only after every other write has committed;
/// - writes go in bounded chunks of one transaction each.
///
/// At every point in between, each key of old ∪ new is present with either its
/// old or its new value. The loop only returns once a fresh read of the partition
/// leaves nothing to write, so success is verified, and a re-run after a failure
/// converges from wherever the failed run stopped.
pub(crate) async fn write_partition(
	db: &Surreal<Any>,
	ns: &str,
	desired: &BTreeMap<String, Value>,
	mode: PartitionWrite,
) -> Result<()> {
	let desired: BTreeMap<&str, Value> =
		desired.iter().map(|(key, val)| (key.as_str(), strip_nulls(val))).collect();
	let mut pass = 0;
	loop {
		let stored = load_partition(db, ns).await?;
		let plan = PartitionPlan::diff(&stored, &desired, mode);
		if plan.is_empty() {
			return Ok(());
		}
		pass += 1;
		if pass > ENTITY_WRITE_PASSES {
			bail!(
				"__entity partition '{ns}' did not converge after {ENTITY_WRITE_PASSES} passes \
				 ({} to create, {} to update, {} to delete). No row was deleted before its \
				 replacement was written, so re-running is safe.",
				plan.create.len(),
				plan.update.len(),
				plan.delete.len()
			);
		}
		match plan.apply(db, ns).await {
			Ok(()) => {}
			Err(err) if is_retryable_conflict(&err) && pass < ENTITY_WRITE_PASSES => {
				log::warn!(
					"__entity partition '{ns}': transaction conflict on pass \
					 {pass}/{ENTITY_WRITE_PASSES}, retrying: {err:#}"
				);
				tokio::time::sleep(conflict_backoff(pass)).await;
			}
			Err(err) => {
				return Err(err).with_context(|| format!("writing __entity partition '{ns}'"));
			}
		}
	}
}

/// The writes that take a stored partition to the desired one.
#[derive(Debug, Default)]
struct PartitionPlan {
	/// `{ key, val }` rows for keys that are not stored yet.
	create: Vec<Value>,
	/// `{ key, val }` rows for stored keys whose value differs.
	update: Vec<Value>,
	/// Stored keys that are not desired. Empty under [`PartitionWrite::Merge`].
	delete: Vec<String>,
}

impl PartitionPlan {
	fn diff(
		stored: &BTreeMap<String, Value>,
		desired: &BTreeMap<&str, Value>,
		mode: PartitionWrite,
	) -> Self {
		let mut plan = Self::default();
		for (&key, val) in desired {
			match stored.get(key) {
				Some(current) if current == val => {}
				Some(_) => plan.update.push(serde_json::json!({ "key": key, "val": val })),
				None => plan.create.push(serde_json::json!({ "key": key, "val": val })),
			}
		}
		if mode == PartitionWrite::Replace {
			plan.delete =
				stored.keys().filter(|key| !desired.contains_key(key.as_str())).cloned().collect();
		}
		plan
	}

	fn is_empty(&self) -> bool {
		self.create.is_empty() && self.update.is_empty() && self.delete.is_empty()
	}

	/// Creates and updates first, deletes last: until the deletes run, nothing that
	/// was stored has gone anywhere.
	async fn apply(&self, db: &Surreal<Any>, ns: &str) -> Result<()> {
		for chunk in self.create.chunks(ENTITY_WRITE_CHUNK) {
			db.query(
				"FOR $row IN $rows { \
				 	CREATE __entity CONTENT { ns: $ns, key: $row.key, val: $row.val, updated_at: time::now() }; \
				 };",
			)
			.bind(("ns", ns.to_string()))
			.bind(("rows", chunk.to_vec()))
			.await?
			.check()?;
		}
		for chunk in self.update.chunks(ENTITY_WRITE_CHUNK) {
			db.query(
				"FOR $row IN $rows { \
				 	UPDATE __entity SET val = $row.val, updated_at = time::now() \
				 		WHERE ns = $ns AND key = $row.key; \
				 };",
			)
			.bind(("ns", ns.to_string()))
			.bind(("rows", chunk.to_vec()))
			.await?
			.check()?;
		}
		delete_keys(db, ns, &self.delete).await
	}
}

/// Every stored row of partition `ns`, as key → `val` with nulls stripped.
async fn load_partition(db: &Surreal<Any>, ns: &str) -> Result<BTreeMap<String, Value>> {
	let mut resp = db
		.query("SELECT key, val FROM __entity WHERE ns = $ns;")
		.bind(("ns", ns.to_string()))
		.await?;
	let rows: Vec<Value> = resp.take(0)?;
	Ok(rows
		.into_iter()
		.filter_map(|row| {
			let key = row.get("key")?.as_str()?.to_string();
			let val = row.get("val").map(strip_nulls).unwrap_or(Value::Null);
			Some((key, val))
		})
		.collect())
}

/// Delete `keys` from partition `ns`, one bounded transaction per chunk.
async fn delete_keys(db: &Surreal<Any>, ns: &str, keys: &[String]) -> Result<()> {
	for chunk in keys.chunks(ENTITY_WRITE_CHUNK) {
		db.query("DELETE __entity WHERE ns = $ns AND key INSIDE $keys;")
			.bind(("ns", ns.to_string()))
			.bind(("keys", chunk.to_vec()))
			.await?
			.check()?;
	}
	Ok(())
}

/// `val` with null members dropped, recursively.
///
/// An absent `active_rollout_id` is written as a null, and whether it reads back
/// as null or as missing depends on the release that wrote it. Comparing with
/// nulls stripped keeps an unchanged row from looking changed on every run.
fn strip_nulls(val: &Value) -> Value {
	match val {
		Value::Object(map) => Value::Object(
			map.iter()
				.filter(|(_, v)| !v.is_null())
				.map(|(k, v)| (k.clone(), strip_nulls(v)))
				.collect(),
		),
		Value::Array(items) => Value::Array(items.iter().map(strip_nulls).collect()),
		other => other.clone(),
	}
}

/// Whether `err` is SurrealDB reporting a transaction conflict that can be retried.
fn is_retryable_conflict(err: &anyhow::Error) -> bool {
	err.chain().any(|cause| {
		if let Some(err) = cause.downcast_ref::<surrealdb::Error>()
			&& matches!(err.query_details(), Some(surrealdb_types::QueryError::TransactionConflict))
		{
			return true;
		}
		// A conflict raised inside a statement can reach the client as a plain
		// message rather than as the structured kind.
		let message = cause.to_string().to_ascii_lowercase();
		message.contains("transaction conflict") || message.contains("can be retried")
	})
}

/// How many times a small bookkeeping read or write runs before a conflict is
/// returned as an error.
const CONFLICT_ATTEMPTS: u32 = 6;

/// The wait after the first conflict. Each later one doubles, so the five waits
/// between six attempts add up to about six seconds, plus jitter.
const CONFLICT_BACKOFF: Duration = Duration::from_millis(200);

/// How long to wait after the `attempt`th conflict.
///
/// Up to half as long again at random, so two runs that conflicted with each
/// other do not retry in step and conflict again.
fn conflict_backoff(attempt: u32) -> Duration {
	let base = CONFLICT_BACKOFF * 2u32.saturating_pow(attempt.saturating_sub(1));
	let spread = f64::from(surrealdb_types::uuid::Uuid::new_v4().as_bytes()[0]) / 510.0;
	base.mul_f64(1.0 + spread)
}

/// Run `op`, and run it again while it fails with a retryable transaction
/// conflict, up to [`CONFLICT_ATTEMPTS`] times in all.
///
/// For the rollout's small bookkeeping: the lock, the status and the step log.
/// On a distributed store these single-row writes conflict often enough that a
/// rollout whose steps all ran could still fail on them, and a failed release
/// left the lock behind for the next run to trip over. Every operation passed in
/// must be safe to repeat, including after an attempt that committed but reported
/// a conflict.
pub(crate) async fn retry_conflicts<T, F, Fut>(what: &str, mut op: F) -> Result<T>
where
	F: FnMut() -> Fut,
	Fut: Future<Output = Result<T>>,
{
	let mut attempt = 1;
	loop {
		match op().await {
			Err(err) if attempt < CONFLICT_ATTEMPTS && is_retryable_conflict(&err) => {
				log::warn!(
					"{what}: transaction conflict on attempt {attempt}/{CONFLICT_ATTEMPTS}, \
					 retrying: {err:#}"
				);
				tokio::time::sleep(conflict_backoff(attempt)).await;
				attempt += 1;
			}
			result => return result,
		}
	}
}

/// The `__entity` rows for `entities`, keyed `kind:scope:name`.
fn entity_rows(
	entities: &[CatalogEntity],
	active_rollout_id: Option<&str>,
	state: &str,
) -> BTreeMap<String, Value> {
	entities
		.iter()
		.map(|e| {
			(
				entity_key_string(&e.kind, e.scope.as_deref(), &e.name),
				serde_json::json!({
					"source_path": e.source_path,
					"statement_hash": e.statement_hash,
					"file_hash": e.file_hash,
					"active_rollout_id": active_rollout_id,
					"state": state,
				}),
			)
		})
		.collect()
}

fn entity_keys_payload(entities: &[EntityKey]) -> Vec<String> {
	entities.iter().map(|e| entity_key_string(&e.kind, e.scope.as_deref(), &e.name)).collect()
}

pub(crate) async fn upsert_managed_entities(
	db: &Surreal<Any>,
	module: &Module,
	entities: &[CatalogEntity],
	active_rollout_id: Option<&str>,
	state: &str,
) -> Result<()> {
	if entities.is_empty() {
		return Ok(());
	}
	write_partition(
		db,
		&module.partition(Partition::Schema),
		&entity_rows(entities, active_rollout_id, state),
		PartitionWrite::Merge,
	)
	.await
}

fn entity_key_string(kind: &EntityKind, scope: Option<&str>, name: &str) -> String {
	format!("{}:{}:{}", kind, scope.unwrap_or(""), name)
}

pub(crate) async fn delete_managed_entities(
	db: &Surreal<Any>,
	module: &Module,
	entities: &[EntityKey],
) -> Result<()> {
	delete_keys(db, &module.partition(Partition::Schema), &entity_keys_payload(entities)).await
}

pub(crate) async fn replace_managed_entities(
	db: &Surreal<Any>,
	module: &Module,
	entities: &[CatalogEntity],
	active_rollout_id: Option<&str>,
	state: &str,
) -> Result<()> {
	// Scoped to this module's partition: unscoped, this wiped every module's
	// catalog, not just the one being rolled out.
	write_partition(
		db,
		&module.partition(Partition::Schema),
		&entity_rows(entities, active_rollout_id, state),
		PartitionWrite::Replace,
	)
	.await
}

pub(crate) async fn replace_sync_hashes(
	db: &Surreal<Any>,
	module: &Module,
	files: &[SchemaFile],
) -> Result<()> {
	let rows = files
		.iter()
		.map(|file| (file.path.clone(), serde_json::json!({ "hash": file.hash })))
		.collect();
	// Scoped to this module's partition: unscoped, this wiped every module's
	// file hashes.
	write_partition(db, &module.partition(Partition::Sync), &rows, PartitionWrite::Replace).await
}

pub(crate) async fn delete_sync_hashes(
	db: &Surreal<Any>,
	module: &Module,
	paths: &[String],
) -> Result<()> {
	delete_keys(db, &module.partition(Partition::Sync), paths).await
}

fn build_rollout_spec(
	rollout_id: &str,
	name: &str,
	files: &[SchemaFile],
	file_diff: &FileDiff,
	catalog_diff: &CatalogDiff,
	old_schema: &crate::schema_state::SchemaSnapshot,
	new_schema: &crate::schema_state::SchemaSnapshot,
) -> Result<RolloutSpec> {
	let changed = changed_files(files, file_diff);
	let mut steps = Vec::new();
	if !changed.is_empty() {
		steps.push(RolloutStep::apply_files(
			"apply_expand_schema",
			RolloutPhase::Start,
			changed.into_iter().map(|file| FrozenFile {
				path: file.path.clone(),
				hash: file.hash.clone(),
			}),
		));
	}

	let added_entities: Vec<EntityKey> =
		catalog_diff.added.iter().map(CatalogEntity::key).collect();
	if !added_entities.is_empty() {
		steps.push(RolloutStep::remove_entities(
			"rollback_expand_schema",
			RolloutPhase::Rollback,
			added_entities,
		));
	}

	// A modified entity cannot be undone by removing it -- it existed before. The
	// rollback re-applies whatever definition `start` captured from the live
	// database. Some kinds cannot be restored that way; they are left out, and
	// planning says so.
	for change in &catalog_diff.modified {
		if !restorable_kind(&change.new.kind) {
			log::warn!(
				"{} changed, and `rollout rollback` will not restore its previous definition: {}",
				describe_entity(&change.new),
				match change.new.kind {
					EntityKind::Sequence => {
						"sequences are applied with IF NOT EXISTS, so the change does not reach a \
						 database where the sequence already exists. To reposition one, add a \
						 run_sql step"
					}
					EntityKind::Model => {
						"SurrealQL has no DEFINE MODEL statement, so there is no definition to \
						 re-apply. Re-import the previous version with `surreal ml import`"
					}
					_ =>
						"SurrealDB redacts its secrets in INFO output, so there is nothing safe to restore",
				}
			);
		}
	}
	// A field migrated in place is not undone by its old definition: the
	// records no longer fit it. Its rollback is a reverse migration, which only
	// the author can write.
	let migrated: BTreeSet<EntityKey> =
		catalog_diff.migrated.iter().map(CatalogEntity::key).collect();
	let modified_entities: Vec<EntityKey> = catalog_diff
		.modified
		.iter()
		.map(|change| change.new.key())
		.filter(|key| restorable_kind(&key.kind) && !migrated.contains(key))
		.collect();
	if !modified_entities.is_empty() {
		steps.push(RolloutStep::restore_definitions(
			"rollback_modified_schema",
			RolloutPhase::Rollback,
			modified_entities,
		));
	}
	for entity in catalog_diff.migrated.iter().filter(|e| e.kind == EntityKind::Field) {
		let (Some(table), Some(name)) = (&entity.scope, &entity.migration) else {
			continue;
		};
		log::warn!(
			"{} is migrated in place by `{name}`: records read as converted from the moment \
			 `rollout start` applies it, so code still reading the old shape sees the new values. \
			 For a change without downtime, add a new field, backfill it, and remove the old one \
			 in a later rollout. The rollback step written for it needs its `using` filled in, or \
			 deleting to make the rollout irreversible",
			describe_entity(entity)
		);
		steps.push(migrations::revert_step(table, &entity.name, name));
	}

	// The tables a changed file migrates. Waiting for their rewrite before the
	// contract phase removes anything keeps the two apart.
	let mut migrating = BTreeSet::new();
	for file in changed_files(files, file_diff) {
		for (_, migration) in crate::migrate::find_all(&file.sql)? {
			let new = match migration.field() {
				Some(field) => catalog_diff.migrated.iter().chain(&catalog_diff.added).any(|e| {
					e.kind == EntityKind::Field
						&& crate::migrate::unquote(&e.name) == crate::migrate::unquote(field)
						&& e.scope.as_deref().map(crate::migrate::unquote).as_deref()
							== Some(migration.table.as_str())
						&& e.migration.as_deref() == Some(migration.name.as_str())
				}),
				None => true,
			};
			if new {
				migrating.insert(migration.table);
			}
		}
	}
	if !migrating.is_empty() {
		steps.push(RolloutStep::await_migrations(
			"await_migrations",
			RolloutPhase::Complete,
			migrating,
		));
	}

	let removed_entities: Vec<EntityKey> =
		catalog_diff.removed.iter().map(CatalogEntity::key).collect();
	if !removed_entities.is_empty() {
		steps.push(RolloutStep::remove_entities(
			"remove_legacy_entities",
			RolloutPhase::Complete,
			removed_entities,
		));
	}

	Ok(RolloutSpec {
		id: rollout_id.to_string(),
		module: default_module_name(),
		name: name.to_string(),
		source_schema_hash: hash_schema_snapshot(old_schema)?,
		target_schema_hash: hash_schema_snapshot(new_schema)?,
		compatibility: RolloutCompatibility::Phased,
		renames: Vec::new(),
		steps,
	})
}

/// Whether a rollback can restore this kind of entity from its captured `INFO`
/// definition. See `unrestorable` for why sequences, users, access methods and
/// models cannot.
fn restorable_kind(kind: &EntityKind) -> bool {
	!matches!(
		kind,
		EntityKind::Sequence | EntityKind::User | EntityKind::Access | EntityKind::Model
	)
}

/// A human-readable, scope-qualified name for a catalog entity.
///
/// The refusal used to print `field:email`, which is ambiguous the moment two
/// tables have an `email` field. Qualify it and name the file it came from.
fn describe_entity(entity: &CatalogEntity) -> String {
	let name = match &entity.scope {
		Some(scope) => format!("{}:{}.{}", entity.kind, scope, entity.name),
		None => format!("{}:{}", entity.kind, entity.name),
	};
	if entity.source_path.is_empty() {
		name
	} else {
		format!("{name} ({})", entity.source_path)
	}
}

fn validate_autoplan(
	diff: &CatalogDiff,
	allow_modified: bool,
	overwrite_sequences: &BTreeSet<String>,
	renamed: &BTreeSet<EntityKey>,
) -> Result<()> {
	// A changed sequence without OVERWRITE is applied with IF NOT EXISTS, which
	// leaves an existing one alone, so there is nothing for a rollback to undo
	// and no reason to ask for the opt-in. One that says OVERWRITE does reset the
	// counter, so it stays gated.
	// A change that says what its records become, with MIGRATE EXISTING ROWS,
	// gets a reverse migration step for its rollback instead.
	let gated: Vec<&CatalogChange> = diff
		.modified
		.iter()
		.filter(|change| {
			change.new.kind != EntityKind::Sequence
				|| overwrite_sequences.contains(&change.new.name)
		})
		.filter(|change| !diff.migrated.iter().any(|m| m.key() == change.new.key()))
		.collect();
	if !gated.is_empty() && !allow_modified {
		let names = gated
			.iter()
			.map(|change| describe_entity(&change.new))
			.collect::<Vec<_>>()
			.join("\n  - ");
		bail!(
			"rollout plan found {} modified entit{} and will not plan {} automatically \
			 without --allow-modified:\n  - {}\n\n\
			 Applying the change is safe (it re-applies the file with DEFINE ... OVERWRITE). \
			 The reason for the opt-in is rollback: undoing a modification means restoring \
			 the previous definition, which reverses the schema but not any data effect it \
			 had. That is a clean undo for ASSERT, PERMISSIONS and COMMENT changes, and only \
			 a partial one for TYPE, VALUE or DEFAULT changes. On SurrealDB 4.0 at \
			 compatibility level 4, a TYPE change on a table with records is refused unless the \
			 DEFINE FIELD says what they become, with MIGRATE EXISTING ROWS; one that does is \
			 planned with a reverse migration for its rollback.\n\n\
			 Re-run with --allow-modified once you are satisfied that is the right undo, or \
			 author a manual manifest.",
			gated.len(),
			if gated.len() == 1 {
				"y"
			} else {
				"ies"
			},
			if gated.len() == 1 {
				"it"
			} else {
				"them"
			},
			names
		);
	}

	// An add and a remove of the same kind in the same scope cannot be told apart
	// from a rename without heuristics, and a misread rename plans as a drop of the
	// original, so this stays refused. The one exception is a pair `renames::find`
	// proved: two fields whose definitions differ only in the name, and nothing
	// else they could pair with. Those are planned with a copy the author has to
	// confirm.
	//
	// It is deliberately NOT gated on --allow-modified. That flag is about changing
	// an entity that stays in place; this is about one that may be disappearing.
	// Tables, functions, params, analyzers and users all carry `scope: None`, so
	// treating an unnamed scope as "not a collision" would switch the guard off for
	// exactly the entity kinds whose removal destroys data.
	let unpaired = |entities: &[CatalogEntity]| -> Vec<CatalogEntity> {
		entities.iter().filter(|entity| !renamed.contains(&entity.key())).cloned().collect()
	};
	let removed = unpaired(&diff.removed);
	let added = unpaired(&diff.added);
	let removed_by_scope: BTreeSet<(EntityKind, Option<String>)> =
		removed.iter().map(|entity| (entity.kind.clone(), entity.scope.clone())).collect();
	let added_by_scope: BTreeSet<(EntityKind, Option<String>)> =
		added.iter().map(|entity| (entity.kind.clone(), entity.scope.clone())).collect();

	let colliding: Vec<&(EntityKind, Option<String>)> =
		removed_by_scope.intersection(&added_by_scope).collect();

	if !colliding.is_empty() {
		let detail = colliding
			.iter()
			.map(|(kind, scope)| {
				let scope_name = scope.as_deref().unwrap_or("<database>");
				let added: Vec<&str> = added
					.iter()
					.filter(|e| &e.kind == kind && &e.scope == scope)
					.map(|e| e.name.as_str())
					.collect();
				let removed: Vec<&str> = removed
					.iter()
					.filter(|e| &e.kind == kind && &e.scope == scope)
					.map(|e| e.name.as_str())
					.collect();
				format!(
					"{kind} on {scope_name}: added [{}], removed [{}]",
					added.join(", "),
					removed.join(", ")
				)
			})
			.collect::<Vec<_>>()
			.join("\n  - ");
		bail!(
			"rollout plan sees additions and removals of the same kind in one scope, which it \
			 cannot tell apart from a rename:\n  - {detail}\n\n\
			 `rollout plan` proposes a field rename only when the two definitions are the same \
			 apart from the name and no other pairing is possible. Otherwise, if that is a \
			 rename, planning it automatically would drop the original and its data rather \
			 than move it, so author a manual manifest with an explicit backfill between the \
			 add and the remove. MIGRATE EXISTING ROWS cannot do that backfill: \
			 its USING reads only the field's own `$value`, so copy the values with an UPDATE \
			 in a run_sql step. At compatibility level 4, removing the old field also deletes \
			 its values, so keep the remove in the complete phase. If the changes are genuinely unrelated, splitting \
			 them across two rollouts is the safest way to say so."
		);
	}

	Ok(())
}

fn changed_files<'a>(files: &'a [SchemaFile], diff: &FileDiff) -> Vec<&'a SchemaFile> {
	let changed: BTreeSet<&str> =
		diff.added.iter().chain(diff.modified.iter()).map(String::as_str).collect();
	let mut out: Vec<&SchemaFile> =
		files.iter().filter(|file| changed.contains(file.path.as_str())).collect();
	out.sort_by(|a, b| a.path.cmp(&b.path));
	out
}

/// Check that the catalog a frozen rollout will record, worked out from its
/// frozen files and remove steps on top of the old catalog, is the catalog this
/// plan computed from the whole schema folder.
///
/// They can only disagree for entities in files the rollout does not change. If
/// such an entity is also defined in a file it does change, the two answers are
/// a genuine ambiguity, and the plan stops. Otherwise the snapshot was out of
/// step with the schema (a hand-merged snapshot, or one an older SurrealKit
/// hashed differently), which this rollout does not make worse, so it warns.
fn check_plan_delta(
	spec: &RolloutSpec,
	files: &[SchemaFile],
	old_catalog: &CatalogSnapshot,
	new_catalog: &CatalogSnapshot,
) -> Result<()> {
	let frozen: BTreeSet<&str> = spec.file_refs().map(FileRef::path).collect();
	let changed: Vec<SchemaFile> =
		files.iter().filter(|file| frozen.contains(file.path.as_str())).cloned().collect();
	let resolved: BTreeMap<EntityKey, CatalogEntity> = TargetCatalog::delta(spec, &changed)?
		.resolve(&old_catalog.entities)
		.into_iter()
		.map(|entity| (entity.key(), entity))
		.collect();
	let expected = crate::schema_state::catalog_snapshot_to_map(new_catalog);

	let keys: BTreeSet<&EntityKey> = resolved.keys().chain(expected.keys()).collect();
	let differing: Vec<&EntityKey> =
		keys.into_iter().filter(|key| resolved.get(*key) != expected.get(*key)).collect();
	if differing.is_empty() {
		return Ok(());
	}

	let mut defined_in: BTreeMap<EntityKey, BTreeSet<&str>> = BTreeMap::new();
	for entity in &new_catalog.entities {
		defined_in.entry(entity.key()).or_default().insert(entity.source_path.as_str());
	}
	let describe = |key: &EntityKey| {
		let name = entity_key_string(&key.kind, key.scope.as_deref(), &key.name);
		match defined_in.get(key) {
			Some(paths) => {
				format!("{name} ({})", paths.iter().copied().collect::<Vec<_>>().join(", "))
			}
			None => name,
		}
	};
	let ambiguous: Vec<String> = differing
		.iter()
		.filter(|key| defined_in.get(**key).is_some_and(|paths| paths.len() > 1))
		.map(|key| describe(key))
		.collect();
	if !ambiguous.is_empty() {
		bail!(
			"these entities are defined in more than one schema file, so a rollout that freezes only \
			 the changed files cannot say which definition wins:\n  - {}\nDefine each entity in one \
			 file, then plan again.",
			ambiguous.join("\n  - ")
		);
	}
	log::warn!(
		"the catalog snapshot disagrees with the schema files about entities this rollout does not \
		 change; they keep their recorded state:\n  - {}",
		differing.iter().map(|key| describe(key)).collect::<Vec<_>>().join("\n  - ")
	);
	Ok(())
}

/// Wrap a spec defined in code. The checksum is of `spec` exactly as the caller
/// built it, so `start`, `complete` and `rollback` agree on it whatever path
/// canonicalisation later does to the copy they execute.
fn make_loaded_spec(spec: &RolloutSpec, folder: Option<&str>) -> LoadedRolloutSpec {
	let checksum = sha256_hex(toml::to_string_pretty(spec).unwrap_or_default().as_bytes());
	LoadedRolloutSpec {
		path: PathBuf::from(format!("embedded:{}", spec.id)),
		checksum,
		spec: spec.clone(),
		frozen_root: folder.map(|folder| rollouts_dir(folder).join(&spec.id)),
	}
}

fn embedded_to_schema_files(files: &[crate::sync::EmbeddedSchemaFile]) -> Vec<SchemaFile> {
	files
		.iter()
		.map(|f| SchemaFile {
			path: f.path.to_string(),
			sql: f.sql.to_string(),
			hash: sha256_hex(f.sql.as_bytes()),
		})
		.collect()
}

fn load_rollout_spec(path: PathBuf) -> Result<LoadedRolloutSpec> {
	let raw = fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
	let spec: RolloutSpec =
		toml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;
	// Before `frozen_root` is built from it: a manifest is a file anyone can edit,
	// and its id is about to become a directory.
	validate_rollout_id(&spec.id).with_context(|| format!("checking {}", path.display()))?;
	let frozen_root = path.parent().map(|dir| dir.join(&spec.id));
	Ok(LoadedRolloutSpec {
		path,
		checksum: sha256_hex(raw.as_bytes()),
		spec,
		frozen_root,
	})
}

/// Find a manifest by path or id.
///
/// Only files match. Since 1.0.0-beta.6 each manifest has a directory of frozen
/// files beside it with the same name as its id, and matching that directory
/// failed `rollout start <id>` with "Is a directory".
fn resolve_rollout_path(folder: &str, selector: Option<&str>) -> Result<PathBuf> {
	let selector = selector.ok_or_else(|| anyhow!("rollout id or path is required"))?;
	let rd = rollouts_dir(folder);
	let candidates =
		[PathBuf::from(selector), rd.join(selector), rd.join(format!("{selector}.toml"))];
	if let Some(found) = candidates.iter().find(|path| path.is_file()) {
		return Ok(found.clone());
	}
	bail!("unable to find rollout '{}'", selector)
}

/// A rollout id has to be a single plain name.
///
/// The id names the rollout's own directory, `rollouts/<id>/`, which frozen
/// starts read SQL from, `plan` and `freeze` write, and `discard` deletes with
/// `remove_dir_all`. Unchecked, a manifest with `id = "../../src"` turned
/// `rollout discard` into a recursive delete of the project's `src/`. The ids
/// `plan` writes are `<timestamp>__<slug>`, and `slugify` keeps only `[a-z0-9_]`,
/// so this never rejects one SurrealKit wrote itself.
fn validate_rollout_id(id: &str) -> Result<()> {
	if id.trim().is_empty() {
		bail!("rollout id is required");
	}
	let mut components = Path::new(id).components();
	let plain = matches!(
		(components.next(), components.next()),
		(Some(std::path::Component::Normal(_)), None)
	) && !id.contains(['/', '\\']);
	if !plain {
		bail!(
			"rollout id {id:?} is not a plain name. The id names the rollout's directory under \
			 rollouts/, so it cannot contain a path separator or be \".\" or \"..\". Ids that \
			 `rollout plan` writes look like 20261001042758__add_notes."
		);
	}
	Ok(())
}

fn validate_rollout_spec(spec: &RolloutSpec) -> Result<()> {
	validate_rollout_id(&spec.id)?;
	// Half frozen is never right: the frozen half can run anywhere, the rest only
	// against the schema it was planned from, and nothing could say which applies.
	if spec.has_frozen_files() && !spec.is_frozen() {
		bail!(
			"rollout '{}' mixes frozen files with plain paths in its apply_files steps. Freeze the \
			 whole manifest with `surrealkit rollout freeze {}`, or list only paths.",
			spec.id,
			spec.id
		);
	}
	if spec.name.trim().is_empty() {
		bail!("rollout name is required");
	}

	let mut step_ids = BTreeSet::new();
	for step in &spec.steps {
		if !step_ids.insert(step.id.clone()) {
			bail!("duplicate rollout step id '{}'", step.id);
		}
		// The type system guarantees each action carries the right shape (e.g.
		// assert_sql always has both sql and expect). We only check for empty
		// payloads that compile but make no sense at runtime.
		match &step.action {
			RolloutAction::ApplySchema {
				sql,
			} => {
				if sql.trim().is_empty() {
					bail!("apply_schema step '{}' requires non-empty sql", step.id);
				}
			}
			RolloutAction::ApplyFiles {
				files,
			} => {
				if files.is_empty() {
					bail!("apply_files step '{}' requires at least one file", step.id);
				}
				let mut seen = BTreeSet::new();
				for file in files {
					if !seen.insert(file.path()) {
						bail!("apply_files step '{}' lists {} twice", step.id, file.path());
					}
					if let FileRef::Frozen(frozen) = file {
						frozen::validate_frozen_entry(&step.id, frozen)?;
					}
				}
			}
			RolloutAction::RunSql {
				sql,
			} => {
				if sql.trim().is_empty() {
					bail!("run_sql step '{}' requires non-empty sql", step.id);
				}
			}
			RolloutAction::AssertSql {
				sql,
				expect,
			} => {
				if sql.trim().is_empty() {
					bail!("assert_sql step '{}' requires non-empty sql", step.id);
				}
				if expect.trim().is_empty() {
					bail!("assert_sql step '{}' requires a non-empty expect", step.id);
				}
			}
			RolloutAction::RemoveEntities {
				entities,
			} => {
				if entities.is_empty() {
					bail!("remove_entities step '{}' requires entities", step.id);
				}
			}
			RolloutAction::RestoreDefinitions {
				entities,
			} => {
				if entities.is_empty() {
					bail!("restore_definitions step '{}' requires entities", step.id);
				}
			}
			RolloutAction::RevertMigration {
				table,
				field,
				name,
				..
			} => {
				if step.phase != RolloutPhase::Rollback {
					bail!("revert_migration step '{}' belongs in the rollback phase", step.id);
				}
				if table.trim().is_empty() || field.trim().is_empty() || name.trim().is_empty() {
					bail!(
						"revert_migration step '{}' requires a table, a field and a name",
						step.id
					);
				}
			}
			RolloutAction::AwaitMigrations {
				tables,
				..
			} => {
				if tables.is_empty() {
					bail!("await_migrations step '{}' requires tables", step.id);
				}
			}
		}
	}
	Ok(())
}

/// How often to report that a long step is still running.
///
/// Without this a step that legitimately takes minutes -- an index build over a
/// large table -- is indistinguishable from the unbounded hang that issue #55
/// reported, because nothing is printed between steps.
const STEP_HEARTBEAT: Duration = Duration::from_secs(15);

async fn execute_phase(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	phase: RolloutPhase,
	ctx: &StepContext<'_>,
) -> Result<()> {
	let planned: Vec<&RolloutStep> =
		rollout.spec.steps.iter().filter(|step| step.phase == phase).collect();
	let total = planned.len();

	for (index, step) in planned.into_iter().enumerate() {
		if step_already_completed(db, &rollout.spec.id, &step.id).await? {
			log::log!(
				ctx.progress(),
				"step {}/{} '{}' ({}) already completed; skipping",
				index + 1,
				total,
				step.id,
				step.action.kind_str()
			);
			continue;
		}

		log::log!(
			ctx.progress(),
			"step {}/{} '{}' ({}, phase {}) starting",
			index + 1,
			total,
			step.id,
			step.action.kind_str(),
			phase.as_str()
		);
		record_step_start(db, &rollout.spec.id, step).await?;

		let started = Instant::now();
		let result = with_heartbeat(&step.id, execute_step(db, rollout, step, ctx)).await;
		match result {
			Ok(()) => {
				log::log!(
					ctx.progress(),
					"step {}/{} '{}' completed in {}ms",
					index + 1,
					total,
					step.id,
					started.elapsed().as_millis()
				);
				record_step_complete(db, &rollout.spec.id, step).await?
			}
			Err(err) => {
				record_step_failure(db, &rollout.spec.id, step, &format!("{err:#}")).await?;
				return Err(err);
			}
		}
	}
	Ok(())
}

/// Run `future`, logging every [`STEP_HEARTBEAT`] that it is still going.
async fn with_heartbeat<T>(step_id: &str, future: impl Future<Output = T>) -> T {
	let started = Instant::now();
	tokio::pin!(future);
	let mut ticker = tokio::time::interval(STEP_HEARTBEAT);
	ticker.tick().await; // the first tick completes immediately
	loop {
		tokio::select! {
			out = &mut future => return out,
			_ = ticker.tick() => log::info!(
				"  step '{}' still running ({}s)",
				step_id,
				started.elapsed().as_secs()
			),
		}
	}
}

/// Resolve an `apply_files` step's path against the project folder.
///
/// Paths are canonicalised when the manifest is loaded, so this is a plain join.
/// It deliberately does not search: a path that did not canonicalise is one this
/// project has no file for, and guessing at it risks applying a different file's
/// DDL under the name of the one that is missing.
fn resolve_step_file(folder: Option<&str>, recorded: &str) -> Result<PathBuf> {
	if let Some(folder) = folder {
		let joined = Path::new(folder).join(recorded);
		if joined.is_file() {
			return Ok(joined);
		}
		bail!(
			"apply_files step references {recorded:?}, which was not found at {}. If this \
			 manifest was planned against a different schema, re-run `surrealkit rollout plan`.",
			joined.display()
		);
	}

	let as_recorded = PathBuf::from(recorded);
	if as_recorded.is_file() {
		return Ok(as_recorded);
	}
	bail!(
		"apply_files step references {recorded:?}, which was not found. Code-driven rollouts \
		 read no files; use `RolloutAction::ApplySchema` with inline SQL instead."
	)
}

/// Read the live `DEFINE` text for `entities` straight from the database.
///
/// A catalog snapshot stores only a `statement_hash`, so the previous definition
/// of a modified entity exists nowhere on disk. `INFO FOR DB` and
/// `INFO FOR TABLE` return `name -> "DEFINE ..."` maps verbatim, which makes the
/// database itself the source of truth for what a rollback should restore.
pub(crate) async fn capture_definitions(
	db: &Surreal<Any>,
	entities: &[EntityKey],
) -> Result<BTreeMap<String, String>> {
	if entities.is_empty() {
		return Ok(BTreeMap::new());
	}

	let db_info = info_json(db, "INFO FOR DB;", None).await?;
	// One `INFO FOR TABLE` per distinct table, not per entity. The catalog keeps
	// a scope as written, so `` `foo--bar` `` arrives quoted; wrapping that in
	// backticks again asked for a table that does not exist. Binding the bare
	// name leaves the quoting to SurrealDB.
	let tables: BTreeSet<String> =
		entities.iter().filter_map(table_scope).map(unquote_ident).collect();
	let mut table_info = BTreeMap::new();
	for table in tables {
		let info = info_json(db, "INFO FOR TABLE $table;", Some(&table)).await?;
		table_info.insert(table, info);
	}

	let mut out = BTreeMap::new();
	for entity in entities {
		let Some(sections) = info_sections(&entity.kind) else {
			continue;
		};
		let source = match table_scope(entity) {
			Some(table) => table_info.get(&unquote_ident(table)),
			None => Some(&db_info),
		};
		let definition = source
			.and_then(|info| sections.iter().find_map(|section| info.get(section)))
			.and_then(Value::as_object)
			.and_then(|listed| info_entry(listed, &entity.kind, &entity.name));
		if let Some(definition) = definition {
			out.insert(
				entity_key_string(&entity.kind, entity.scope.as_deref(), &entity.name),
				reapplicable(&entity.kind, definition),
			);
		}
	}
	Ok(out)
}

/// The `INFO` sections that list entities of this kind, in the order to try them, if a rollback
/// can restore them from there. Fields, indexes and events are in `INFO FOR TABLE`, everything
/// else in `INFO FOR DB`. SurrealDB 4.0 lists modules as `extensions`.
fn info_sections(kind: &EntityKind) -> Option<&'static [&'static str]> {
	Some(match kind {
		EntityKind::Table => &["tables"],
		EntityKind::Function => &["functions"],
		EntityKind::Param => &["params"],
		EntityKind::Analyzer => &["analyzers"],
		EntityKind::Access => &["accesses"],
		EntityKind::User => &["users"],
		EntityKind::Api => &["apis"],
		EntityKind::Bucket => &["buckets"],
		EntityKind::Config => &["configs"],
		EntityKind::Module => &["modules", "extensions"],
		EntityKind::Field => &["fields"],
		EntityKind::Index => &["indexes"],
		EntityKind::Event => &["events"],
		EntityKind::Type => &["types"],
		// `INFO FOR DB` lists models and sequences too, but what it lists for them
		// cannot be re-applied (see `unrestorable`). An unknown kind has no section.
		EntityKind::Model | EntityKind::Sequence | EntityKind::Other(_) => return None,
	})
}

/// The table an entity is defined on, for the kinds `INFO FOR TABLE` lists.
fn table_scope(entity: &EntityKey) -> Option<&str> {
	match entity.kind {
		EntityKind::Field | EntityKind::Index | EntityKind::Event => entity.scope.as_deref(),
		_ => None,
	}
}

/// Find an entity's definition in its `INFO` section.
///
/// The catalog records a name the way the schema file spells it, but `INFO`
/// keys each kind its own way. On SurrealDB 3.2.4, 3.3.0 and 4.0.0 alike:
///
/// - most kinds drop the quotes, so `` `odd-bucket` `` is listed as `odd-bucket`;
/// - functions and params drop their sigil too: `fn::greet` is `greet`, `$env` is `env`;
/// - fields keep SurrealQL's own quoting, which is backticks, so `⟨last-name⟩`
///   is listed as `` `last-name` ``;
/// - an API is listed by its path, without the string quotes and without a
///   trailing `/`, so `"/health/"` is `/health`;
/// - a config is listed by its type as SurrealDB spells it, so `GRAPHQL` is `GraphQL`;
/// - a module is listed as `mod::<name>`, which is how the catalog records it. SurrealDB 4.0
///   lists it as `ext::<name>`.
fn info_entry<'a>(
	listed: &'a serde_json::Map<String, Value>,
	kind: &EntityKind,
	name: &str,
) -> Option<&'a str> {
	let get = |key: &str| listed.get(key).and_then(Value::as_str);
	if let Some(definition) = get(name) {
		return Some(definition);
	}
	match kind {
		EntityKind::Api => {
			let path = unquote_string(name);
			get(&path).or_else(|| get(path.trim_end_matches('/')))
		}
		EntityKind::Config => {
			let config = unquote_ident(name);
			listed.iter().find(|(key, _)| key.eq_ignore_ascii_case(&config))?.1.as_str()
		}
		EntityKind::Module => get(&unquote_ident(name))
			.or_else(|| get(&format!("ext::{}", unquote_ident(name.strip_prefix("mod::")?)))),
		EntityKind::Function => get(&unquote_ident(name.strip_prefix("fn::").unwrap_or(name))),
		EntityKind::Param => get(&unquote_ident(name.strip_prefix('$').unwrap_or(name))),
		EntityKind::Field => {
			let bare = unquote_ident(name);
			get(&quote_ident(&bare)).or_else(|| get(&bare))
		}
		_ => get(&unquote_ident(name)),
	}
}

/// The captured text as a statement a rollback can run. `INFO` lists a config
/// as `GRAPHQL TABLES AUTO ...`, without the `DEFINE CONFIG` that makes it one.
fn reapplicable(kind: &EntityKind, definition: &str) -> String {
	let is_define =
		definition.trim_start().get(..6).is_some_and(|word| word.eq_ignore_ascii_case("DEFINE"));
	match kind {
		EntityKind::Config if !is_define => format!("DEFINE CONFIG {definition}"),
		_ => definition.to_string(),
	}
}

/// An identifier without the backticks or `⟨⟩` it was written with.
pub(crate) fn unquote_ident(ident: &str) -> String {
	let quoted = ident
		.strip_prefix('`')
		.and_then(|inner| inner.strip_suffix('`'))
		.or_else(|| ident.strip_prefix('⟨').and_then(|inner| inner.strip_suffix('⟩')));
	quoted.map_or_else(|| ident.to_string(), unescape)
}

/// A string literal's contents, such as an API path written as `"/users/:id"`.
fn unquote_string(literal: &str) -> String {
	let quoted = literal
		.strip_prefix('"')
		.and_then(|inner| inner.strip_suffix('"'))
		.or_else(|| literal.strip_prefix('\'').and_then(|inner| inner.strip_suffix('\'')));
	quoted.map_or_else(|| literal.to_string(), unescape)
}

/// Drop the backslash from each escape. Quotes, brackets and backslashes are
/// the only escapes a name realistically carries.
fn unescape(quoted: &str) -> String {
	let mut out = String::with_capacity(quoted.len());
	let mut chars = quoted.chars();
	while let Some(c) = chars.next() {
		match c {
			'\\' => out.extend(chars.next()),
			c => out.push(c),
		}
	}
	out
}

/// `ident` in backticks, the way SurrealDB prints a name that needs quoting.
/// `ident` as written when it is a plain name, in backticks otherwise.
pub(crate) fn quote_ident_if_needed(ident: &str) -> String {
	if !ident.is_empty()
		&& !ident.starts_with(|c: char| c.is_ascii_digit())
		&& ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
	{
		ident.to_string()
	} else {
		quote_ident(ident)
	}
}

pub(crate) fn quote_ident(ident: &str) -> String {
	format!("`{}`", ident.replace('\\', "\\\\").replace('`', "\\`"))
}

pub(crate) async fn info_json(db: &Surreal<Any>, sql: &str, table: Option<&str>) -> Result<Value> {
	let mut query = db.query(sql);
	if let Some(table) = table {
		query = query.bind(("table", table.to_string()));
	}
	let mut response = query.await?.check().with_context(|| match table {
		Some(table) => format!("{sql} (table {table:?})"),
		None => sql.to_string(),
	})?;
	let raw: surrealdb_types::Value = response.take(0)?;
	Ok(Value::from_value(raw).unwrap_or(Value::Null))
}

/// Read back the definitions `start` captured for this rollout.
pub(crate) async fn load_restore_definitions(
	db: &Surreal<Any>,
	rollout_id: &str,
) -> Result<BTreeMap<String, String>> {
	let mut resp = db
		.query("SELECT restore_definitions FROM type::record('__rollout', $id);")
		.bind(("id", rollout_id.to_string()))
		.await?;
	let raw: Option<surrealdb_types::Value> = resp.take(0)?;
	let Some(row) = raw.map(|v| Value::from_value(v).unwrap_or(Value::Null)) else {
		return Ok(BTreeMap::new());
	};
	let Some(map) = row.get("restore_definitions").and_then(|v| v.as_object()) else {
		return Ok(BTreeMap::new());
	};
	Ok(map.iter().filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string()))).collect())
}

async fn execute_step(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	step: &RolloutStep,
	ctx: &StepContext<'_>,
) -> Result<()> {
	let rollout_id = rollout.spec.id.as_str();
	let vars = ctx.vars;
	let run = async |sql: String| -> Result<()> {
		match ctx.query_timeout {
			None => exec_surql(db, &sql).await,
			Some(budget) => match tokio::time::timeout(budget, exec_surql(db, &sql)).await {
				Ok(result) => result,
				Err(_) => bail!(
					"step '{}' exceeded the {}s query budget. Raise it with \
					 --query-timeout-secs / SURREALDB_QUERY_TIMEOUT_SECS, or pass 0 to \
					 wait indefinitely.",
					step.id,
					budget.as_secs()
				),
			},
		}
	};

	// Schema goes through `migrate::apply`, which runs each migration once.
	let apply = async |sql: String, source: &str| -> Result<()> {
		let module = rollout.spec.module()?;
		let guard = crate::migrate::IndexGuard::Rollout {
			rollout_id,
		};
		let applied = crate::migrate::apply(db, &module, &sql, source, &guard);
		match ctx.query_timeout {
			None => applied.await.map(drop),
			Some(budget) => match tokio::time::timeout(budget, applied).await {
				Ok(result) => result.map(drop),
				Err(_) => bail!(
					"step '{}' exceeded the {}s query budget. Raise it with \
					 --query-timeout-secs / SURREALDB_QUERY_TIMEOUT_SECS, or pass 0 to \
					 wait indefinitely.",
					step.id,
					budget.as_secs()
				),
			},
		}
	};
	if matches!(
		step.action,
		RolloutAction::ApplySchema { .. }
			| RolloutAction::ApplyFiles { .. }
			| RolloutAction::RevertMigration { .. }
	) {
		// An earlier attempt may have removed an index for a migration and
		// stopped before defining it again.
		crate::migrate::restore_dropped_indexes(db, rollout_id).await?;
	}

	match &step.action {
		RolloutAction::ApplySchema {
			sql,
		} => {
			let substituted = vars.apply(sql)?;
			let source = format!("step '{}'", step.id);
			apply(prepare_logged(db, &substituted, &source).await?, &source).await
		}
		RolloutAction::ApplyFiles {
			files,
		} => {
			for file in files {
				let (source, raw) = match file {
					FileRef::Path(recorded) => {
						let path = resolve_step_file(ctx.folder, recorded)?;
						let raw = fs::read_to_string(&path)
							.with_context(|| format!("reading {}", path.display()))?;
						(path.display().to_string(), raw)
					}
					FileRef::Frozen(frozen) => (
						format!("{} (frozen in rollout '{rollout_id}')", frozen.path),
						frozen::read_for_step(rollout, frozen)?,
					),
				};
				let substituted = vars
					.apply(&raw)
					.with_context(|| format!("applying template variables in {source}"))?;
				apply(prepare_logged(db, &substituted, &source).await?, &source).await?;
			}
			Ok(())
		}
		RolloutAction::RunSql {
			sql,
		} => {
			let substituted = vars.apply(sql)?;
			run(substituted).await
		}
		RolloutAction::AssertSql {
			sql,
			expect,
		} => {
			let substituted = vars.apply(sql)?;
			let actual = execute_sql_value(db, &substituted).await?;
			if value_to_expect_string(&actual) != expect.trim() {
				bail!(
					"assert step '{}' failed: expected {}, got {}",
					step.id,
					expect,
					value_to_expect_string(&actual)
				);
			}
			Ok(())
		}
		RolloutAction::RemoveEntities {
			entities,
		} => {
			let sql = render_remove_sql(entities, true)?.join("\n");
			if sql.trim().is_empty() {
				return Ok(());
			}
			let dropping = crate::migrate::fields_whose_values_go(db, entities).await?;
			run(sql).await?;
			for field in dropping {
				log::warn!(
					"step '{}': removed field `{}.{}`, and with it the values its records held: \
					 the database is at compatibility level 4",
					step.id,
					field.scope.as_deref().unwrap_or_default(),
					field.name
				);
			}
			Ok(())
		}
		RolloutAction::RevertMigration {
			table,
			field,
			name,
			using,
			fallback,
		} => {
			if using.trim().is_empty() {
				bail!(
					"step '{}' has an empty `using`, so there is no reverse migration to run",
					step.id
				);
			}
			let captured = load_restore_definitions(db, rollout_id).await?;
			let key = entity_key_string(&EntityKind::Field, Some(table), field);
			let Some(definition) = captured.get(&key) else {
				bail!(
					"step '{}' has no captured definition of `{table}.{field}` to revert to. \
					 `start` captures it before running anything; it was not in the database then",
					step.id
				);
			};
			let statement = migrations::revert_statement(
				definition,
				name,
				&vars.apply(using)?,
				fallback
					.as_deref()
					.filter(|f| !f.trim().is_empty())
					.map(|f| vars.apply(f))
					.transpose()?
					.as_deref(),
			)?;
			let source = format!("step '{}'", step.id);
			apply(prepare_logged(db, &statement, &source).await?, &source).await
		}
		RolloutAction::AwaitMigrations {
			tables,
			timeout_secs,
		} => {
			let timeout =
				timeout_secs.map(Duration::from_secs).unwrap_or(migrations::AWAIT_DEFAULT_TIMEOUT);
			migrations::await_tables(db, &step.id, tables, timeout).await
		}
		RolloutAction::RestoreDefinitions {
			entities,
		} => {
			let captured = load_restore_definitions(db, rollout_id).await?;
			let mut statements = Vec::new();
			let mut missing = Vec::new();
			for entity in entities {
				let key = entity_key_string(&entity.kind, entity.scope.as_deref(), &entity.name);
				if let Some(reason) = unrestorable(entity, captured.get(&key).map(String::as_str)) {
					log::warn!("step '{}': not restoring {key}: {reason}", step.id);
					continue;
				}
				match captured.get(&key) {
					Some(definition) => statements.push(
						prepare_logged(db, definition, &format!("step '{}'", step.id)).await?,
					),
					None => missing.push(key),
				}
			}
			if !missing.is_empty() {
				bail!(
					"step '{}' has no captured definition for {}. `start` warns when an \
					 entity has no live definition to capture; there is nothing to restore \
					 for these. Recreate them by hand, or re-apply your schema files with \
					 `surrealkit sync`.",
					step.id,
					missing.join(", ")
				);
			}
			if statements.is_empty() {
				return Ok(());
			}
			run(statements.join("\n")).await
		}
	}
}

/// Prepare DDL for re-apply, logging its warnings against `source`.
async fn prepare_logged(db: &Surreal<Any>, sql: &str, source: &str) -> Result<String> {
	let prepared =
		prepare_schema_sql(sql).with_context(|| format!("preparing {source} for apply"))?;
	for warning in relevant_warnings(db, prepared.warnings).await {
		log::warn!("{source}: {warning}");
	}
	Ok(prepared.sql)
}

/// The warnings worth showing before an apply. A keyless record access is only
/// a problem when it already exists: the first apply has signed no one in yet,
/// so there is no one to sign out.
pub(crate) async fn relevant_warnings(
	db: &Surreal<Any>,
	warnings: Vec<crate::schema_state::PrepareWarning>,
) -> Vec<crate::schema_state::PrepareWarning> {
	use crate::schema_state::PrepareWarning;
	if !warnings.iter().any(|w| matches!(w, PrepareWarning::KeylessRecordAccess { .. })) {
		return warnings;
	}
	let mut existing = BTreeSet::new();
	for sql in ["INFO FOR DB;", "INFO FOR NS;"] {
		if let Ok(info) = info_json(db, sql, None).await
			&& let Some(accesses) = info.get("accesses").and_then(|v| v.as_object())
		{
			existing.extend(accesses.keys().map(|name| bare_ident(name)));
		}
	}
	warnings
		.into_iter()
		.filter(|warning| match warning {
			PrepareWarning::KeylessRecordAccess {
				name,
				..
			} => existing.contains(&bare_ident(name)),
			_ => true,
		})
		.collect()
}

/// An identifier without its quoting, which is how INFO lists names.
fn bare_ident(name: &str) -> String {
	name.strip_prefix('`')
		.and_then(|n| n.strip_suffix('`'))
		.or_else(|| name.strip_prefix('⟨').and_then(|n| n.strip_suffix('⟩')))
		.unwrap_or(name)
		.to_string()
}

/// Why a captured definition must not be re-applied by a rollback, if it must not.
///
/// - A sequence's definition is not its state. `INFO` shows the original
///   `START`, so restoring it would at best do nothing and, with `OVERWRITE`,
///   rewind the counter.
/// - `INFO` redacts secrets (`PASSHASH '[REDACTED]'`, `KEY '[REDACTED]'`).
///   Restoring that text would set a user's password hash, or an access method's
///   signing key, to the literal string `[REDACTED]`. Users and access methods
///   are refused by kind, since `start` no longer captures them, and any other
///   captured text carrying a redaction is refused too.
/// - SurrealQL has no `DEFINE MODEL`. Models only arrive through `surreal ml
///   import`, so the `DEFINE MODEL` text `INFO` prints cannot be run.
fn unrestorable(entity: &EntityKey, captured: Option<&str>) -> Option<&'static str> {
	if entity.kind == EntityKind::Sequence {
		return Some(
			"a sequence's definition does not hold its position, so restoring it could only \
			 rewind the counter",
		);
	}
	if entity.kind == EntityKind::Model {
		return Some(
			"SurrealQL has no DEFINE MODEL statement, so a model cannot be re-applied; \
			 re-import the previous version with `surreal ml import`",
		);
	}
	if matches!(entity.kind, EntityKind::User | EntityKind::Access)
		|| captured.is_some_and(|definition| definition.contains("'[REDACTED]'"))
	{
		return Some(
			"SurrealDB redacts its secrets in INFO output, so the captured definition cannot be \
			 re-applied without breaking sign-in; restore it by hand if the change must be undone",
		);
	}
	None
}

async fn execute_sql_value(db: &Surreal<Any>, sql: &str) -> Result<Value> {
	let mut response = db.query(sql).await?.check()?;
	let raw: surrealdb_types::Value = response.take(0)?;
	Ok(Value::from_value(raw).unwrap_or(Value::Null))
}

fn value_to_expect_string(value: &Value) -> String {
	match value {
		Value::Null => "null".to_string(),
		Value::Bool(v) => v.to_string(),
		Value::Number(v) => v.to_string(),
		Value::String(v) => v.clone(),
		other => other.to_string(),
	}
}

async fn rollout_rows_exist(db: &Surreal<Any>) -> Result<bool> {
	let mut resp = db.query("SELECT id FROM __rollout LIMIT 1;").await?;
	let row: Option<Value> = resp.take(0)?;
	Ok(row.is_some())
}

async fn ensure_no_conflicting_active_rollout(db: &Surreal<Any>, rollout_id: &str) -> Result<()> {
	if let Some(active_id) = load_active_rollout_id(db).await?
		&& active_id != rollout_id
	{
		bail!("rollout '{}' cannot start while rollout '{}' is active", rollout_id, active_id);
	}
	Ok(())
}

async fn create_rollout_record(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	source_entities: &[CatalogEntity],
	target_entities: &[CatalogEntity],
	status: RolloutStatus,
	restore_definitions: &BTreeMap<String, String>,
) -> Result<()> {
	let started_at = OffsetDateTime::now_utc().format(&Rfc3339)?;
	let source_entities = serde_json::to_value(source_entities)?;
	let target_entities = serde_json::to_value(target_entities)?;
	let restore_definitions = serde_json::to_value(restore_definitions)?;
	// Two standalone statements, so repeating both after a conflict is safe: the
	// DELETE clears whatever the last attempt left, committed or not.
	retry_conflicts(&format!("recording rollout '{}'", rollout.spec.id), || async {
		db.query(
			"DELETE type::record('__rollout', $id); \
		 CREATE __rollout CONTENT { \
		 	id: $id, \
		 	name: $name, \
		 	manifest_path: $manifest_path, \
		 	manifest_checksum: $manifest_checksum, \
		 	source_schema_hash: $source_schema_hash, \
		 	target_schema_hash: $target_schema_hash, \
		 	status: $status, \
		 	source_entities: $source_entities, \
		 	target_entities: $target_entities, \
		 	started_at: <datetime> $started_at, \
		 	updated_at: time::now(), \
		 	reversibility: $reversibility, \
		 	restore_definitions: $restore_definitions, \
		 	last_error: NONE \
		 };",
		)
		.bind(("id", rollout.spec.id.clone()))
		.bind(("name", rollout.spec.name.clone()))
		.bind(("manifest_path", rollout.path.to_string_lossy().to_string()))
		.bind(("manifest_checksum", rollout.checksum.clone()))
		.bind(("source_schema_hash", rollout.spec.source_schema_hash.clone()))
		.bind(("target_schema_hash", rollout.spec.target_schema_hash.clone()))
		.bind(("status", status.as_str().to_string()))
		.bind(("source_entities", source_entities.clone()))
		.bind(("target_entities", target_entities.clone()))
		.bind(("started_at", started_at.clone()))
		.bind(("reversibility", reversibility(rollout).to_string()))
		.bind(("restore_definitions", restore_definitions.clone()))
		.await?
		.check()?;
		Ok(())
	})
	.await
}

/// How completely a rollback can undo this rollout.
///
/// `full` means every step is undone by removing what it added. `definition_only`
/// means at least one step modified an entity that already existed, so rollback
/// restores the previous *definition* but cannot undo a data effect it had --
/// clean for ASSERT/PERMISSIONS/COMMENT, partial for TYPE/VALUE/DEFAULT.
fn reversibility(rollout: &LoadedRolloutSpec) -> &'static str {
	// A migration nothing reverts left values the old definition does not fit.
	if migrations::unreverted(rollout).is_ok_and(|unreverted| !unreverted.is_empty()) {
		return "irreversible";
	}
	let restores = rollout
		.spec
		.steps
		.iter()
		.any(|step| matches!(step.action, RolloutAction::RestoreDefinitions { .. }));
	if restores {
		"definition_only"
	} else {
		"full"
	}
}

/// Read one rollout's record.
///
/// By its record id, not with a `WHERE` over the table: that scanned every
/// rollout, each carrying the whole catalog twice, and on a store that checks
/// reads at commit it made every bookkeeping write conflict with any write to any
/// rollout.
async fn load_rollout_record(db: &Surreal<Any>, rollout_id: &str) -> Result<Option<Value>> {
	retry_conflicts(&format!("reading rollout '{rollout_id}'"), || async {
		let mut resp = db
			.query("SELECT * FROM type::record('__rollout', $id);")
			.bind(("id", rollout_id.to_string()))
			.await?;
		let raw: Option<surrealdb_types::Value> = resp.take(0)?;
		Ok(raw.map(|v| Value::from_value(v).unwrap_or(Value::Null)))
	})
	.await
}

fn verify_rollout_record_matches(row: &Value, rollout: &LoadedRolloutSpec) -> Result<()> {
	let checksum = string_field_req(row, "manifest_checksum")?;
	if checksum != rollout.checksum {
		bail!(
			"manifest checksum mismatch for '{}': db={}, file={}",
			rollout.spec.id,
			checksum,
			rollout.checksum
		);
	}
	let source = string_field_req(row, "source_schema_hash")?;
	let target = string_field_req(row, "target_schema_hash")?;
	if source != rollout.spec.source_schema_hash || target != rollout.spec.target_schema_hash {
		bail!("schema hash mismatch for rollout '{}'", rollout.spec.id);
	}
	Ok(())
}

/// [`verify_rollout_record_matches`] for a rollback, which also accepts a
/// manifest whose rollback steps were edited after `start`.
///
/// A rollback step can be wrong in a way only running it shows, such as a
/// reverse migration SurrealDB refuses. Holding the whole manifest to its
/// checksum then left the rollout with no way back: the fix changed the
/// checksum. What has to hold is that every step that already ran is the step
/// in the manifest, so this compares those by the checksum the step log
/// recorded for each.
fn verify_rollout_record_for_rollback(row: &Value, rollout: &LoadedRolloutSpec) -> Result<()> {
	let Err(mismatch) = verify_rollout_record_matches(row, rollout) else {
		return Ok(());
	};
	let source = string_field_req(row, "source_schema_hash")?;
	let target = string_field_req(row, "target_schema_hash")?;
	if source != rollout.spec.source_schema_hash || target != rollout.spec.target_schema_hash {
		return Err(mismatch);
	}
	let logged = row.get("steps").and_then(|v| v.as_array()).map(Vec::as_slice).unwrap_or_default();
	for entry in logged {
		let phase = entry.get("phase").and_then(|v| v.as_str());
		if phase == Some(RolloutPhase::Rollback.as_str()) {
			continue;
		}
		let id = entry.get("step_id").and_then(|v| v.as_str());
		let recorded = entry.get("checksum").and_then(|v| v.as_str());
		let in_manifest = rollout.spec.steps.iter().find(|step| Some(step.id.as_str()) == id);
		let same = match in_manifest {
			Some(step) => recorded == Some(step_checksum(step)?.as_str()),
			None => false,
		};
		if !same {
			return Err(mismatch);
		}
	}
	log::warn!(
		"rollout '{}' changed since it started, but only in steps that have not run; rolling \
		 back with the manifest as it is now",
		rollout.spec.id
	);
	Ok(())
}

/// Whether a rollout record's step log has any step of `phase`, so a `failed`
/// rollout is known to have failed while completing rather than while starting.
pub(crate) fn phase_recorded(row: &Value, phase: RolloutPhase) -> bool {
	row.get("steps").and_then(|v| v.as_array()).is_some_and(|steps| {
		steps.iter().any(|step| step.get("phase").and_then(|v| v.as_str()) == Some(phase.as_str()))
	})
}

/// Whether the step log in `row` records `step_id` as completed.
fn step_logged_completed(row: &Value, step_id: &str) -> bool {
	row.get("steps").and_then(|v| v.as_array()).is_some_and(|logged| {
		logged.iter().any(|entry| {
			entry.get("step_id").and_then(|v| v.as_str()) == Some(step_id)
				&& entry.get("status").and_then(|v| v.as_str()) == Some("completed")
		})
	})
}

/// Whether a rollout record logs every start step of `spec` as completed.
///
/// The step log is what a resumed start skips by, so this is exactly "running
/// start again would run nothing".
fn start_phase_finished(row: &Value, spec: &RolloutSpec) -> bool {
	let logged = row.get("steps").and_then(|v| v.as_array()).map(Vec::as_slice).unwrap_or_default();
	spec.steps.iter().filter(|step| step.phase == RolloutPhase::Start).all(|step| {
		logged.iter().any(|entry| {
			entry.get("step_id").and_then(|v| v.as_str()) == Some(step.id.as_str())
				&& entry.get("status").and_then(|v| v.as_str()) == Some("completed")
		})
	})
}

fn deserialize_entities_field(row: &Value, key: &str) -> Result<Vec<CatalogEntity>> {
	let value =
		row.get(key).cloned().ok_or_else(|| anyhow!("missing '{}' on rollout record", key))?;
	serde_json::from_value(value).with_context(|| format!("parsing {}", key))
}

/// Record a failed catalog write on the rollout, and build the error to return.
///
/// The status stays `running_*`: every step has already run, and only the
/// bookkeeping is behind. `repair` finishes exactly that, and since the catalog
/// write converges, it carries on from wherever this one stopped.
async fn catalog_write_failed(
	db: &Surreal<Any>,
	rollout_id: &str,
	status: RolloutStatus,
	err: anyhow::Error,
) -> anyhow::Error {
	let err = err.context(format!(
		"the steps of rollout '{rollout_id}' ran, but recording the entity catalog failed. No \
		 catalog row was removed before its replacement was written. Run `surrealkit rollout \
		 repair {rollout_id}` to finish."
	));
	if let Err(record_err) =
		set_rollout_status(db, rollout_id, status, Some(&format!("{err:#}")), None).await
	{
		log::warn!("could not record the failure on rollout '{rollout_id}': {record_err:#}");
	}
	err
}

/// Put back a catalog that a release before 1.0.0-beta.4 wiped, before a new
/// rollout records it as the state its rollback returns to.
///
/// Those releases rewrote the catalog by deleting it and then creating every row,
/// in two transactions, so a failed `complete` or `repair` could leave it empty.
/// Starting on top of that would record an empty source, and rolling this rollout
/// back would then "restore" the empty catalog. The rollout this one was planned
/// from recorded what the catalog should hold, so that is what goes back.
///
/// Returns the restored entities, or `None` when there was nothing to restore:
/// the catalog is not empty, or no completed rollout here ends at this one's
/// source schema (a first rollout, or one defined in code).
async fn restore_wiped_catalog(
	db: &Surreal<Any>,
	rollout: &LoadedRolloutSpec,
	source_catalog: &CatalogSnapshot,
) -> Result<Option<Vec<CatalogEntity>>> {
	if !source_catalog.entities.is_empty() || rollout.spec.source_schema_hash.is_empty() {
		return Ok(None);
	}
	let mut resp = db
		.query(
			"SELECT record::id(id) AS rollout_id, target_entities, completed_at FROM __rollout \
			 WHERE status = 'completed' AND target_schema_hash = $hash \
			 ORDER BY completed_at DESC LIMIT 1;",
		)
		.bind(("hash", rollout.spec.source_schema_hash.clone()))
		.await?;
	let raw: Option<surrealdb_types::Value> = resp.take(0)?;
	let Some(row) = raw.map(|v| Value::from_value(v).unwrap_or(Value::Null)) else {
		return Ok(None);
	};
	let entities = deserialize_entities_field(&row, "target_entities")?;
	if entities.is_empty() {
		return Ok(None);
	}
	let predecessor = string_field(&row, "rollout_id").unwrap_or_default();
	log::warn!(
		"the entity catalog is empty, but rollout '{predecessor}' completed here and recorded {} \
		 entities for it. An earlier release can leave it empty after a failed `complete`; \
		 restoring it from that rollout before '{}' starts.",
		entities.len(),
		rollout.spec.id
	);
	replace_managed_entities(db, &rollout.spec.module()?, &entities, None, "active").await?;
	Ok(Some(entities))
}

async fn set_rollout_status(
	db: &Surreal<Any>,
	rollout_id: &str,
	status: RolloutStatus,
	last_error: Option<&str>,
	completed_at: Option<String>,
) -> Result<()> {
	retry_conflicts(&format!("setting rollout '{rollout_id}' to {}", status.as_str()), || async {
		db.query(
			"UPDATE type::record('__rollout', $id) SET \
			 	status = $status, \
			 	last_error = $last_error, \
			 	completed_at = IF $completed_at THEN <datetime> $completed_at ELSE NONE END, \
			 	updated_at = time::now();",
		)
		.bind(("id", rollout_id.to_string()))
		.bind(("status", status.as_str().to_string()))
		.bind(("last_error", last_error.map(str::to_string)))
		.bind(("completed_at", completed_at.clone()))
		.await?
		.check()?;
		Ok(())
	})
	.await
}

/// Read just the step log, rather than the whole rollout record.
///
/// `SELECT *` also returns `source_entities` and `target_entities`, which are
/// O(managed catalog). Step bookkeeping reads and writes the record three times
/// per step, so on a large schema over a high-latency link that payload dominates
/// the rollout and makes a working run look like the hang reported in issue #55.
async fn load_rollout_steps(db: &Surreal<Any>, rollout_id: &str) -> Result<Option<Vec<Value>>> {
	retry_conflicts(&format!("reading the steps of rollout '{rollout_id}'"), || async {
		let mut resp = db
			.query("SELECT steps FROM type::record('__rollout', $id);")
			.bind(("id", rollout_id.to_string()))
			.await?;
		let raw: Option<surrealdb_types::Value> = resp.take(0)?;
		let Some(row) = raw.map(|v| Value::from_value(v).unwrap_or(Value::Null)) else {
			return Ok(None);
		};
		Ok(Some(row.get("steps").and_then(|v| v.as_array()).cloned().unwrap_or_default()))
	})
	.await
}

/// Write a rollout's step log back.
async fn store_rollout_steps(db: &Surreal<Any>, rollout_id: &str, steps: Vec<Value>) -> Result<()> {
	db.query("UPDATE type::record('__rollout', $id) SET steps = $steps, updated_at = time::now();")
		.bind(("id", rollout_id.to_string()))
		.bind(("steps", steps))
		.await?
		.check()?;
	Ok(())
}

async fn step_already_completed(
	db: &Surreal<Any>,
	rollout_id: &str,
	step_id: &str,
) -> Result<bool> {
	let Some(steps) = load_rollout_steps(db, rollout_id).await? else {
		return Ok(false);
	};
	Ok(steps.iter().any(|s| {
		s.get("step_id").and_then(|v| v.as_str()) == Some(step_id)
			&& s.get("status").and_then(|v| v.as_str()) == Some("completed")
	}))
}

async fn record_step_start(db: &Surreal<Any>, rollout_id: &str, step: &RolloutStep) -> Result<()> {
	let new_step = serde_json::json!({
		"step_id": step.id,
		"phase": format!("{:?}", step.phase).to_ascii_lowercase(),
		"kind": step.action.kind_str(),
		"checksum": step_checksum(step)?,
		"status": "running",
		"error": null
	});
	// Load, remove any existing entry for this step, append, write back. The
	// whole read-modify-write is retried, so each attempt starts from a fresh read.
	retry_conflicts(&format!("recording the start of step '{}'", step.id), || async {
		let mut steps = load_rollout_steps(db, rollout_id)
			.await?
			.ok_or_else(|| anyhow!("rollout '{}' not found", rollout_id))?;
		steps.retain(|s| s.get("step_id").and_then(|v| v.as_str()) != Some(&step.id));
		steps.push(new_step.clone());
		store_rollout_steps(db, rollout_id, steps).await
	})
	.await
}

async fn record_step_complete(
	db: &Surreal<Any>,
	rollout_id: &str,
	step: &RolloutStep,
) -> Result<()> {
	update_step_status(db, rollout_id, &step.id, "completed", None).await
}

async fn record_step_failure(
	db: &Surreal<Any>,
	rollout_id: &str,
	step: &RolloutStep,
	error: &str,
) -> Result<()> {
	update_step_status(db, rollout_id, &step.id, "failed", Some(error)).await
}

async fn update_step_status(
	db: &Surreal<Any>,
	rollout_id: &str,
	step_id: &str,
	status: &str,
	error: Option<&str>,
) -> Result<()> {
	// Load, patch in Rust, write back — avoids complex inline array mutation. As
	// in `record_step_start`, a retry reads afresh.
	retry_conflicts(&format!("recording step '{step_id}' as {status}"), || async {
		let mut steps = load_rollout_steps(db, rollout_id)
			.await?
			.ok_or_else(|| anyhow!("rollout '{}' not found", rollout_id))?;
		for s in &mut steps {
			if s.get("step_id").and_then(|v| v.as_str()) == Some(step_id)
				&& let Some(obj) = s.as_object_mut()
			{
				obj.insert("status".into(), Value::String(status.to_string()));
				obj.insert(
					"error".into(),
					error.map(|e| Value::String(e.to_string())).unwrap_or(Value::Null),
				);
			}
		}
		store_rollout_steps(db, rollout_id, steps).await
	})
	.await
}

fn step_checksum(step: &RolloutStep) -> Result<String> {
	let raw = serde_json::to_vec(step).context("serializing rollout step")?;
	Ok(sha256_hex(&raw))
}

/// How long an acquired lock is honoured before another process may take it over.
///
/// A lock is only released explicitly, so without an expiry a crashed run would
/// wedge the project permanently. 15 minutes is comfortably longer than any real
/// sync or rollout phase.
const LOCK_TTL_SECS: u64 = 900;

/// Proof that this process holds a lock. Required to release it, so one process
/// cannot release another's lock.
#[derive(Debug, Clone)]
pub(crate) struct LockToken {
	/// The module-qualified `__entity.ns` partition this lock lives in.
	ns: String,
	key: String,
	owner: String,
}

impl LockToken {
	/// The statement that clears this lock by hand, for messages that need one.
	fn clear_statement(&self) -> String {
		format!("DELETE __entity WHERE ns = '{}' AND key = '{}';", self.ns, self.key)
	}

	/// What to say when this lock could not be released.
	fn left_behind(&self) -> String {
		format!(
			"could not release the '{}' lock, so it stays held for up to {LOCK_TTL_SECS}s. To \
			 clear it now, run: {}",
			self.key,
			self.clear_statement()
		)
	}
}

/// Identifies the holder in contention messages, and is what a release checks.
///
/// The pid tells apart concurrent runs that share a `SURREALKIT_OWNER` (e.g. two
/// CI jobs), but containers reuse pids, so every CI run can be `surrealkit/100`.
/// The random suffix makes each acquisition its own owner: one run can neither
/// release another's lock nor mistake it for its own.
fn lock_owner_id() -> String {
	let base = std::env::var("SURREALKIT_OWNER").unwrap_or_else(|_| "surrealkit".to_string());
	let nonce = surrealdb_types::uuid::Uuid::new_v4().simple().to_string();
	format!("{base}/{}/{}", std::process::id(), &nonce[..8])
}

/// Take the named lock, or fail if another process holds it.
///
/// This is a real mutual exclusion: the `by_ns_key` unique index rejects a second
/// holder. Expired locks -- and locks written before v1, which carry no
/// `expires_at` -- are cleared first, so a crashed run does not need a manual
/// cleanup.
///
/// Clearing and taking are two statements, not one transaction. The unique index
/// is what excludes a second holder, so the transaction added nothing to that,
/// and it cost the retry: SurrealDB retries a standalone statement that loses a
/// conflict, but not an explicit `BEGIN ... COMMIT`, and the conflict reached the
/// client only as "the query was not executed due to a failed transaction".
pub(crate) async fn acquire_lock(
	db: &Surreal<Any>,
	module: &Module,
	lock_key: &str,
) -> Result<LockToken> {
	let token = LockToken {
		ns: module.partition(Partition::Lock),
		key: lock_key.to_string(),
		owner: lock_owner_id(),
	};
	let what = format!("acquiring the '{lock_key}' lock");
	match retry_conflicts(&what, || take_lock(db, &token)).await {
		Ok(()) => Ok(token),
		Err(err) => resolve_failed_acquire(db, token, err).await,
	}
}

/// Work out what a failed attempt at `token`'s lock means.
async fn resolve_failed_acquire(
	db: &Surreal<Any>,
	token: LockToken,
	err: anyhow::Error,
) -> Result<LockToken> {
	let lock_key = &token.key;
	// The error is generic, so read the holder back to say who.
	match lock_holder(db, &token.ns, lock_key).await {
		// An attempt that reported a conflict had committed after all, and the
		// retry found the lock it took.
		Ok(Some(holder)) if holder.owner == token.owner => Ok(token),
		Ok(Some(holder)) => bail!(
			"another surrealkit run holds the '{lock_key}' lock ({holder}).\n\
			 Wait for it to finish, or if it crashed, clear the lock with:\n\
			 \x20   {}\n\
			 It is taken over automatically {LOCK_TTL_SECS}s after it was acquired.",
			token.clear_statement()
		),
		// No holder: the failure was something else (or we lost a benign race).
		_ => Err(err).with_context(|| format!("acquiring the '{lock_key}' lock")),
	}
}

/// One attempt at taking `token`'s lock.
async fn take_lock(db: &Surreal<Any>, token: &LockToken) -> Result<()> {
	// The DELETE clears only an expired (or pre-v1) holder; the CREATE then
	// violates `by_ns_key` if a live holder remains, leaving that holder untouched.
	db.query(format!(
		"DELETE __entity WHERE ns = $ns AND key = $key \
		 	AND (val.expires_at = NONE OR val.expires_at < time::now()); \
		 CREATE __entity CONTENT {{ \
		 	ns: $ns, \
		 	key: $key, \
		 	val: {{ owner: $owner, acquired_at: time::now(), expires_at: time::now() + {LOCK_TTL_SECS}s }}, \
		 	updated_at: time::now() \
		 }};"
	))
	.bind(("ns", token.ns.clone()))
	.bind(("key", token.key.clone()))
	.bind(("owner", token.owner.clone()))
	.await?
	.check()?;
	Ok(())
}

/// Who holds a lock, as its row records it.
#[derive(Debug)]
struct LockHolder {
	owner: String,
	acquired_at: Option<String>,
}

impl std::fmt::Display for LockHolder {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match &self.acquired_at {
			Some(at) => write!(f, "held by {} since {at}", self.owner),
			None => write!(f, "held by {}", self.owner),
		}
	}
}

/// The current holder of `lock_key` in lock partition `ns`, if any.
async fn lock_holder(db: &Surreal<Any>, ns: &str, lock_key: &str) -> Result<Option<LockHolder>> {
	let mut resp = db
		.query(
			"SELECT val.owner AS owner, val.acquired_at AS acquired_at \
			 FROM __entity WHERE ns = $ns AND key = $key LIMIT 1;",
		)
		.bind(("ns", ns.to_string()))
		.bind(("key", lock_key.to_string()))
		.await?;
	let row: Option<serde_json::Value> = resp.take(0)?;
	Ok(row.map(|r| LockHolder {
		owner: r.get("owner").and_then(|v| v.as_str()).unwrap_or("unknown owner").to_string(),
		acquired_at: r.get("acquired_at").and_then(|v| v.as_str()).map(str::to_string),
	}))
}

/// How often a held lock's expiry is pushed back while long work runs under it.
const LOCK_REFRESH: Duration = Duration::from_secs(LOCK_TTL_SECS / 3);

/// Push a held lock's expiry back to a full TTL from now. Returns whether this
/// process still held it.
pub(crate) async fn refresh_lock(db: &Surreal<Any>, token: &LockToken) -> Result<bool> {
	retry_conflicts(&format!("extending the '{}' lock", token.key), || async {
		let mut resp = db
			.query(format!(
				"UPDATE __entity SET val.expires_at = time::now() + {LOCK_TTL_SECS}s, \
				 updated_at = time::now() \
				 WHERE ns = $ns AND key = $key AND val.owner = $owner RETURN AFTER;"
			))
			.bind(("ns", token.ns.clone()))
			.bind(("key", token.key.clone()))
			.bind(("owner", token.owner.clone()))
			.await?
			.check()?;
		let rows: Vec<Value> = resp.take(0)?;
		Ok(!rows.is_empty())
	})
	.await
}

/// Keeps a lock alive for as long as this value lives.
///
/// The TTL exists so a crashed run does not wedge the project, but a healthy one
/// can outlast it: an index build over a large table, or `rollout up` working
/// through several rollouts. Without this, another run could take the lock over
/// in the middle of a step.
pub(crate) struct LockKeepAlive(tokio::task::JoinHandle<()>);

impl LockKeepAlive {
	pub(crate) fn spawn(db: &Surreal<Any>, token: &LockToken) -> Self {
		let db = db.clone();
		let token = token.clone();
		// `propagate`, so a lost or unrefreshable lock is reported to whoever is
		// capturing this run's progress, not only to the process's own logger.
		Self(tokio::spawn(crate::progress::propagate(async move {
			let mut ticker = tokio::time::interval(LOCK_REFRESH);
			ticker.tick().await;
			loop {
				ticker.tick().await;
				match refresh_lock(&db, &token).await {
					Ok(true) => {}
					Ok(false) => {
						log::warn!("the '{}' lock is no longer held by this run", token.key);
						return;
					}
					Err(err) => log::warn!("could not extend the '{}' lock: {err:#}", token.key),
				}
			}
		})))
	}
}

impl Drop for LockKeepAlive {
	fn drop(&mut self) {
		self.0.abort();
	}
}

/// Release a lock this process holds. Releasing someone else's lock is a no-op:
/// the owner check is what stops a slow run from clearing the lock a newer run
/// legitimately took over.
pub(crate) async fn release_lock(db: &Surreal<Any>, token: &LockToken) -> Result<()> {
	retry_conflicts(&format!("releasing the '{}' lock", token.key), || async {
		db.query("DELETE __entity WHERE ns = $ns AND key = $key AND val.owner = $owner;")
			.bind(("ns", token.ns.clone()))
			.bind(("key", token.key.clone()))
			.bind(("owner", token.owner.clone()))
			.await?
			.check()?;
		Ok(())
	})
	.await
}

/// Release `lock` now that the work done under it has finished, and pass on the
/// work's result.
///
/// A lock that is not released stays held until it expires and blocks every run
/// until then, so a failed release is never dropped. When the work succeeded,
/// the failed release is the error. When the work failed too, its error is the
/// one to return, and the failed release is logged with how to clear the lock.
pub(crate) async fn finish_locked<T>(
	db: &Surreal<Any>,
	lock: &LockToken,
	result: Result<T>,
) -> Result<T> {
	match (result, release_lock(db, lock).await) {
		(Ok(value), Ok(())) => Ok(value),
		(Err(err), Ok(())) => Err(err),
		(Ok(_), Err(release_err)) => Err(release_err.context(lock.left_behind())),
		(Err(err), Err(release_err)) => {
			log::warn!("{}: {release_err:#}", lock.left_behind());
			Err(err)
		}
	}
}

fn slugify(input: &str) -> String {
	let mut out = String::new();
	let mut prev_dash = false;
	for ch in input.chars() {
		let c = ch.to_ascii_lowercase();
		if c.is_ascii_alphanumeric() {
			out.push(c);
			prev_dash = false;
		} else if !prev_dash {
			out.push('_');
			prev_dash = true;
		}
	}
	let trimmed = out.trim_matches('_');
	if trimmed.is_empty() {
		"schema_rollout".to_string()
	} else {
		trimmed.to_string()
	}
}

fn string_field(row: &Value, key: &str) -> Option<String> {
	row.get(key).and_then(|value| value.as_str()).map(str::to_string)
}

fn string_field_req(row: &Value, key: &str) -> Result<String> {
	string_field(row, key).ok_or_else(|| anyhow!("missing '{}' in database row", key))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::schema_state::{SchemaSnapshot, SchemaSnapshotEntry};

	#[test]
	fn plan_rejects_modified_entities() {
		let diff = CatalogDiff {
			added: Vec::new(),
			removed: Vec::new(),
			modified: vec![CatalogChange {
				old: CatalogEntity {
					kind: EntityKind::Field,
					scope: Some("person".to_string()),
					name: "name".to_string(),
					source_path: "database/schema/person.surql".to_string(),
					statement_hash: "a".to_string(),
					file_hash: "fa".to_string(),
					migration: None,
				},
				new: CatalogEntity {
					kind: EntityKind::Field,
					scope: Some("person".to_string()),
					name: "name".to_string(),
					source_path: "database/schema/person.surql".to_string(),
					statement_hash: "b".to_string(),
					file_hash: "fb".to_string(),
					migration: None,
				},
			}],
			migrated: Vec::new(),
		};

		let err = validate_autoplan(&diff, false, &BTreeSet::new(), &BTreeSet::new())
			.expect_err("should reject modified entities");
		let message = err.to_string();
		assert!(
			message.contains("--allow-modified"),
			"the refusal must name the opt-in: {message}"
		);
		// The old message printed `field:name`, which is ambiguous across tables.
		assert!(
			message.contains("field:person.name"),
			"the refusal must qualify the entity by table: {message}"
		);
		assert!(
			message.contains("database/schema/person.surql"),
			"the refusal must name the source file: {message}"
		);

		// With the opt-in, the same diff plans.
		validate_autoplan(&diff, true, &BTreeSet::new(), &BTreeSet::new())
			.expect("--allow-modified should permit the change");
	}

	/// A table rename reaches the planner as "add people, remove person". Tables
	/// carry `scope: None`, so a guard that only fires on a named scope switches
	/// itself off for exactly the entity kinds whose removal destroys data: the
	/// generated manifest would define an empty `people` and then REMOVE TABLE
	/// `person` with its rows.
	#[test]
	fn plan_refuses_a_table_rename() {
		let entity = |name: &str| CatalogEntity {
			kind: EntityKind::Table,
			scope: None,
			name: name.to_string(),
			source_path: "schema/person.surql".to_string(),
			statement_hash: format!("h-{name}"),
			file_hash: "f".to_string(),
			migration: None,
		};
		let diff = CatalogDiff {
			added: vec![entity("people")],
			removed: vec![entity("person")],
			modified: Vec::new(),
			migrated: Vec::new(),
		};

		let err = validate_autoplan(&diff, false, &BTreeSet::new(), &BTreeSet::new())
			.expect_err("a table rename must be refused");
		let message = err.to_string();
		assert!(message.contains("person") && message.contains("people"), "got: {message}");

		// --allow-modified is about changing an entity that stays in place. It must
		// not wave through one that may be disappearing.
		assert!(
			validate_autoplan(&diff, true, &BTreeSet::new(), &BTreeSet::new()).is_err(),
			"--allow-modified must not bypass the rename guard"
		);
	}

	/// The same shape one scope down, which the guard has always caught.
	#[test]
	fn plan_refuses_a_field_rename() {
		let field = |name: &str| CatalogEntity {
			kind: EntityKind::Field,
			scope: Some("person".to_string()),
			name: name.to_string(),
			source_path: "schema/person.surql".to_string(),
			statement_hash: format!("h-{name}"),
			file_hash: "f".to_string(),
			migration: None,
		};
		let diff = CatalogDiff {
			added: vec![field("full_name")],
			removed: vec![field("name")],
			modified: Vec::new(),
			migrated: Vec::new(),
		};
		assert!(
			validate_autoplan(&diff, false, &BTreeSet::new(), &BTreeSet::new()).is_err(),
			"a field rename must be refused"
		);
	}

	#[test]
	fn build_plan_creates_add_and_remove_steps() {
		let files = vec![SchemaFile {
			path: "database/schema/customer.surql".to_string(),
			sql: "DEFINE TABLE customer SCHEMAFULL;".to_string(),
			hash: "file-a".to_string(),
		}];
		let spec = build_rollout_spec(
			"20260302153045__customer",
			"customer",
			&files,
			&FileDiff {
				added: vec!["database/schema/customer.surql".to_string()],
				modified: Vec::new(),
				removed: Vec::new(),
			},
			&CatalogDiff {
				added: vec![CatalogEntity {
					kind: EntityKind::Table,
					scope: None,
					name: "customer".to_string(),
					source_path: "database/schema/customer.surql".to_string(),
					statement_hash: "stmt".to_string(),
					file_hash: "file-a".to_string(),
					migration: None,
				}],
				removed: vec![CatalogEntity {
					kind: EntityKind::Field,
					scope: Some("person".to_string()),
					name: "nickname".to_string(),
					source_path: "database/schema/person.surql".to_string(),
					statement_hash: "old".to_string(),
					file_hash: "file-old".to_string(),
					migration: None,
				}],
				modified: Vec::new(),
				migrated: Vec::new(),
			},
			&SchemaSnapshot {
				version: 1,
				files: vec![SchemaSnapshotEntry {
					path: "database/schema/person.surql".to_string(),
					hash: "old".to_string(),
				}],
			},
			&SchemaSnapshot {
				version: 1,
				files: vec![SchemaSnapshotEntry {
					path: "database/schema/customer.surql".to_string(),
					hash: "new".to_string(),
				}],
			},
		)
		.expect("build rollout");

		assert_eq!(spec.steps.len(), 3);
		// The expand phase reads changed files from disk → ApplyFiles.
		assert!(spec.steps.iter().any(|step| {
			step.phase == RolloutPhase::Start
				&& matches!(step.action, RolloutAction::ApplyFiles { .. })
		}));
		assert!(spec.steps.iter().any(|step| {
			step.phase == RolloutPhase::Rollback
				&& matches!(step.action, RolloutAction::RemoveEntities { .. })
		}));
		assert!(spec.steps.iter().any(|step| {
			step.phase == RolloutPhase::Complete
				&& matches!(step.action, RolloutAction::RemoveEntities { .. })
		}));
	}

	#[test]
	fn rollout_lint_rejects_empty_run_sql() {
		// The action enum makes mismatched shapes unrepresentable; validation only
		// guards against empty payloads that still compile.
		let spec = RolloutSpec::builder("a")
			.step(RolloutStep::run_sql("step", RolloutPhase::Start, "   "))
			.build();
		let err = validate_rollout_spec(&spec).expect_err("must reject empty run_sql");
		assert!(err.to_string().contains("non-empty sql"));
	}

	async fn connect_mem_db() -> Surreal<Any> {
		let db = crate::test_db::fresh("rollout_test").await;
		db.query(crate::scaffold::DEFAULT_SETUP)
			.await
			.expect("setup schema")
			.check()
			.expect("setup schema check");
		db
	}

	#[tokio::test]
	async fn lock_excludes_a_second_holder() {
		// Before v1 `acquire_lock` did `DELETE` then `CREATE`, so it always
		// "succeeded" and provided no mutual exclusion at all.
		let db = connect_mem_db().await;

		let first =
			acquire_lock(&db, &Module::default_module(), "global").await.expect("first acquire");
		let err = acquire_lock(&db, &Module::default_module(), "global")
			.await
			.expect_err("second acquire must fail");
		let msg = format!("{err:#}");
		assert!(msg.contains("holds the 'global' lock"), "unexpected error: {msg}");

		// The original holder is intact.
		let holder =
			lock_holder(&db, &Module::default_module().partition(Partition::Lock), "global")
				.await
				.expect("describe")
				.expect("holder");
		assert_eq!(holder.owner, first.owner, "holder changed: {holder}");

		release_lock(&db, &first).await.expect("release");
		let second = acquire_lock(&db, &Module::default_module(), "global")
			.await
			.expect("acquire after release");
		release_lock(&db, &second).await.expect("release second");
	}

	#[tokio::test]
	async fn releasing_someone_elses_lock_is_a_no_op() {
		let db = connect_mem_db().await;
		let real = acquire_lock(&db, &Module::default_module(), "global").await.expect("acquire");

		let forged = LockToken {
			ns: Module::default_module().partition(Partition::Lock),
			key: "global".to_string(),
			owner: "someone-else/1".to_string(),
		};
		release_lock(&db, &forged).await.expect("release call itself succeeds");

		// The genuine holder still holds it.
		assert!(
			lock_holder(&db, &Module::default_module().partition(Partition::Lock), "global")
				.await
				.expect("describe")
				.is_some(),
			"forged release must not have cleared the lock"
		);
		assert!(
			acquire_lock(&db, &Module::default_module(), "global").await.is_err(),
			"lock must still be held"
		);

		release_lock(&db, &real).await.expect("real release");
	}

	#[tokio::test]
	async fn expired_and_pre_v1_locks_are_taken_over() {
		// Pre-v1 lock rows carry no `expires_at`. They must not wedge the project
		// forever, so they are treated as expired.
		let db = connect_mem_db().await;
		db.query(
			"CREATE __entity CONTENT { ns:'lock', key:'global', \
			 val:{ owner:'crashed-0.7-run' }, updated_at: time::now() };",
		)
		.await
		.expect("seed legacy lock")
		.check()
		.expect("seed legacy lock");

		let token = acquire_lock(&db, &Module::default_module(), "global")
			.await
			.expect("must take over a pre-v1 lock");
		let holder =
			lock_holder(&db, &Module::default_module().partition(Partition::Lock), "global")
				.await
				.expect("describe")
				.expect("holder");
		assert_eq!(holder.owner, token.owner, "expected takeover, got: {holder}");
		release_lock(&db, &token).await.expect("release");
	}

	#[tokio::test]
	async fn distinct_modules_do_not_contend_for_the_same_lock_key() {
		// Per-module locks are what let `--all` fan out without one module's sync
		// blocking another's.
		let db = connect_mem_db().await;
		let core = Module::new("core").unwrap();
		let billing = Module::new("billing").unwrap();

		let a = acquire_lock(&db, &core, "global").await.expect("core");
		let b = acquire_lock(&db, &billing, "global").await.expect("billing must not contend");

		// But the same module still excludes itself.
		assert!(acquire_lock(&db, &core, "global").await.is_err(), "core must still exclude");

		release_lock(&db, &a).await.expect("release core");
		release_lock(&db, &b).await.expect("release billing");
	}

	#[tokio::test]
	async fn distinct_lock_keys_do_not_contend() {
		let db = connect_mem_db().await;
		let a = acquire_lock(&db, &Module::default_module(), "global").await.expect("a");
		let b = acquire_lock(&db, &Module::default_module(), "other")
			.await
			.expect("distinct key must not contend");
		release_lock(&db, &a).await.expect("release a");
		release_lock(&db, &b).await.expect("release b");
	}

	fn sample_spec(id: &str) -> RolloutSpec {
		sample_loaded_spec(id).spec
	}

	fn sample_loaded_spec(id: &str) -> LoadedRolloutSpec {
		LoadedRolloutSpec {
			path: PathBuf::from(format!("database/rollouts/{id}.toml")),
			frozen_root: None,
			checksum: "sum".to_string(),
			spec: RolloutSpec {
				id: id.to_string(),
				module: default_module_name(),
				name: "test".to_string(),
				source_schema_hash: "src".to_string(),
				target_schema_hash: "tgt".to_string(),
				compatibility: RolloutCompatibility::Phased,
				renames: Vec::new(),
				steps: Vec::new(),
			},
		}
	}

	async fn load_single_row(db: &Surreal<Any>) -> Value {
		let mut resp =
			db.query("SELECT * FROM __rollout LIMIT 1;").await.expect("select __rollout");
		let rows: Vec<Value> = resp.take(0).expect("take rows");
		rows.into_iter().next().expect("one row exists")
	}

	// Regression: CREATE __rollout used to bind started_at as a plain RFC3339 string,
	// which the SCHEMAFULL `datetime` field rejected. Keep the SQL-side `<datetime>`
	// cast so string bindings coerce server-side.
	#[tokio::test]
	async fn create_rollout_record_accepts_rfc3339_started_at() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260417181055__initial_schema");

		create_rollout_record(&db, &loaded, &[], &[], RolloutStatus::Planned, &BTreeMap::new())
			.await
			.expect("create_rollout_record should coerce started_at string to datetime");

		let row = load_single_row(&db).await;
		let started = row
			.get("started_at")
			.and_then(|v| v.as_str())
			.expect("started_at is serialized as a datetime string");
		time::OffsetDateTime::parse(started, &Rfc3339)
			.expect("started_at should round-trip through RFC3339");
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("planned"));
	}

	// Regression: set_rollout_status bound completed_at as Option<String>, which the
	// SCHEMAFULL `option<datetime>` field rejected for the Some(rfc3339) case. The
	// SQL-side `IF $completed_at THEN <datetime> $completed_at ELSE NONE END`
	// pattern must accept both Some(rfc3339) and None.
	#[tokio::test]
	async fn set_rollout_status_accepts_rfc3339_completed_at() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260417181055__complete_path");
		create_rollout_record(
			&db,
			&loaded,
			&[],
			&[],
			RolloutStatus::RunningComplete,
			&BTreeMap::new(),
		)
		.await
		.expect("seed rollout record");

		let completed_at = OffsetDateTime::now_utc().format(&Rfc3339).expect("format rfc3339");
		set_rollout_status(
			&db,
			&loaded.spec.id,
			RolloutStatus::Completed,
			None,
			Some(completed_at),
		)
		.await
		.expect("set_rollout_status should coerce completed_at string to datetime");

		let row = load_single_row(&db).await;
		let completed = row
			.get("completed_at")
			.and_then(|v| v.as_str())
			.expect("completed_at is serialized as a datetime string");
		time::OffsetDateTime::parse(completed, &Rfc3339)
			.expect("completed_at should round-trip through RFC3339");
	}

	// Regression: `completed_at = None` must clear the field to NONE rather than
	// failing the `option<datetime>` coercion with an empty/null placeholder. Also
	// verifies the UPDATE's WHERE clause matched (status transitions planned →
	// running_start), which would silently no-op if the id lookup is broken.
	#[tokio::test]
	async fn set_rollout_status_accepts_none_completed_at() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260417181055__running_path");
		create_rollout_record(&db, &loaded, &[], &[], RolloutStatus::Planned, &BTreeMap::new())
			.await
			.expect("seed rollout record");

		set_rollout_status(&db, &loaded.spec.id, RolloutStatus::RunningStart, None, None)
			.await
			.expect("set_rollout_status with None completed_at should succeed");

		let row = load_single_row(&db).await;
		assert!(
			row.get("completed_at").is_none_or(Value::is_null),
			"completed_at should be NONE/null, got {:?}",
			row.get("completed_at")
		);
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("running_start"));
	}

	// Regression: `WHERE id = $id` against __rollout silently matched zero rows
	// because the record id is a Thing (`__rollout:…`) and the bound string isn't
	// auto-coerced. `load_rollout_record` must find the row it just created.
	#[tokio::test]
	async fn load_rollout_record_finds_created_row() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260417181055__lookup");
		create_rollout_record(&db, &loaded, &[], &[], RolloutStatus::Planned, &BTreeMap::new())
			.await
			.expect("seed rollout record");

		let row = load_rollout_record(&db, &loaded.spec.id)
			.await
			.expect("load_rollout_record query")
			.expect("row must be found by rollout id");
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("planned"));
	}

	// Regression: run_status used to call resp.take::<Vec<serde_json::Value>>(0) which
	// panics over HTTP/CBOR when rows contain SurrealDB datetime values (started_at,
	// completed_at). The fix deserialises via surrealdb_types::Value first and then
	// converts, matching the pattern already used in execute_sql_value.
	//
	// This test exercises the exact SELECT used by run_status against a completed rollout
	// record that has both started_at and completed_at populated.
	#[tokio::test]
	async fn run_status_select_does_not_panic_with_datetime_fields() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260420101627__initial_schema");

		create_rollout_record(&db, &loaded, &[], &[], RolloutStatus::Planned, &BTreeMap::new())
			.await
			.expect("create rollout record");

		let completed_at = OffsetDateTime::now_utc().format(&Rfc3339).expect("format rfc3339");
		set_rollout_status(
			&db,
			&loaded.spec.id,
			RolloutStatus::Completed,
			None,
			Some(completed_at),
		)
		.await
		.expect("set completed status");

		// Replicate the exact query run_status issues, including the datetime fields.
		let mut resp = db
			.query(
				"SELECT id, name, status, started_at, completed_at, last_error, steps \
				 FROM __rollout WHERE record::id(id) = $id ORDER BY started_at DESC;",
			)
			.bind(("id", loaded.spec.id.clone()))
			.await
			.expect("query");

		// Fixed deserialization path (must not panic).
		let raw_rows: Vec<surrealdb_types::Value> = resp.take(0).expect("take raw rows");
		let rows: Vec<Value> =
			raw_rows.into_iter().map(|v| Value::from_value(v).unwrap_or(Value::Null)).collect();

		assert_eq!(rows.len(), 1, "expected one rollout row");
		let row = &rows[0];
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("completed"));
		assert!(
			row.get("started_at").is_some(),
			"started_at must survive the surrealdb_types→serde_json conversion"
		);
		assert!(
			row.get("completed_at").is_some(),
			"completed_at must survive the surrealdb_types→serde_json conversion"
		);
	}

	// Regression: selecting `id` returns the full SurrealDB record id
	// (`__rollout:<id>`), so a retry of the same failed rollout was mistaken for a
	// conflicting rollout. Select the raw record key and verify both same-rollout
	// resumption and different-rollout exclusion.
	#[tokio::test]
	async fn active_rollout_id_allows_same_rollout_resume() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260420101627__active_id_test");

		create_rollout_record(
			&db,
			&loaded,
			&[],
			&[],
			RolloutStatus::RunningStart,
			&BTreeMap::new(),
		)
		.await
		.expect("create rollout record");

		let active =
			load_active_rollout_id(&db).await.expect("load_active_rollout_id must not fail");
		assert_eq!(active.as_deref(), Some(loaded.spec.id.as_str()));
		ensure_no_conflicting_active_rollout(&db, &loaded.spec.id)
			.await
			.expect("the same active rollout must be resumable");
		let err = ensure_no_conflicting_active_rollout(&db, "different_rollout")
			.await
			.expect_err("a different rollout must remain blocked");
		assert!(err.to_string().contains(&loaded.spec.id));
	}

	fn sample_entity(name: &str) -> CatalogEntity {
		CatalogEntity {
			kind: EntityKind::Field,
			scope: Some("person".to_string()),
			name: name.to_string(),
			source_path: format!("database/schema/{name}.surql"),
			statement_hash: format!("stmt-{name}"),
			file_hash: format!("file-{name}"),
			migration: None,
		}
	}

	async fn entity_row_count(db: &Surreal<Any>) -> usize {
		let mut resp = db
			.query("SELECT count() AS c FROM __entity WHERE ns = 'schema' GROUP ALL;")
			.await
			.expect("count __entity");
		let rows: Vec<Value> = resp.take(0).expect("take count rows");
		rows.first().and_then(|v| v.get("c")).and_then(|v| v.as_u64()).unwrap_or(0) as usize
	}

	// Regression for issue #55: complete used to do one HTTP round-trip per
	// managed entity, which hung indefinitely against SurrealDB Cloud once the
	// rollout grew past a handful of DEFINE statements. The batched form must
	// land every entity in a single query and survive a re-run (idempotent).
	#[tokio::test]
	async fn replace_managed_entities_batched_writes_all_entities() {
		let db = connect_mem_db().await;
		let entities: Vec<CatalogEntity> =
			(0..25).map(|i| sample_entity(&format!("col_{i:02}"))).collect();

		replace_managed_entities(&db, &Module::default_module(), &entities, Some("r-1"), "active")
			.await
			.expect("first batched replace");
		assert_eq!(entity_row_count(&db).await, 25, "all entities land on first call");

		// Re-running should still be idempotent — delete-all + recreate via the
		// FOR loop should produce the same row count, not duplicates.
		replace_managed_entities(&db, &Module::default_module(), &entities, Some("r-1"), "active")
			.await
			.expect("second batched replace");
		assert_eq!(entity_row_count(&db).await, 25, "no duplicates on re-run");

		// Empty replacement clears the schema namespace.
		replace_managed_entities(&db, &Module::default_module(), &[], None, "active")
			.await
			.expect("empty replace");
		assert_eq!(entity_row_count(&db).await, 0, "empty entities clears ns=schema");
	}

	fn entities_named(prefix: &str, count: usize) -> Vec<CatalogEntity> {
		(0..count).map(|i| sample_entity(&format!("{prefix}_{i:03}"))).collect()
	}

	fn key_of(entity: &CatalogEntity) -> String {
		entity_key_string(&entity.kind, entity.scope.as_deref(), &entity.name)
	}

	/// `key → updated_at` for the default module's catalog: whether a write
	/// touched a row.
	async fn entity_stamps(db: &Surreal<Any>) -> BTreeMap<String, String> {
		let mut resp = db
			.query("SELECT key, <string> updated_at AS at FROM __entity WHERE ns = 'schema';")
			.await
			.expect("select stamps");
		let rows: Vec<Value> = resp.take(0).expect("take stamps");
		rows.iter()
			.map(|row| {
				(
					string_field_req(row, "key").expect("key"),
					string_field_req(row, "at").expect("at"),
				)
			})
			.collect()
	}

	/// `key → statement_hash` for the default module's catalog.
	async fn stored_statement_hashes(db: &Surreal<Any>) -> BTreeMap<String, String> {
		load_managed_entities(db, &Module::default_module(), None)
			.await
			.expect("load catalog")
			.into_iter()
			.map(|record| (key_of(&record.entity), record.entity.statement_hash))
			.collect()
	}

	async fn stored_catalog(db: &Surreal<Any>) -> Vec<CatalogEntity> {
		load_managed_entities(db, &Module::default_module(), None)
			.await
			.expect("load catalog")
			.into_iter()
			.map(|record| record.entity)
			.collect()
	}

	/// Make every write of `key` into `__entity` fail, to fail a chosen chunk.
	async fn poison_entity_key(db: &Surreal<Any>, key: &str) {
		db.query(format!(
			"DEFINE FIELD OVERWRITE key ON __entity TYPE string ASSERT $value != '{key}';"
		))
		.await
		.expect("poison key")
		.check()
		.expect("poison key");
	}

	async fn lift_poison(db: &Surreal<Any>) {
		db.query("DEFINE FIELD OVERWRITE key ON __entity TYPE string;")
			.await
			.expect("lift poison")
			.check()
			.expect("lift poison");
	}

	// The catalog write is a diff, not a rewrite: a rollout that adds a few
	// tables to a large schema must not rewrite every row. An unchanged catalog
	// writes nothing, and a changed one only what changed.
	#[tokio::test]
	async fn replace_managed_entities_writes_only_the_difference() {
		let db = connect_mem_db().await;
		let module = Module::default_module();
		let old = entities_named("col", 300);
		replace_managed_entities(&db, &module, &old, None, "active").await.expect("seed");
		assert_eq!(entity_row_count(&db).await, 300);

		let before = entity_stamps(&db).await;
		replace_managed_entities(&db, &module, &old, None, "active").await.expect("no-op");
		assert_eq!(entity_stamps(&db).await, before, "an unchanged catalog rewrote rows");

		// 10 modified, 5 removed, 30 added.
		let mut new = old[..295].to_vec();
		for entity in new.iter_mut().take(10) {
			entity.statement_hash = format!("{}-v2", entity.statement_hash);
		}
		new.extend(entities_named("added", 30));
		replace_managed_entities(&db, &module, &new, None, "active").await.expect("apply diff");

		let after = entity_stamps(&db).await;
		assert_eq!(after.len(), 325);
		for entity in &old[10..295] {
			let key = key_of(entity);
			assert_eq!(after.get(&key), before.get(&key), "{key} was rewritten but did not change");
		}
		let mut expected = new;
		expected.sort();
		assert_eq!(stored_catalog(&db).await, expected);
	}

	// The property the old delete-then-create lacked: a catalog write that fails
	// part way must leave every row that was stored before it, and a re-run must
	// converge from wherever it stopped.
	#[tokio::test]
	async fn a_failed_catalog_write_loses_no_row() {
		let db = connect_mem_db().await;
		let module = Module::default_module();
		let old = entities_named("col", 120);
		replace_managed_entities(&db, &module, &old, None, "active").await.expect("seed");

		// Modify 60, drop 20 and add 80. The additions span two chunks, and the
		// second one fails.
		let mut new = old[..100].to_vec();
		for entity in new.iter_mut().take(60) {
			entity.statement_hash = format!("{}-v2", entity.statement_hash);
		}
		new.extend(entities_named("new", 80));
		poison_entity_key(&db, "field:person:new_070").await;

		let err = replace_managed_entities(&db, &module, &new, None, "active")
			.await
			.expect_err("the poisoned chunk must fail the write");
		assert!(format!("{err:#}").contains("writing __entity partition 'schema'"), "{err:#}");

		let stored = stored_statement_hashes(&db).await;
		for entity in &old {
			let key = key_of(entity);
			assert_eq!(
				stored.get(&key),
				Some(&entity.statement_hash),
				"{key} was lost or changed by a write that failed"
			);
		}
		assert!(
			stored.contains_key("field:person:new_000"),
			"the chunk before the failure is kept"
		);
		assert!(!stored.contains_key("field:person:new_070"));

		lift_poison(&db).await;
		replace_managed_entities(&db, &module, &new, None, "active").await.expect("converge");
		let mut expected = new;
		expected.sort();
		assert_eq!(stored_catalog(&db).await, expected);
	}

	#[tokio::test]
	async fn replacing_the_catalog_leaves_other_partitions_alone() {
		let db = connect_mem_db().await;
		db.query(
			"CREATE __entity CONTENT { ns: 'lock', key: 'global', val: { owner: 'x' } }; \
			 CREATE __entity CONTENT { ns: 'sync', key: 'schema/a.surql', val: { hash: 'h' } }; \
			 CREATE __entity CONTENT { ns: 'schema@billing', key: 'table::invoice', val: { state: 'active' } };",
		)
		.await
		.expect("seed other partitions")
		.check()
		.expect("seed other partitions");
		let module = Module::default_module();
		replace_managed_entities(&db, &module, &entities_named("col", 3), None, "active")
			.await
			.expect("replace");
		replace_managed_entities(&db, &module, &[], None, "active").await.expect("replace empty");

		let mut resp = db
			.query("SELECT VALUE ns FROM __entity WHERE ns != 'schema' ORDER BY ns;")
			.await
			.expect("select other partitions");
		let others: Vec<String> = resp.take(0).expect("take partitions");
		assert_eq!(others, vec!["lock", "schema@billing", "sync"]);
	}

	#[tokio::test]
	async fn upsert_managed_entities_never_deletes() {
		let db = connect_mem_db().await;
		let module = Module::default_module();
		let old = entities_named("col", 5);
		replace_managed_entities(&db, &module, &old, None, "active").await.expect("seed");

		let mut changed = old[..2].to_vec();
		changed[0].statement_hash = "changed".to_string();
		changed.push(sample_entity("extra"));
		upsert_managed_entities(&db, &module, &changed, None, "active").await.expect("upsert");

		let stored = stored_statement_hashes(&db).await;
		assert_eq!(stored.len(), 6, "a merge kept every stored row and added one");
		assert_eq!(stored.get(&key_of(&old[0])).map(String::as_str), Some("changed"));
	}

	#[test]
	fn only_transaction_conflicts_are_retried() {
		let structured: anyhow::Error = surrealdb::Error::query(
			"conflict".to_string(),
			surrealdb_types::QueryError::TransactionConflict,
		)
		.into();
		assert!(is_retryable_conflict(&structured));

		let message = anyhow!(
			"There was a problem with the key-value store: Transaction conflict: write \
			 conflict. This transaction can be retried"
		)
		.context("writing __entity partition 'schema'");
		assert!(is_retryable_conflict(&message));

		assert!(!is_retryable_conflict(&anyhow!(
			"Found 'field:person:x' for field `key`, but field must conform to: $value != 'x'"
		)));
	}

	// A failed catalog write leaves the rollout where `repair` can finish it,
	// says so on the record, and `repair` then does.
	#[tokio::test]
	async fn a_failed_catalog_write_keeps_the_rollout_repairable() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260930000000__catalog_write_fails");
		let target = vec![sample_entity("a"), sample_entity("poison")];
		create_rollout_record(
			&db,
			&loaded,
			&[],
			&target,
			RolloutStatus::RunningComplete,
			&BTreeMap::new(),
		)
		.await
		.expect("seed rollout record");
		poison_entity_key(&db, "field:person:poison").await;

		let err = repair_inner(&db, &loaded).await.expect_err("the catalog write must fail");
		let hint = "surrealkit rollout repair 20260930000000__catalog_write_fails";
		assert!(format!("{err:#}").contains(hint), "{err:#}");
		let row = load_single_row(&db).await;
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("running_complete"));
		let last_error = row.get("last_error").and_then(|v| v.as_str()).unwrap_or_default();
		assert!(last_error.contains(hint), "last_error was {last_error:?}");

		lift_poison(&db).await;
		repair_inner(&db, &loaded).await.expect("repair after the fault clears");
		let row = load_single_row(&db).await;
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("completed"));
		assert_eq!(entity_row_count(&db).await, 2);
	}

	// A catalog wiped by a release before 1.0.0-beta.4 is put back from the
	// rollout this one builds on, rather than recorded as an empty rollback source.
	#[tokio::test]
	async fn start_restores_a_wiped_catalog_from_its_predecessor() {
		let db = connect_mem_db().await;
		let mut predecessor = sample_loaded_spec("20260929000000__predecessor");
		predecessor.spec.target_schema_hash = "after_predecessor".to_string();
		let recorded = vec![sample_entity("a"), sample_entity("b")];
		create_rollout_record(
			&db,
			&predecessor,
			&[],
			&recorded,
			RolloutStatus::Completed,
			&BTreeMap::new(),
		)
		.await
		.expect("seed predecessor");

		let empty = CatalogSnapshot {
			version: 2,
			entities: Vec::new(),
			operations: Vec::new(),
		};
		let mut next = sample_loaded_spec("20260930000000__next");
		next.spec.source_schema_hash = "after_predecessor".to_string();
		let restored = restore_wiped_catalog(&db, &next, &empty).await.expect("restore");
		assert_eq!(restored.as_deref(), Some(recorded.as_slice()));
		assert_eq!(entity_row_count(&db).await, 2);

		// A catalog that is not empty is left as it is.
		let live = CatalogSnapshot {
			version: 2,
			entities: vec![sample_entity("a")],
			operations: Vec::new(),
		};
		assert!(restore_wiped_catalog(&db, &next, &live).await.expect("live").is_none());

		// Nothing completed here ends where this rollout starts: a first rollout
		// legitimately starts from an empty catalog.
		let mut first = sample_loaded_spec("20260930000001__first");
		first.spec.source_schema_hash = "unrelated".to_string();
		assert!(restore_wiped_catalog(&db, &first, &empty).await.expect("first").is_none());
	}

	// Issue #55: when `complete` hangs after executing all SQL steps,
	// `__rollout.status` stays at `running_complete`. `run_repair` heals the
	// metadata transition (replace_managed_entities + status flip) without
	// re-running any SQL.
	#[tokio::test]
	async fn repair_heals_running_complete() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260522000000__repair_complete_path");
		let target_entities = vec![sample_entity("a"), sample_entity("b")];

		create_rollout_record(
			&db,
			&loaded,
			&[],
			&target_entities,
			RolloutStatus::RunningComplete,
			&BTreeMap::new(),
		)
		.await
		.expect("seed rollout record");

		repair_inner(&db, &loaded).await.expect("repair_inner should succeed");

		let row = load_single_row(&db).await;
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("completed"));
		assert!(
			row.get("completed_at").and_then(|v| v.as_str()).is_some(),
			"completed_at populated after repair",
		);
		assert_eq!(entity_row_count(&db).await, 2, "target_entities materialised");
	}

	// Repair on a `running_rollback` rollout flips it to `rolled_back` and
	// restores `source_entities`.
	#[tokio::test]
	async fn repair_heals_running_rollback() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260522000001__repair_rollback_path");
		let source_entities = vec![sample_entity("old_a")];

		create_rollout_record(
			&db,
			&loaded,
			&source_entities,
			&[sample_entity("new_a")],
			RolloutStatus::RunningRollback,
			&BTreeMap::new(),
		)
		.await
		.expect("seed rollout record");

		repair_inner(&db, &loaded).await.expect("repair_inner should succeed");

		let row = load_single_row(&db).await;
		assert_eq!(row.get("status").and_then(|v| v.as_str()), Some("rolled_back"));
		assert_eq!(entity_row_count(&db).await, 1, "source_entities materialised");
	}

	// Repair refuses to touch rollouts that are not in an intermediate state
	// so the user can't accidentally clobber a clean record.
	#[tokio::test]
	async fn repair_refuses_planned_rollout() {
		let db = connect_mem_db().await;
		let loaded = sample_loaded_spec("20260522000002__repair_planned_rejected");
		create_rollout_record(&db, &loaded, &[], &[], RolloutStatus::Planned, &BTreeMap::new())
			.await
			.expect("seed rollout record");

		let err = repair_inner(&db, &loaded).await.expect_err("planned is not repairable");
		assert!(err.to_string().contains("not in a repairable state"), "got: {err}",);
	}

	// ---- transaction conflicts on the bookkeeping --------------------------------

	fn kv_conflict() -> anyhow::Error {
		anyhow!(
			"There was a problem with the key-value store: Transaction conflict: Transaction \
			 exceeded the maximum number of retry attempts 2. This transaction can be retried"
		)
	}

	#[tokio::test(start_paused = true)]
	async fn bookkeeping_retries_a_conflict_until_it_clears() {
		let attempts = std::sync::atomic::AtomicU32::new(0);
		let value = retry_conflicts("test", || async {
			let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
			if attempt < 3 {
				Err(kv_conflict())
			} else {
				Ok(attempt)
			}
		})
		.await
		.expect("the third attempt succeeds");
		assert_eq!(value, 3);
	}

	#[tokio::test(start_paused = true)]
	async fn bookkeeping_gives_up_on_a_conflict_that_does_not_clear() {
		let attempts = std::sync::atomic::AtomicU32::new(0);
		let err = retry_conflicts("test", || async {
			attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			Err::<(), _>(kv_conflict())
		})
		.await
		.expect_err("a conflict on every attempt is returned");
		assert!(is_retryable_conflict(&err), "{err:#}");
		assert_eq!(attempts.into_inner(), CONFLICT_ATTEMPTS);
	}

	#[tokio::test(start_paused = true)]
	async fn bookkeeping_does_not_retry_other_errors() {
		let attempts = std::sync::atomic::AtomicU32::new(0);
		retry_conflicts("test", || async {
			attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			Err::<(), _>(anyhow!("Parse error: Unexpected token `;`"))
		})
		.await
		.expect_err("the error is returned");
		assert_eq!(attempts.into_inner(), 1);
	}

	#[test]
	fn conflict_backoff_doubles_with_up_to_half_again_of_jitter() {
		for (attempt, base_ms) in [(1, 200), (2, 400), (5, 3200)] {
			let wait = conflict_backoff(attempt);
			let base = Duration::from_millis(base_ms);
			assert!(wait >= base && wait <= base.mul_f64(1.5), "attempt {attempt}: {wait:?}");
		}
	}

	// Containers reuse pids, so `surrealkit/<pid>` alone was the same owner for
	// every CI run, and one run could release another's lock.
	#[tokio::test]
	async fn each_acquisition_is_its_own_owner() {
		let db = connect_mem_db().await;
		let module = Module::default_module();
		let a = acquire_lock(&db, &module, "one").await.expect("one");
		let b = acquire_lock(&db, &module, "two").await.expect("two");
		assert_ne!(a.owner, b.owner);
		let pid = format!("/{}/", std::process::id());
		assert!(a.owner.contains(&pid) && b.owner.contains(&pid), "{} {}", a.owner, b.owner);
		release_lock(&db, &a).await.expect("release one");
		release_lock(&db, &b).await.expect("release two");
	}

	// An attempt can commit and still report a conflict. The retry then finds the
	// lock held, and has to recognise the holder as itself.
	#[tokio::test]
	async fn a_lock_an_earlier_attempt_took_counts_as_acquired() {
		let db = connect_mem_db().await;
		let token = LockToken {
			ns: Module::default_module().partition(Partition::Lock),
			key: "global".to_string(),
			owner: lock_owner_id(),
		};
		take_lock(&db, &token).await.expect("the attempt that committed");

		let held = resolve_failed_acquire(&db, token.clone(), anyhow!("unique index violation"))
			.await
			.expect("our own lock is ours");
		assert_eq!(held.owner, token.owner);

		let other = LockToken {
			owner: lock_owner_id(),
			..token.clone()
		};
		let err = resolve_failed_acquire(&db, other, anyhow!("unique index violation"))
			.await
			.expect_err("someone else's lock is not");
		let message = format!("{err:#}");
		assert!(message.contains("holds the 'global' lock"), "{message}");
		assert!(message.contains("ns = 'lock' AND key = 'global'"), "{message}");
		release_lock(&db, &token).await.expect("release");
	}

	#[tokio::test]
	async fn a_failed_release_after_a_failed_run_keeps_the_runs_error() {
		let db = connect_mem_db().await;
		let token = acquire_lock(&db, &Module::default_module(), "global").await.expect("acquire");
		let result: Result<()> = finish_locked(&db, &token, Err(anyhow!("the step failed"))).await;
		assert_eq!(result.unwrap_err().to_string(), "the step failed");
		assert!(
			lock_holder(&db, &token.ns, "global").await.expect("holder").is_none(),
			"the lock is released when the work fails"
		);
		let ok = finish_locked(&db, &token, Ok(7)).await.expect("nothing left to release");
		assert_eq!(ok, 7);
	}

	// ---- start, complete and repair after a run that stopped part way ------------

	fn spec_with_one_start_step(id: &str) -> LoadedRolloutSpec {
		let mut loaded = sample_loaded_spec(id);
		loaded.spec.steps.push(RolloutStep::run_sql("expand", RolloutPhase::Start, "RETURN 1;"));
		loaded
	}

	async fn log_step(db: &Surreal<Any>, id: &str, phase: &str, status: &str) {
		let entry = serde_json::json!({
			"step_id": "expand", "phase": phase, "kind": "run_sql", "status": status
		});
		store_rollout_steps(db, id, vec![entry]).await.expect("store step log");
	}

	async fn seed(db: &Surreal<Any>, loaded: &LoadedRolloutSpec, status: RolloutStatus) {
		create_rollout_record(db, loaded, &[], &[], status, &BTreeMap::new())
			.await
			.expect("seed rollout record");
	}

	async fn start_again(db: &Surreal<Any>, loaded: &LoadedRolloutSpec) -> Result<()> {
		let vars = TemplateVars::default();
		let ctx = StepContext::new(&vars, None, None);
		let empty = CatalogSnapshot {
			version: 2,
			entities: Vec::new(),
			operations: Vec::new(),
		};
		start_inner(
			db,
			loaded,
			&empty,
			&TargetCatalog::Full(empty.clone()),
			|| Ok(Vec::new()),
			&ctx,
		)
		.await
	}

	async fn status_and_updated_at(db: &Surreal<Any>) -> (String, String) {
		let row = load_single_row(db).await;
		(string_field(&row, "status").unwrap_or_default(), row["updated_at"].to_string())
	}

	// Start used to write `running_start` and then `ready_to_complete` again on a
	// finished start, and a conflict between the two writes stranded it.
	#[tokio::test]
	async fn start_leaves_a_rollout_that_is_ready_to_complete_alone() {
		let db = connect_mem_db().await;
		let loaded = spec_with_one_start_step("20261103000000__ready");
		seed(&db, &loaded, RolloutStatus::ReadyToComplete).await;
		log_step(&db, &loaded.spec.id, "start", "completed").await;
		let before = status_and_updated_at(&db).await;

		start_again(&db, &loaded).await.expect("start on a finished start is a no-op");
		assert_eq!(status_and_updated_at(&db).await, before, "start wrote to the record");
		assert!(
			lock_holder(&db, "lock", "global").await.expect("holder").is_none(),
			"the lock was not released"
		);
	}

	#[tokio::test]
	async fn start_refuses_a_rollout_that_is_completing() {
		let db = connect_mem_db().await;
		let loaded = spec_with_one_start_step("20261103000001__completing");
		seed(&db, &loaded, RolloutStatus::RunningComplete).await;

		let err = start_again(&db, &loaded).await.expect_err("completing must not restart");
		assert!(format!("{err:#}").contains("rollout complete"), "{err:#}");
		assert_eq!(status_and_updated_at(&db).await.0, "running_complete");
	}

	#[tokio::test]
	async fn complete_refuses_a_rollout_whose_start_did_not_finish() {
		let db = connect_mem_db().await;
		let loaded = spec_with_one_start_step("20261103000002__half_started");
		seed(&db, &loaded, RolloutStatus::Failed).await;
		log_step(&db, &loaded.spec.id, "start", "failed").await;
		let vars = TemplateVars::default();
		let ctx = StepContext::new(&vars, None, None);

		let err = complete_inner(&db, &loaded, &ctx).await.expect_err("start did not finish");
		assert!(format!("{err:#}").contains("rollout start"), "{err:#}");
		assert_eq!(status_and_updated_at(&db).await.0, "failed");

		// Every start step ran, and only the final status write failed.
		log_step(&db, &loaded.spec.id, "start", "completed").await;
		complete_inner(&db, &loaded, &ctx).await.expect("a finished start completes");
		assert_eq!(status_and_updated_at(&db).await.0, "completed");
	}

	#[tokio::test]
	async fn repair_finishes_a_start_whose_steps_all_ran() {
		let db = connect_mem_db().await;
		let loaded = spec_with_one_start_step("20261103000003__start_ran");
		seed(&db, &loaded, RolloutStatus::RunningStart).await;
		log_step(&db, &loaded.spec.id, "start", "completed").await;

		repair_inner(&db, &loaded).await.expect("repair");
		assert_eq!(status_and_updated_at(&db).await.0, "ready_to_complete");
	}

	#[tokio::test]
	async fn repair_fails_a_start_that_stopped_part_way() {
		let db = connect_mem_db().await;
		let loaded = spec_with_one_start_step("20261103000004__start_stopped");
		seed(&db, &loaded, RolloutStatus::RunningStart).await;
		log_step(&db, &loaded.spec.id, "start", "running").await;

		repair_inner(&db, &loaded).await.expect("repair");
		assert_eq!(status_and_updated_at(&db).await.0, "failed");
	}

	// The record is addressed by its id, so the bookkeeping reads and writes the
	// one row and leaves every other rollout's row alone.
	#[tokio::test]
	async fn bookkeeping_touches_only_its_own_rollout() {
		let db = connect_mem_db().await;
		let mine = sample_loaded_spec("20261103000005__mine");
		let other = sample_loaded_spec("20261103000006__other");
		seed(&db, &mine, RolloutStatus::Planned).await;
		seed(&db, &other, RolloutStatus::Planned).await;

		set_rollout_status(&db, &mine.spec.id, RolloutStatus::RunningStart, None, None)
			.await
			.expect("status");
		log_step(&db, &mine.spec.id, "start", "completed").await;

		let row = load_rollout_record(&db, &mine.spec.id).await.expect("load").expect("mine");
		assert_eq!(string_field(&row, "status").as_deref(), Some("running_start"));
		let other_row =
			load_rollout_record(&db, &other.spec.id).await.expect("load").expect("other");
		assert_eq!(string_field(&other_row, "status").as_deref(), Some("planned"));
		assert_eq!(load_rollout_steps(&db, &other.spec.id).await.expect("steps"), Some(Vec::new()));
		assert!(load_rollout_record(&db, "missing").await.expect("load").is_none());
	}

	/// A manifest planned elsewhere records foreign paths. They have to be mapped
	/// onto this project's canonical keys before anything executes.
	#[test]
	fn manifest_paths_are_canonicalised_against_the_project() {
		let files = vec![
			SchemaFile {
				path: "schema/014-sku.surql".to_string(),
				sql: String::new(),
				hash: "a".to_string(),
			},
			SchemaFile {
				path: "modules/billing/schema/plan.surql".to_string(),
				sql: String::new(),
				hash: "b".to_string(),
			},
		];
		let mut spec = sample_spec("20260911194216__sku_on_hand");
		spec.steps = vec![RolloutStep::apply_files(
			"apply_expand_schema",
			RolloutPhase::Start,
			vec![
				"/database/schema/014-sku.surql".to_string(),
				"/database/modules/billing/schema/plan.surql".to_string(),
			],
		)];

		let prefixes = canonicalise_manifest_paths(&mut spec, &files);
		assert_eq!(prefixes, vec!["/database".to_string()]);

		let RolloutAction::ApplyFiles {
			files: rewritten,
		} = &spec.steps[0].action
		else {
			panic!("expected an apply_files step");
		};
		assert_eq!(
			rewritten,
			&vec![
				FileRef::from("schema/014-sku.surql"),
				FileRef::from("modules/billing/schema/plan.surql"),
			],
			"each path must land on its own canonical key"
		);
	}

	/// The decoy the old stripping loop walked into: a module file and a
	/// default-module file sharing a name. Stripping leading segments until
	/// something existed resolved `modules/billing/schema/x.surql` onto
	/// `schema/x.surql` and applied the wrong DDL.
	#[test]
	fn a_module_path_does_not_collapse_onto_the_default_module() {
		let files = vec![
			SchemaFile {
				path: "schema/x.surql".to_string(),
				sql: String::new(),
				hash: "a".to_string(),
			},
			SchemaFile {
				path: "modules/billing/schema/x.surql".to_string(),
				sql: String::new(),
				hash: "b".to_string(),
			},
		];
		let mut spec = sample_spec("20260911194216__module");
		spec.steps = vec![RolloutStep::apply_files(
			"apply_expand_schema",
			RolloutPhase::Start,
			vec!["/database/modules/billing/schema/x.surql".to_string()],
		)];

		canonicalise_manifest_paths(&mut spec, &files);
		let RolloutAction::ApplyFiles {
			files: rewritten,
		} = &spec.steps[0].action
		else {
			panic!("expected an apply_files step");
		};
		assert_eq!(
			rewritten,
			&vec![FileRef::from("modules/billing/schema/x.surql")],
			"the longest canonical match wins, so the module file stays the module file"
		);
	}

	/// A path this project has no file for is left as recorded, so the step fails
	/// naming what the manifest actually asked for.
	#[test]
	fn an_unmatched_path_is_left_alone() {
		let files = vec![SchemaFile {
			path: "schema/a.surql".to_string(),
			sql: String::new(),
			hash: "a".to_string(),
		}];
		let mut spec = sample_spec("20260911194216__missing");
		spec.steps = vec![RolloutStep::apply_files(
			"apply_expand_schema",
			RolloutPhase::Start,
			vec!["/database/schema/gone.surql".to_string()],
		)];

		let prefixes = canonicalise_manifest_paths(&mut spec, &files);
		assert!(prefixes.is_empty(), "nothing matched, so no prefix was recovered");
		let RolloutAction::ApplyFiles {
			files: rewritten,
		} = &spec.steps[0].action
		else {
			panic!("expected an apply_files step");
		};
		assert_eq!(rewritten, &vec![FileRef::from("/database/schema/gone.surql")]);
	}

	// ---- sequences, redacted secrets (#93) -------------------------------------

	fn changed(kind: EntityKind, scope: Option<&str>, name: &str) -> CatalogChange {
		let entity = |hash: &str| CatalogEntity {
			kind: kind.clone(),
			scope: scope.map(str::to_string),
			name: name.to_string(),
			source_path: "schema/x.surql".to_string(),
			statement_hash: hash.to_string(),
			file_hash: hash.to_string(),
			migration: None,
		};
		CatalogChange {
			old: entity("a"),
			new: entity("b"),
		}
	}

	#[test]
	fn a_changed_sequence_needs_no_opt_in_unless_it_says_overwrite() {
		let diff = CatalogDiff {
			modified: vec![changed(EntityKind::Sequence, None, "order_no")],
			..CatalogDiff::default()
		};
		validate_autoplan(&diff, false, &BTreeSet::new(), &BTreeSet::new())
			.expect("a sequence applied with IF NOT EXISTS changes nothing to roll back");
		let err = validate_autoplan(
			&diff,
			false,
			&BTreeSet::from(["order_no".to_string()]),
			&BTreeSet::new(),
		)
		.expect_err("an OVERWRITE sequence resets the counter, so it stays gated");
		assert!(err.to_string().contains("1 modified entity"), "{err}");
	}

	#[test]
	fn plan_leaves_unrestorable_kinds_out_of_the_rollback_step() {
		let diff = CatalogDiff {
			modified: vec![
				changed(EntityKind::Field, Some("person"), "name"),
				changed(EntityKind::Sequence, None, "order_no"),
				changed(EntityKind::User, Some("DATABASE"), "app"),
				changed(EntityKind::Access, Some("DATABASE"), "account"),
				changed(EntityKind::Model, None, "ml::scorer<1.0.0>"),
			],
			..CatalogDiff::default()
		};
		let empty = SchemaSnapshot {
			version: 1,
			files: Vec::new(),
		};
		let spec = build_rollout_spec(
			"20260101000000__x",
			"x",
			&[],
			&FileDiff::default(),
			&diff,
			&empty,
			&empty,
		)
		.expect("build rollout");
		let restored: Vec<&EntityKey> = spec
			.steps
			.iter()
			.flat_map(|step| match &step.action {
				RolloutAction::RestoreDefinitions {
					entities,
				} => entities.iter().collect(),
				_ => Vec::new(),
			})
			.collect();
		assert_eq!(restored.len(), 1);
		assert_eq!(restored[0].kind, EntityKind::Field);
	}

	#[test]
	fn unrestorable_explains_sequences_and_redacted_secrets() {
		let key = |kind| EntityKey {
			kind,
			scope: None,
			name: "x".to_string(),
		};
		assert!(
			unrestorable(&key(EntityKind::Sequence), Some("DEFINE SEQUENCE x START 1")).is_some()
		);
		assert!(
			unrestorable(
				&key(EntityKind::User),
				Some("DEFINE USER x ON DATABASE PASSHASH '[REDACTED]'")
			)
			.is_some()
		);
		assert!(
			unrestorable(&key(EntityKind::Field), Some("DEFINE FIELD x ON t TYPE string"))
				.is_none()
		);
		assert!(unrestorable(&key(EntityKind::Access), None).is_some());
		assert!(unrestorable(&key(EntityKind::Model), None).is_some());
		assert!(unrestorable(&key(EntityKind::Field), None).is_none());
	}

	async fn next_order_no(db: &Surreal<Any>) -> i64 {
		let mut res =
			db.query("RETURN sequence::nextval('order_no');").await.unwrap().check().unwrap();
		let value: Option<i64> = res.take(0).unwrap();
		value.expect("nextval")
	}

	#[tokio::test]
	async fn rollout_steps_do_not_rewind_a_sequence() {
		let db = connect_mem_db().await;
		db.query("DEFINE SEQUENCE order_no BATCH 1 START 1;").await.unwrap().check().unwrap();
		assert_eq!([next_order_no(&db).await, next_order_no(&db).await], [1, 2]);

		let spec = RolloutSpec::builder("20260101000000__seq")
			.step(RolloutStep::apply_schema(
				"reapply",
				RolloutPhase::Start,
				"DEFINE SEQUENCE order_no BATCH 1 START 1;\nDEFINE TABLE invoice SCHEMALESS;",
			))
			.build();
		let rollout = Rollout::new(spec, &[]);
		rollout.start(&db).await.expect("start");
		assert_eq!(next_order_no(&db).await, 3, "apply_schema rewound the sequence");
		rollout.complete(&db).await.expect("complete");
		assert_eq!(next_order_no(&db).await, 4);
	}

	#[tokio::test]
	async fn rollback_skips_sequences_and_redacted_users_instead_of_failing() {
		// A manifest planned before beta.6 can list a sequence or a model (never
		// captured, so rollback used to fail with "no captured definition") and a
		// user (captured as PASSHASH '[REDACTED]', which rollback used to re-apply).
		let db = connect_mem_db().await;
		db.query(
			"DEFINE SEQUENCE order_no BATCH 1 START 1;\n\
			 DEFINE USER app ON DATABASE PASSWORD 'first' ROLES VIEWER;\n\
			 DEFINE TABLE person SCHEMAFULL;\n\
			 DEFINE FIELD name ON person TYPE string;",
		)
		.await
		.unwrap()
		.check()
		.unwrap();
		assert_eq!(next_order_no(&db).await, 1);

		let restore = vec![
			EntityKey {
				kind: EntityKind::Sequence,
				scope: None,
				name: "order_no".to_string(),
			},
			EntityKey {
				kind: EntityKind::User,
				scope: Some("DATABASE".to_string()),
				name: "app".to_string(),
			},
			EntityKey {
				kind: EntityKind::Model,
				scope: None,
				name: "ml::scorer<1.0.0>".to_string(),
			},
			EntityKey {
				kind: EntityKind::Field,
				scope: Some("person".to_string()),
				name: "name".to_string(),
			},
		];
		let spec = RolloutSpec::builder("20260101000000__legacy_restore")
			.step(RolloutStep::apply_schema(
				"modify",
				RolloutPhase::Start,
				"DEFINE FIELD name ON person TYPE option<string>;",
			))
			.step(RolloutStep::restore_definitions("restore", RolloutPhase::Rollback, restore))
			.build();
		let rollout = Rollout::new(spec, &[]);
		rollout.start(&db).await.expect("start");
		rollout.rollback(&db).await.expect("rollback must skip what it cannot restore");

		let status = rollout.status(&db).await.unwrap().expect("record");
		assert_eq!(status.status, Some(RolloutStatus::RolledBack));
		// The field it could restore, it did.
		let mut res = db.query("INFO FOR TABLE person;").await.unwrap();
		let info: Option<serde_json::Value> = res.take(0).unwrap();
		let field = info.unwrap()["fields"]["name"].as_str().unwrap().to_string();
		assert!(field.contains("TYPE string"), "{field}");
		// And the sequence kept counting.
		assert_eq!(next_order_no(&db).await, 2);
	}

	// ---- restoring each kind -------------------------------------------------

	/// Where `INFO` lists an entity, written out by hand so the test does not
	/// share `capture_definitions`' idea of it.
	struct Listed {
		table: Option<&'static str>,
		section: &'static str,
		key: &'static str,
	}

	const fn in_db(section: &'static str, key: &'static str) -> Listed {
		Listed {
			table: None,
			section,
			key,
		}
	}

	const fn on_table(table: &'static str, section: &'static str, key: &'static str) -> Listed {
		Listed {
			table: Some(table),
			section,
			key,
		}
	}

	async fn listed_definition(db: &Surreal<Any>, listed: &Listed) -> Option<String> {
		let query = match listed.table {
			Some(table) => db.query("INFO FOR TABLE $t;").bind(("t", table.to_string())),
			None => db.query("INFO FOR DB;"),
		};
		let mut res = query.await.unwrap().check().unwrap();
		let info: Option<serde_json::Value> = res.take(0).unwrap();
		Some(info?.get(listed.section)?.get(listed.key)?.as_str()?.to_string())
	}

	async fn experimental_db() -> Surreal<Any> {
		let db = crate::test_db::fresh_experimental("rollout_test").await;
		db.query(crate::scaffold::DEFAULT_SETUP).await.unwrap().check().unwrap();
		db
	}

	/// Define `before`, have a rollout apply `after` over it, roll back, and check
	/// that each of `listed` reads as it did before the rollout.
	///
	/// The rollback step names the entities the way a planned manifest does, by
	/// parsing `after` with the catalog parser. Skips, saying so on stderr like
	/// the integration tests do, when a server refuses `before` for want of an
	/// experimental feature.
	#[expect(clippy::print_stderr)]
	async fn assert_rolls_back(db: &Surreal<Any>, before: &str, after: &str, listed: &[Listed]) {
		if let Err(err) = db.query(before).await.and_then(|res| res.check()) {
			let msg = err.to_string();
			if crate::test_db::is_remote()
				&& (msg.contains("experimental") || msg.contains("not enabled"))
			{
				eprintln!(
					"SKIP: the server at SURREALKIT_TEST_URL refused {before:?}. Start it with \
					 --allow-experimental=files,surrealism to run this test: {msg}"
				);
				return;
			}
			panic!("defining {before:?}: {msg}");
		}

		let file = SchemaFile {
			path: "schema/modified.surql".to_string(),
			hash: "h".to_string(),
			sql: after.to_string(),
		};
		let (entities, _) =
			crate::schema_state::parse_schema_statements(&file, false).expect("parse after");
		assert_eq!(entities.len(), listed.len(), "one Listed per statement in {after:?}");
		let restore: Vec<EntityKey> = entities.iter().map(CatalogEntity::key).collect();

		let mut original = Vec::new();
		for entry in listed {
			let definition = listed_definition(db, entry).await;
			original.push(definition.unwrap_or_else(|| panic!("{} is not listed", entry.key)));
		}

		let spec = RolloutSpec::builder("20260101000000__modify")
			.step(RolloutStep::apply_schema("modify", RolloutPhase::Start, after))
			.step(RolloutStep::restore_definitions("restore", RolloutPhase::Rollback, restore))
			.build();
		let rollout = Rollout::new(spec, &[]);
		rollout.start(db).await.expect("start");
		for (entry, original) in listed.iter().zip(&original) {
			let modified = listed_definition(db, entry).await;
			assert_ne!(modified.as_ref(), Some(original), "start did not modify {}", entry.key);
		}

		rollout.rollback(db).await.expect("rollback");
		for (entry, original) in listed.iter().zip(&original) {
			let restored = listed_definition(db, entry).await;
			assert_eq!(restored.as_ref(), Some(original), "rollback did not restore {}", entry.key);
		}
		let status = rollout.status(db).await.unwrap().expect("record");
		assert_eq!(status.status, Some(RolloutStatus::RolledBack));
	}

	#[tokio::test]
	async fn rollback_restores_a_modified_api() {
		// Listed by path, without the quotes the catalog keeps and without a
		// trailing slash.
		assert_rolls_back(
			&connect_mem_db().await,
			"DEFINE API \"/users/:id\" FOR get THEN { RETURN { status: 200, body: 'v1' }; };\n\
			 DEFINE API '/health/' FOR get THEN { RETURN { status: 200 }; };",
			"DEFINE API \"/users/:id\" FOR get THEN { RETURN { status: 200, body: 'v2' }; };\n\
			 DEFINE API '/health/' FOR get, post THEN { RETURN { status: 204 }; };",
			&[in_db("apis", "/users/:id"), in_db("apis", "/health")],
		)
		.await;
	}

	#[tokio::test]
	async fn rollback_restores_a_modified_bucket() {
		assert_rolls_back(
			&experimental_db().await,
			"DEFINE BUCKET `odd-bucket` BACKEND \"memory\" COMMENT 'v1';",
			"DEFINE BUCKET `odd-bucket` BACKEND \"memory\" COMMENT 'v2';",
			&[in_db("buckets", "odd-bucket")],
		)
		.await;
	}

	#[tokio::test]
	async fn rollback_restores_a_modified_config() {
		// Listed as `GraphQL` and `API`, and as `GRAPHQL TABLES ...` with no
		// `DEFINE CONFIG`, which the capture has to put back.
		assert_rolls_back(
			&connect_mem_db().await,
			"DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO;\n\
			 DEFINE CONFIG API PERMISSIONS FULL;",
			"DEFINE CONFIG GRAPHQL TABLES NONE FUNCTIONS NONE;\n\
			 DEFINE CONFIG API PERMISSIONS NONE;",
			&[in_db("configs", "GraphQL"), in_db("configs", "API")],
		)
		.await;
	}

	#[tokio::test]
	async fn rollback_restores_a_modified_module() {
		let db = experimental_db().await;
		// 4.0 calls a module an extension and, when it cannot read the archive,
		// requires its DIGEST.
		let define = |comment: &str| {
			format!(
				"DEFINE MODULE mod::demo FROM f\"modules:/demo.surli\" UNSIGNED DIGEST \
				 'sha256:{}' COMMENT '{comment}';",
				"0".repeat(64)
			)
		};
		let listed = in_db("extensions", "ext::demo");
		assert_rolls_back(
			&db,
			&format!("DEFINE BUCKET modules BACKEND \"memory\";\n{}", define("v1")),
			&define("v2"),
			&[listed],
		)
		.await;
	}

	#[tokio::test]
	async fn rollback_restores_a_modified_function_and_param() {
		// Listed as `greet` and `env`. The catalog's `fn::greet` and `$env` never
		// matched, so these failed with "no captured definition" too.
		assert_rolls_back(
			&connect_mem_db().await,
			"DEFINE FUNCTION fn::greet($n: string) { RETURN 'hi ' + $n; };\n\
			 DEFINE PARAM $env VALUE 'dev';",
			"DEFINE FUNCTION fn::greet($n: string) { RETURN 'hello ' + $n; };\n\
			 DEFINE PARAM $env VALUE 'prod';",
			&[in_db("functions", "greet"), in_db("params", "env")],
		)
		.await;
	}

	#[tokio::test]
	async fn rollback_restores_entities_on_a_quoted_table() {
		// The catalog records `` `foo--bar` `` with its quotes, which the capture
		// used to wrap in a second pair. Tables, indexes and events are listed
		// unquoted, and fields in backticks however they were written.
		assert_rolls_back(
			&connect_mem_db().await,
			"DEFINE TABLE `foo--bar` SCHEMALESS COMMENT 'v1';\n\
			 DEFINE FIELD `first-name` ON `foo--bar` TYPE string;\n\
			 DEFINE FIELD ⟨last-name⟩ ON ⟨foo--bar⟩ TYPE string;\n\
			 DEFINE INDEX `by-first` ON `foo--bar` FIELDS `first-name`;\n\
			 DEFINE EVENT `on-change` ON `foo--bar` WHEN true THEN {};",
			"DEFINE TABLE `foo--bar` SCHEMALESS COMMENT 'v2';\n\
			 DEFINE FIELD `first-name` ON `foo--bar` TYPE option<string>;\n\
			 DEFINE FIELD ⟨last-name⟩ ON ⟨foo--bar⟩ TYPE option<string>;\n\
			 DEFINE INDEX `by-first` ON `foo--bar` FIELDS `first-name` UNIQUE;\n\
			 DEFINE EVENT `on-change` ON `foo--bar` WHEN false THEN {};",
			&[
				in_db("tables", "foo--bar"),
				on_table("foo--bar", "fields", "`first-name`"),
				on_table("foo--bar", "fields", "`last-name`"),
				on_table("foo--bar", "indexes", "by-first"),
				on_table("foo--bar", "events", "on-change"),
			],
		)
		.await;
	}

	#[test]
	fn info_entry_matches_each_kind_the_way_info_keys_it() {
		let listed: serde_json::Map<String, Value> = serde_json::from_value(serde_json::json!({
			"/users/:id": "api",
			"/health": "health",
			"odd-bucket": "bucket",
			"GraphQL": "graphql",
			"mod::demo": "module",
			"greet": "function",
			"env": "param",
			"`last-name`": "field",
			"name": "plain field",
		}))
		.unwrap();
		let find = |kind, name| info_entry(&listed, &kind, name);
		assert_eq!(find(EntityKind::Api, "\"/users/:id\""), Some("api"));
		assert_eq!(find(EntityKind::Api, "'/health/'"), Some("health"));
		assert_eq!(find(EntityKind::Bucket, "`odd-bucket`"), Some("bucket"));
		assert_eq!(find(EntityKind::Bucket, "⟨odd-bucket⟩"), Some("bucket"));
		assert_eq!(find(EntityKind::Config, "GRAPHQL"), Some("graphql"));
		assert_eq!(find(EntityKind::Config, "graphql"), Some("graphql"));
		assert_eq!(find(EntityKind::Module, "mod::demo"), Some("module"));
		assert_eq!(find(EntityKind::Function, "fn::greet"), Some("function"));
		assert_eq!(find(EntityKind::Param, "$env"), Some("param"));
		assert_eq!(find(EntityKind::Field, "⟨last-name⟩"), Some("field"));
		assert_eq!(find(EntityKind::Field, "`last-name`"), Some("field"));
		assert_eq!(find(EntityKind::Field, "⟨name⟩"), Some("plain field"));
		assert_eq!(find(EntityKind::Bucket, "missing"), None);
	}

	#[test]
	fn names_unquote_the_way_surrealdb_reads_them() {
		assert_eq!(unquote_ident("`foo--bar`"), "foo--bar");
		assert_eq!(unquote_ident("⟨foo--bar⟩"), "foo--bar");
		assert_eq!(unquote_ident(r"`a\`b`"), "a`b");
		assert_eq!(unquote_ident(r"⟨a\⟩b⟩"), "a⟩b");
		assert_eq!(unquote_ident("plain"), "plain");
		assert_eq!(unquote_string("\"/users/:id\""), "/users/:id");
		assert_eq!(unquote_string("'/a'"), "/a");
		assert_eq!(quote_ident("a`b"), r"`a\`b`");
	}

	#[test]
	fn a_captured_config_gets_its_define_back() {
		assert_eq!(
			reapplicable(&EntityKind::Config, "GRAPHQL TABLES AUTO FUNCTIONS AUTO"),
			"DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS AUTO"
		);
		assert_eq!(
			reapplicable(&EntityKind::Config, "DEFINE CONFIG API PERMISSIONS FULL"),
			"DEFINE CONFIG API PERMISSIONS FULL"
		);
		assert_eq!(
			reapplicable(&EntityKind::Bucket, "DEFINE BUCKET b BACKEND 'memory'"),
			"DEFINE BUCKET b BACKEND 'memory'"
		);
	}

	// ---- frozen manifests (#91) ----------------------------------------------

	fn golden_spec(files: Vec<FileRef>) -> RolloutSpec {
		RolloutSpec {
			id: "20260101000000__golden".into(),
			name: "golden".into(),
			source_schema_hash: "aaa".into(),
			target_schema_hash: "bbb".into(),
			module: default_module_name(),
			compatibility: RolloutCompatibility::Phased,
			renames: Vec::new(),
			steps: vec![
				RolloutStep::apply_files("apply_expand_schema", RolloutPhase::Start, files),
				RolloutStep::run_sql("backfill", RolloutPhase::Start, "UPDATE person SET x = 1;"),
			],
		}
	}

	/// Byte for byte what 1.0.0-beta.5 wrote. A code-defined rollout's checksum is
	/// a hash of this, so any change would fail every rollout started on beta.5
	/// with a checksum mismatch at complete.
	const LEGACY_GOLDEN: &str = r#"id = "20260101000000__golden"
name = "golden"
source_schema_hash = "aaa"
target_schema_hash = "bbb"
compatibility = "phased"
renames = []

[[steps]]
id = "apply_expand_schema"
phase = "start"
kind = "apply_files"
files = [
    "schema/a.surql",
    "schema/b.surql",
]

[[steps]]
id = "backfill"
phase = "start"
kind = "run_sql"
sql = "UPDATE person SET x = 1;"
"#;

	#[test]
	fn a_legacy_manifest_serializes_exactly_as_before() {
		let spec = golden_spec(vec!["schema/a.surql".into(), "schema/b.surql".into()]);
		assert_eq!(toml::to_string_pretty(&spec).unwrap(), LEGACY_GOLDEN);
		assert_eq!(toml::from_str::<RolloutSpec>(LEGACY_GOLDEN).unwrap(), spec);
		// The step checksum recorded per step is unchanged too.
		assert_eq!(
			serde_json::to_string(&spec.steps[0]).unwrap(),
			r#"{"id":"apply_expand_schema","phase":"start","kind":"apply_files","files":["schema/a.surql","schema/b.surql"]}"#
		);
	}

	/// The checksums a rollout without renames is held to: a code-defined
	/// rollout's is the hash of its serialization, and each step's is the hash
	/// of its JSON.
	#[test]
	fn a_rollout_without_renames_keeps_its_checksums() {
		let spec = golden_spec(vec!["schema/a.surql".into(), "schema/b.surql".into()]);
		assert_eq!(make_loaded_spec(&spec, None).checksum, sha256_hex(LEGACY_GOLDEN.as_bytes()));
		assert_eq!(
			serde_json::to_string(&spec.steps[1]).unwrap(),
			r#"{"id":"backfill","phase":"start","kind":"run_sql","sql":"UPDATE person SET x = 1;"}"#
		);
		renames::check_renames(&spec).unwrap();
	}

	/// Byte for byte what `upstream/main` (6d543e8, before rename proposals)
	/// wrote for `golden_spec` with two of its reserved rename hints, one with a
	/// scope and one without. Taken by running that revision's
	/// `toml::to_string_pretty`, step `serde_json::to_string` and
	/// `make_loaded_spec`, not written by hand.
	const LEGACY_RENAME_GOLDEN: &str = r#"id = "20260101000000__golden"
name = "golden"
source_schema_hash = "aaa"
target_schema_hash = "bbb"
compatibility = "phased"

[[renames]]
kind = "field"
scope = "person"
from = "email"
to = "mail"

[[renames]]
kind = "table"
from = "people"
to = "person"

[[steps]]
id = "apply_expand_schema"
phase = "start"
kind = "apply_files"
files = [
    "schema/a.surql",
    "schema/b.surql",
]

[[steps]]
id = "backfill"
phase = "start"
kind = "run_sql"
sql = "UPDATE person SET x = 1;"
"#;

	/// The checksum that revision gave the same spec defined in code.
	const LEGACY_RENAME_CHECKSUM: &str =
		"9a568edf9bee7046ce9b40fdd8c19b4fb9235a13b535c55bb15a17cb1b0a4686";

	/// A rename hint from before rename proposals, an entry with no `step`,
	/// loads, serializes and hashes exactly as it did, and nothing refuses it:
	/// execution ignores it, as it always did.
	#[test]
	fn a_legacy_rename_hint_serializes_hashes_and_runs_as_before() {
		let spec: RolloutSpec = toml::from_str(LEGACY_RENAME_GOLDEN).unwrap();
		assert_eq!(spec.renames.len(), 2);
		assert!(spec.renames.iter().all(|rename| rename.step.is_none() && !rename.confirmed));
		assert_eq!(toml::to_string_pretty(&spec).unwrap(), LEGACY_RENAME_GOLDEN);
		assert_eq!(make_loaded_spec(&spec, None).checksum, LEGACY_RENAME_CHECKSUM);
		assert_eq!(sha256_hex(LEGACY_RENAME_GOLDEN.as_bytes()), LEGACY_RENAME_CHECKSUM);
		assert_eq!(
			serde_json::to_string(&spec.steps[0]).unwrap(),
			r#"{"id":"apply_expand_schema","phase":"start","kind":"apply_files","files":["schema/a.surql","schema/b.surql"]}"#
		);
		assert_eq!(
			serde_json::to_string(&spec.steps[1]).unwrap(),
			r#"{"id":"backfill","phase":"start","kind":"run_sql","sql":"UPDATE person SET x = 1;"}"#
		);
		assert_eq!(
			serde_json::to_string(&spec.renames).unwrap(),
			r#"[{"kind":"field","scope":"person","from":"email","to":"mail"},{"kind":"table","scope":null,"from":"people","to":"person"}]"#
		);
		renames::check_renames(&spec).unwrap();
		renames::check_level(&spec, 3).unwrap();
	}

	/// What `rollout plan` writes for a rename: the pair under `renames`,
	/// unconfirmed and naming its copy, and the copy as an ordinary `run_sql`
	/// step after the schema step.
	#[test]
	fn a_rename_adds_its_record_and_an_unconfirmed_copy() {
		let mut spec = golden_spec(vec!["schema/a.surql".into(), "schema/b.surql".into()]);
		spec.steps.truncate(1);
		renames::apply(
			&mut spec,
			&[renames::FieldRename {
				table: "person".into(),
				from: "email".into(),
				to: "mail".into(),
			}],
		);
		let raw = toml::to_string_pretty(&spec).unwrap();
		assert_eq!(
			raw,
			r#"id = "20260101000000__golden"
name = "golden"
source_schema_hash = "aaa"
target_schema_hash = "bbb"
compatibility = "phased"

[[renames]]
kind = "field"
scope = "person"
from = "email"
to = "mail"
step = "copy_person_email_to_mail"
confirmed = false

[[steps]]
id = "apply_expand_schema"
phase = "start"
kind = "apply_files"
files = [
    "schema/a.surql",
    "schema/b.surql",
]

[[steps]]
id = "copy_person_email_to_mail"
phase = "start"
kind = "run_sql"
sql = "UPDATE person SET mail = email WHERE email != NONE;"
"#
		);
		assert_eq!(toml::from_str::<RolloutSpec>(&raw).unwrap(), spec);
		assert!(renames::check_renames(&spec).is_err());

		let confirmed = raw.replace("confirmed = false\n", "confirmed = true\n");
		let confirmed: RolloutSpec = toml::from_str(&confirmed).unwrap();
		renames::check_renames(&confirmed).unwrap();
	}

	#[test]
	fn a_frozen_manifest_has_a_stable_format_and_round_trips() {
		let spec = golden_spec(vec![
			FrozenFile {
				path: "schema/a.surql".into(),
				hash: "h1".into(),
			}
			.into(),
		]);
		let raw = toml::to_string_pretty(&spec).unwrap();
		assert!(
			raw.contains("[[steps.files]]\npath = \"schema/a.surql\"\nhash = \"h1\"\n"),
			"{raw}"
		);
		assert_eq!(toml::from_str::<RolloutSpec>(&raw).unwrap(), spec);
		assert!(spec.is_frozen());
	}

	#[test]
	fn file_entries_parse_from_strings_and_tables_with_readable_errors() {
		let inline = r#"id = "r"
name = "r"
[[steps]]
id = "s"
phase = "start"
kind = "apply_files"
files = ["schema/a.surql", { path = "schema/b.surql", hash = "h" }]
"#;
		let spec: RolloutSpec = toml::from_str(inline).unwrap();
		let RolloutAction::ApplyFiles {
			files,
		} = &spec.steps[0].action
		else {
			panic!("not apply_files");
		};
		assert_eq!(files[0], FileRef::Path("schema/a.surql".into()));
		assert!(matches!(&files[1], FileRef::Frozen(f) if f.path == "schema/b.surql"));

		for bad in [
			r#"files = [{ path = "schema/a.surql" }]"#,
			r#"files = [{ path = "schema/a.surql", hash = "h", extra = 1 }]"#,
			r#"files = [42]"#,
		] {
			let raw = inline.replace(
				r#"files = ["schema/a.surql", { path = "schema/b.surql", hash = "h" }]"#,
				bad,
			);
			let err = toml::from_str::<RolloutSpec>(&raw).unwrap_err().to_string();
			assert!(
				err.contains("frozen file entry")
					|| err.contains("a file path, or a frozen file entry"),
				"{bad}: {err}"
			);
		}
	}

	#[test]
	fn apply_files_takes_paths_or_frozen_files() {
		let from_strings =
			RolloutStep::apply_files("a", RolloutPhase::Start, vec!["x".to_string()]);
		let from_strs = RolloutStep::apply_files("a", RolloutPhase::Start, ["x"]);
		let from_refs =
			RolloutStep::apply_files("a", RolloutPhase::Start, vec![FileRef::from("x")]);
		assert_eq!(from_strings, from_strs);
		assert_eq!(from_strs, from_refs);
	}

	const H: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

	fn frozen_ref(path: &str) -> FileRef {
		FrozenFile {
			path: path.into(),
			hash: H.into(),
		}
		.into()
	}

	#[test]
	fn validation_rejects_mixed_duplicate_and_malformed_entries() {
		let mixed = golden_spec(vec![frozen_ref("schema/a.surql"), "schema/b.surql".into()]);
		let err = validate_rollout_spec(&mixed).unwrap_err().to_string();
		assert!(err.contains("mixes frozen files with plain paths"), "{err}");

		let dup = golden_spec(vec![frozen_ref("schema/a.surql"), frozen_ref("schema/a.surql")]);
		assert!(validate_rollout_spec(&dup).unwrap_err().to_string().contains("twice"));

		let escape = golden_spec(vec![frozen_ref("../outside.surql")]);
		assert!(
			validate_rollout_spec(&escape).unwrap_err().to_string().contains("not a relative path")
		);

		validate_rollout_spec(&golden_spec(vec![frozen_ref("schema/a.surql")])).unwrap();
		validate_rollout_spec(&golden_spec(vec!["schema/a.surql".into()])).unwrap();
	}

	#[test]
	fn canonicalisation_leaves_frozen_entries_alone() {
		let mut spec = golden_spec(vec![frozen_ref("schema/a.surql")]);
		let files = vec![SchemaFile {
			path: "schema/a.surql".into(),
			sql: String::new(),
			hash: String::new(),
		}];
		assert!(canonicalise_manifest_paths(&mut spec, &files).is_empty());
		assert_eq!(spec, golden_spec(vec![frozen_ref("schema/a.surql")]));
	}

	#[test]
	fn a_rollout_is_found_by_id_although_its_frozen_directory_shares_the_name() {
		let dir = tempfile::TempDir::new().unwrap();
		let folder = dir.path().to_string_lossy().into_owned();
		let rollouts = rollouts_dir(&folder);
		fs::create_dir_all(rollouts.join("20260101000000__x/schema")).unwrap();
		fs::write(rollouts.join("20260101000000__x.toml"), "").unwrap();
		assert_eq!(
			resolve_rollout_path(&folder, Some("20260101000000__x")).unwrap(),
			rollouts.join("20260101000000__x.toml")
		);
		assert!(resolve_rollout_path(&folder, Some("missing")).is_err());
		// A directory on its own is not a manifest.
		fs::create_dir_all(rollouts.join("dir_only")).unwrap();
		assert!(resolve_rollout_path(&folder, Some("dir_only")).is_err());
	}

	#[tokio::test]
	async fn a_held_lock_can_be_extended_and_a_lost_one_says_so() {
		let db = connect_mem_db().await;
		let module = Module::default_module();
		let token = acquire_lock(&db, &module, "keep").await.unwrap();
		db.query(
			"UPDATE __entity SET val.expires_at = time::now() + 1s WHERE ns = 'lock' AND key = 'keep';",
		)
		.await
		.unwrap()
		.check()
		.unwrap();
		assert!(refresh_lock(&db, &token).await.unwrap());
		let mut res = db
			.query("SELECT VALUE val.expires_at > time::now() + 800s FROM __entity WHERE ns = 'lock' AND key = 'keep';")
			.await
			.unwrap();
		let extended: Vec<bool> = res.take(0).unwrap();
		assert_eq!(extended, vec![true]);

		release_lock(&db, &token).await.unwrap();
		assert!(!refresh_lock(&db, &token).await.unwrap());
	}

	fn schema_file(path: &str, sql: &str) -> SchemaFile {
		SchemaFile {
			path: path.into(),
			sql: sql.into(),
			hash: sha256_hex(sql.as_bytes()),
		}
	}

	/// Plan `new` on top of `old` and check the frozen delta reproduces the plan's
	/// own catalog.
	fn plan_between(old: &[SchemaFile], new: &[SchemaFile]) -> Result<RolloutSpec> {
		let old_schema = snapshot_from_files(old);
		let new_schema = snapshot_from_files(new);
		let old_catalog = build_catalog_snapshot(old, false)?;
		let new_catalog = build_catalog_snapshot(new, false)?;
		let spec = build_rollout_spec(
			"20260101000000__x",
			"x",
			new,
			&diff_schema(&old_schema, &new_schema),
			&diff_catalog(&old_catalog, &new_catalog),
			&old_schema,
			&new_schema,
		)?;
		check_plan_delta(&spec, new, &old_catalog, &new_catalog)?;
		Ok(spec)
	}

	#[test]
	fn the_frozen_delta_reproduces_the_planned_catalog() {
		let base = vec![
			schema_file(
				"schema/person.surql",
				"DEFINE TABLE person;\nDEFINE FIELD name ON person TYPE string;\n",
			),
			schema_file("schema/other.surql", "DEFINE TABLE other;\n"),
		];
		// Added, in a nested directory.
		let mut added = base.clone();
		added.push(schema_file("schema/sub/new.surql", "DEFINE TABLE new;\n"));
		plan_between(&base, &added).expect("added");
		// Removed: a field dropped from a changed file, and a whole file deleted.
		let removed = vec![schema_file("schema/person.surql", "DEFINE TABLE person;\n")];
		plan_between(&base, &removed).expect("removed");
		// Moved between files: both files change, so both are frozen.
		let moved = vec![
			schema_file("schema/person.surql", "DEFINE TABLE person;\n"),
			schema_file(
				"schema/other.surql",
				"DEFINE TABLE other;\nDEFINE FIELD name ON person TYPE string;\n",
			),
		];
		plan_between(&base, &moved).expect("moved");
		// Renamed file, same content.
		let renamed = vec![
			schema_file(
				"schema/people.surql",
				"DEFINE TABLE person;\nDEFINE FIELD name ON person TYPE string;\n",
			),
			schema_file("schema/other.surql", "DEFINE TABLE other;\n"),
		];
		plan_between(&base, &renamed).expect("renamed");
		// An unchanged entity in a changed file.
		let touched = vec![
			schema_file(
				"schema/person.surql",
				"DEFINE TABLE person;\nDEFINE FIELD name ON person TYPE string;\n-- note\n",
			),
			schema_file("schema/other.surql", "DEFINE TABLE other;\n"),
		];
		plan_between(&base, &touched).expect("touched");
	}

	#[test]
	fn an_entity_defined_in_two_files_cannot_be_frozen_unambiguously() {
		let base = vec![
			schema_file("schema/a.surql", "DEFINE TABLE shared;\n"),
			schema_file("schema/b.surql", "DEFINE TABLE shared SCHEMAFULL;\n"),
		];
		let changed = vec![
			schema_file("schema/a.surql", "DEFINE TABLE shared COMMENT 'x';\n"),
			schema_file("schema/b.surql", "DEFINE TABLE shared SCHEMAFULL;\n"),
		];
		let old_schema = snapshot_from_files(&base);
		let new_schema = snapshot_from_files(&changed);
		let old_catalog = build_catalog_snapshot(&base, false).unwrap();
		let new_catalog = build_catalog_snapshot(&changed, false).unwrap();
		let spec = build_rollout_spec(
			"20260101000000__x",
			"x",
			&changed,
			&diff_schema(&old_schema, &new_schema),
			&CatalogDiff::default(),
			&old_schema,
			&new_schema,
		)
		.unwrap();
		let err =
			check_plan_delta(&spec, &changed, &old_catalog, &new_catalog).unwrap_err().to_string();
		assert!(
			err.contains("more than one schema file")
				&& err.contains("schema/a.surql, schema/b.surql"),
			"{err}"
		);
	}

	#[tokio::test]
	async fn the_keyless_access_warning_waits_until_there_is_someone_to_sign_out() {
		use crate::schema_state::PrepareWarning;
		let db = connect_mem_db().await;
		let warnings = || {
			vec![
				PrepareWarning::KeylessRecordAccess {
					name: "member".to_string(),
					line: 1,
				},
				PrepareWarning::SequenceOverwrite {
					name: "s".to_string(),
					line: 2,
				},
			]
		};
		// First apply: no access yet, so only the sequence warning is left.
		let first = relevant_warnings(&db, warnings()).await;
		assert_eq!(first.len(), 1);
		assert!(matches!(first[0], PrepareWarning::SequenceOverwrite { .. }));

		db.query("DEFINE ACCESS member ON DATABASE TYPE RECORD SIGNIN (SELECT * FROM user);")
			.await
			.unwrap()
			.check()
			.unwrap();
		assert_eq!(relevant_warnings(&db, warnings()).await.len(), 2);
		assert_eq!(bare_ident("`member`"), "member");
		assert_eq!(bare_ident("⟨member⟩"), "member");
	}

	// ---- rollout ids ------------------------------------------------------------

	#[test]
	fn a_rollout_id_must_be_a_plain_name() {
		for id in ["20261001042758__add_notes", "hand_written", "v2-schema", "with space"] {
			validate_rollout_id(id).unwrap_or_else(|err| panic!("{id:?} should pass: {err:#}"));
		}
		for id in ["../../src", "a/b", "a\\b", ".", "..", "/abs", "./x", "x/"] {
			let err = validate_rollout_id(id).expect_err(id).to_string();
			assert!(err.contains("not a plain name"), "{id:?}: {err}");
		}
		assert!(validate_rollout_id("  ").unwrap_err().to_string().contains("required"));
	}

	#[test]
	fn every_id_plan_can_write_is_a_plain_name() {
		// `plan` builds `<timestamp>__<slug>`, so the check must never refuse one,
		// whatever name it was given.
		for name in ["add notes", "../../etc/passwd", "a/b\\c", "..", "   ", "ünïcode", ""] {
			let id = format!("20261001042758__{}", slugify(name));
			validate_rollout_id(&id).unwrap_or_else(|err| panic!("{name:?} -> {id:?}: {err:#}"));
		}
	}

	#[test]
	fn a_manifest_whose_id_leaves_rollouts_does_not_load() {
		let dir = tempfile::TempDir::new().unwrap();
		let path = dir.path().join("crafted.toml");
		std::fs::write(&path, "id = \"../../src\"\nname = \"crafted\"\n").unwrap();
		let err = load_rollout_spec(path).map(|_| ()).unwrap_err();
		let rendered = format!("{err:#}");
		assert!(rendered.contains("not a plain name"), "{rendered}");
		assert!(rendered.contains("crafted.toml"), "the error should name the file: {rendered}");
	}

	#[test]
	fn a_code_defined_spec_whose_id_leaves_rollouts_is_refused() {
		// `Rollout::new(spec, ..).folder(..)` joins the id onto rollouts/ too.
		let mut spec = golden_spec(vec!["schema/a.surql".into()]);
		spec.id = "../outside".into();
		let err = validate_rollout_spec(&spec).unwrap_err().to_string();
		assert!(err.contains("not a plain name"), "{err}");
	}
}
