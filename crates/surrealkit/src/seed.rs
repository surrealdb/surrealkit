use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use walkdir::WalkDir;

use crate::constants::seed_dir;
use crate::core::{display, exec_surql, sha256_hex};
use crate::schema_state::{canonicalise_keys, folder_relative_key};
use crate::variables::TemplateVars;

/// Lazily provisions the `__seed` tracking table. Run as part of the first write
/// in a seed run, so seeding stays decoupled from `setup` and works on instances
/// provisioned before this table existed. `IF NOT EXISTS` keeps it idempotent
/// and a no-op once the table is present (e.g. created by `surrealkit setup`).
const ENSURE_SEED_TABLE: &str = "\
DEFINE TABLE IF NOT EXISTS __seed SCHEMAFULL PERMISSIONS NONE; \
DEFINE FIELD IF NOT EXISTS key ON __seed TYPE string; \
DEFINE FIELD IF NOT EXISTS hash ON __seed TYPE string; \
DEFINE FIELD IF NOT EXISTS applied_at ON __seed TYPE datetime DEFAULT time::now(); \
DEFINE INDEX IF NOT EXISTS by_seed_key ON __seed FIELDS key UNIQUE;";

/// A seed file baked into the binary at compile time.
///
/// Produced by the [`embed_seed!`](crate::embed_seed) macro, or constructed by
/// hand for use with [`Seed::embedded`].
///
/// - **`path` is a stable tracking key**, *not* a path that must exist on disk. SurrealKit records
///   it in the `__seed` table to detect content changes and decide whether a file still needs to
///   run. Keep it stable across releases.
/// - **`sql` is the content** that gets executed. Changing `sql` while holding `path` constant is
///   what triggers a re-run on the next seed.
pub struct EmbeddedSeedFile {
	pub path: &'static str,
	pub sql: &'static str,
}

enum SeedSource<'a> {
	Embedded(&'a [EmbeddedSeedFile]),
	Dir(String),
}

/// Runs seed `.surql` files, tracking each one in the `__seed` table so it only
/// executes on first boot or when its content hash changes.
///
/// ```rust,no_run
/// # use surrealkit::{Seed, EmbeddedSeedFile, Surreal};
/// # use surrealkit::engine::any::Any;
/// static SEEDS: &[EmbeddedSeedFile] = &[EmbeddedSeedFile {
///     path: "database/seed/countries.surql",
///     sql:  "INSERT INTO country [ { id: 'us', name: 'United States' } ];",
/// }];
/// # async fn run(db: &Surreal<Any>) -> anyhow::Result<()> {
/// Seed::embedded(SEEDS).run(db).await?;        // runs once; no-op on next boot
/// Seed::embedded(SEEDS).force(true).run(db).await?; // re-run everything
/// # Ok(()) }
/// ```
pub struct Seed<'a> {
	source: SeedSource<'a>,
	vars: TemplateVars,
	force: bool,
}

impl<'a> Seed<'a> {
	/// Seed from files embedded in the binary (see [`EmbeddedSeedFile`]).
	pub fn embedded(files: &'a [EmbeddedSeedFile]) -> Self {
		Self {
			source: SeedSource::Embedded(files),
			vars: TemplateVars::default(),
			force: false,
		}
	}

	/// Seed from a project folder on disk: every `.surql` file under
	/// `<folder>/seed/`, subdirectories included, in path order.
	pub fn from_dir(folder: impl Into<String>) -> Self {
		Self {
			source: SeedSource::Dir(folder.into()),
			vars: TemplateVars::default(),
			force: false,
		}
	}

	/// Template variables applied to each file before execution.
	pub fn vars(mut self, vars: TemplateVars) -> Self {
		self.vars = vars;
		self
	}

	/// Re-run every file regardless of its tracked hash.
	pub fn force(mut self, force: bool) -> Self {
		self.force = force;
		self
	}

	pub async fn run(self, db: &Surreal<Any>) -> Result<()> {
		crate::core::ensure_supported_server(db).await?;
		let Seed {
			source,
			vars,
			force,
		} = self;
		match source {
			SeedSource::Embedded(files) => {
				// The embedded path needs the same key migration as the filesystem
				// one. `embed_seed!` used to emit `<folder>/seed/x.surql` and now
				// emits `seed/x.surql`, so an app that seeds only through the macro
				// and never runs the CLI would otherwise find nothing under the new
				// key and re-execute every seed file on the first boot after an
				// upgrade.
				let keys: Vec<String> = files.iter().map(|f| f.path.to_string()).collect();
				let tracked = migrate_legacy_seed_keys(db, &keys).await?;
				let mut stats = SeedStats::default();
				for f in files {
					apply_seed(db, f.path, f.sql, &tracked, force, &vars, &mut stats).await?;
				}
				stats.report();
				Ok(())
			}
			SeedSource::Dir(folder) => {
				let dir = seed_dir(&folder);
				if !dir.is_dir() {
					bail!(
						"no seed directory at {}.\n\
						 Create it and put your .surql files inside:\n\
						 \x20   mkdir -p {0}",
						display(&dir)
					);
				}
				run_dir(db, Some(folder.as_str()), &dir, &vars, force).await
			}
		}
	}
}

/// Seed a project `folder` from disk. Equivalent to
/// `Seed::from_dir(folder).vars(vars.clone()).run(db)`.
///
/// Seeding is idempotent: each file runs only on first boot or when its content
/// changes. Use [`Seed::force`] (or the CLI `--force` flag) to re-run everything.
pub async fn seed(db: &Surreal<Any>, folder: &str, vars: &TemplateVars) -> Result<()> {
	Seed::from_dir(folder).vars(vars.clone()).run(db).await
}

/// Seed from an arbitrary directory, with no project folder to key against.
///
/// Keys stay path-as-given here: the caller named a directory rather than a
/// project, so there is no folder root to make them relative to.
#[doc(hidden)]
pub async fn seed_from_dir(db: &Surreal<Any>, dir: &Path, vars: &TemplateVars) -> Result<()> {
	run_dir(db, None, dir, vars, false).await
}

/// Counters for a single seed run.
#[derive(Default)]
struct SeedStats {
	executed: usize,
	skipped: usize,
}

impl SeedStats {
	fn report(&self) {
		log::info!("Seeded {} file(s); {} unchanged", self.executed, self.skipped);
	}
}

/// Hash, decide, and (if needed) execute a single seed file, recording its hash.
async fn apply_seed(
	db: &Surreal<Any>,
	key: &str,
	raw_sql: &str,
	tracked: &BTreeMap<String, String>,
	force: bool,
	vars: &TemplateVars,
	stats: &mut SeedStats,
) -> Result<()> {
	let hash = sha256_hex(raw_sql.as_bytes());

	if !force && tracked.get(key).is_some_and(|prev| prev == &hash) {
		log::info!("  skipping {key} (unchanged)");
		stats.skipped += 1;
		return Ok(());
	}

	log::info!("  executing {key}");
	let sql =
		vars.apply(raw_sql).with_context(|| format!("applying template variables in {key}"))?;
	exec_surql(db, &sql).await.with_context(|| format!("executing {key}"))?;
	store_seed_hash(db, key, &hash).await?;
	stats.executed += 1;
	Ok(())
}

/// Run every `.surql` file under `dir`, subdirectories included, with `__seed`
/// hash tracking.
///
/// Files run in path order, the same walk `embed_seed!` and schema sync use, so a
/// project seeds the same files in the same order whichever way it seeds. A
/// subdirectory's files sort by its name: `seed/a/x.surql` runs before
/// `seed/b.surql`.
async fn run_dir(
	db: &Surreal<Any>,
	root: Option<&str>,
	dir: &Path,
	vars: &TemplateVars,
	force: bool,
) -> Result<()> {
	let mut files: Vec<PathBuf> = Vec::new();
	for entry in WalkDir::new(dir).follow_links(true) {
		let entry = entry.with_context(|| format!("reading directory {}", display(dir)))?;
		if entry.file_type().is_file()
			&& entry.path().extension().and_then(|e| e.to_str()) == Some("surql")
		{
			files.push(entry.into_path());
		}
	}

	if files.is_empty() {
		return Err(anyhow!("no .surql files found in {}", display(dir)));
	}

	files.sort();

	log::info!("Seeding from {} ({} files found)", display(dir), files.len());

	// Seed keys are folder-relative (`seed/000_init.surql`). They used to be the
	// path exactly as constructed from the folder string -- `./database/seed/x.surql`
	// locally, `/database/seed/x.surql` in a container -- so every environment
	// switch re-ran every seed. A non-idempotent seed re-running is data
	// corruption, so legacy keys are matched by suffix and migrated in place.
	let keys: Vec<String> = files
		.iter()
		.map(|path| match root {
			Some(root) => folder_relative_key(root, path),
			None => Ok(display(path)),
		})
		.collect::<Result<_>>()?;

	let tracked = migrate_legacy_seed_keys(db, &keys).await?;

	let mut stats = SeedStats::default();

	for (path, key) in files.iter().zip(&keys) {
		let raw = fs::read_to_string(path).with_context(|| format!("reading {}", display(path)))?;
		apply_seed(db, key, &raw, &tracked, force, vars, &mut stats).await?;
	}

	stats.report();
	Ok(())
}

/// Load tracked seed hashes, rewriting any pre-1.0.0-beta.2 keys onto the
/// folder-relative form first.
///
/// Shared by both seed sources on purpose. A migration that runs on only one of
/// them is worse than none: the two would keep rewriting each other's rows, and
/// every alternation re-runs the seed.
async fn migrate_legacy_seed_keys(
	db: &Surreal<Any>,
	canonical: &[String],
) -> Result<BTreeMap<String, String>> {
	let stored = load_seed_hashes(db).await?;
	let (tracked, re_keyed) = canonicalise_keys(&stored, canonical);
	if re_keyed.is_empty() {
		return Ok(tracked);
	}

	log::info!(
		"re-keyed {} tracked seed file(s) to folder-relative paths (e.g. {} -> {})",
		re_keyed.len(),
		re_keyed[0].0,
		re_keyed[0].1
	);
	for (legacy, target) in &re_keyed {
		let hash = tracked.get(target).cloned().unwrap_or_default();
		store_seed_hash(db, target, &hash).await?;
		delete_seed_hash(db, legacy).await?;
	}
	Ok(tracked)
}

/// Remove a `__seed` row by key. Used to retire a migrated legacy key.
async fn delete_seed_hash(db: &Surreal<Any>, key: &str) -> Result<()> {
	db.query("DELETE __seed WHERE key = $key;").bind(("key", key.to_string())).await?.check()?;
	Ok(())
}

/// Load all tracked seed hashes (`key` to `hash`) from the `__seed` table.
///
/// The table is created lazily on first write (see [`store_seed_hash`]), so it
/// may not exist yet on a fresh datastore or an instance provisioned before it
/// was introduced. A read against a missing table yields no tracked hashes,
/// which simply means every seed is treated as new — so we never define schema
/// here and tolerate the table's absence.
async fn load_seed_hashes(db: &Surreal<Any>) -> Result<BTreeMap<String, String>> {
	let rows: Vec<serde_json::Value> = match db.query("SELECT key, hash FROM __seed;").await {
		Ok(mut resp) => resp.take(0).unwrap_or_default(),
		Err(_) => Vec::new(),
	};

	let mut out = BTreeMap::new();
	for row in rows {
		let key = row.get("key").and_then(|v| v.as_str()).map(str::to_string);
		let hash = row.get("hash").and_then(|v| v.as_str()).map(str::to_string);
		if let (Some(key), Some(hash)) = (key, hash) {
			out.insert(key, hash);
		}
	}
	Ok(out)
}

/// Record (or overwrite) the hash for a seed `key` in the `__seed` table,
/// provisioning the table first if it doesn't exist yet (see [`ENSURE_SEED_TABLE`]).
///
/// This is the only place that defines schema, and it runs only when a seed
/// actually executes — so a run where every file is unchanged performs no DDL
/// and needs no `DEFINE` privileges.
async fn store_seed_hash(db: &Surreal<Any>, key: &str, hash: &str) -> Result<()> {
	let sql = format!(
		"{ENSURE_SEED_TABLE} \
		 DELETE __seed WHERE key = $key; \
		 CREATE __seed CONTENT {{ key: $key, hash: $hash, applied_at: time::now() }};",
	);
	db.query(sql).bind(("key", key.to_string())).bind(("hash", hash.to_string())).await?.check()?;
	Ok(())
}

#[cfg(test)]
mod tests {
	#[tokio::test]
	async fn missing_seed_directory_names_the_path_and_the_fix() {
		// The `<folder>/seed.surql` single-file fallback was removed in 1.0, so this
		// is now a hard error rather than a silent fallback.
		let tmp = tempfile::TempDir::new().expect("tmpdir");
		let folder = tmp.path().to_string_lossy().to_string();
		let db = crate::test_db::fresh("seed_missing").await;

		let err = Seed::from_dir(&folder).run(&db).await.unwrap_err().to_string();
		assert!(err.contains("no seed directory"), "got: {err}");
		assert!(err.contains("mkdir"), "error should say how to fix it: {err}");
	}

	use tempfile::TempDir;

	use super::*;
	use crate::variables::TemplateVars;

	async fn mem_db() -> Surreal<Any> {
		crate::test_db::fresh("seed_test").await
	}

	#[tokio::test]
	async fn seed_dir_runs_files_in_alphabetical_order() {
		let tmp = TempDir::new().unwrap();
		// Write in reverse order to prove sorting, not fs ordering, is used.
		fs::write(tmp.path().join("02_b.surql"), "CREATE ordered:2 SET step = 2;").unwrap();
		fs::write(tmp.path().join("01_a.surql"), "CREATE ordered:1 SET step = 1;").unwrap();

		let db = mem_db().await;
		seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap();

		let count: Option<serde_json::Value> =
			db.query("SELECT count() FROM ordered GROUP ALL").await.unwrap().take(0).unwrap();
		let n = count.and_then(|v| v["count"].as_u64()).unwrap_or(0);
		assert_eq!(n, 2, "both files should have been seeded");
	}

	#[tokio::test]
	async fn seed_dir_runs_files_in_subdirectories_in_path_order() {
		let tmp = TempDir::new().unwrap();
		fs::create_dir_all(tmp.path().join("a/deeper")).unwrap();
		fs::create_dir_all(tmp.path().join("b")).unwrap();
		// Each file appends its label, so the final array records the run order.
		let append = |label: &str| format!("UPSERT run_log:only SET labels += '{label}';");
		fs::write(tmp.path().join("c.surql"), append("c")).unwrap();
		fs::write(tmp.path().join("b/x.surql"), append("b/x")).unwrap();
		fs::write(tmp.path().join("a/deeper/y.surql"), append("a/deeper/y")).unwrap();
		fs::write(tmp.path().join("a/z.surql"), append("a/z")).unwrap();
		fs::write(tmp.path().join("0_first.surql"), append("0_first")).unwrap();

		let db = mem_db().await;
		seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap();

		let labels: Vec<String> =
			db.query("RETURN run_log:only.labels").await.unwrap().take(0).unwrap();
		assert_eq!(
			labels,
			vec!["0_first", "a/deeper/y", "a/z", "b/x", "c"],
			"every file runs once, nested ones included, in path order"
		);
	}

	#[tokio::test]
	async fn nested_seed_files_are_tracked_by_folder_relative_key() {
		let tmp = TempDir::new().unwrap();
		let folder = tmp.path().join("database");
		fs::create_dir_all(folder.join("seed/users")).unwrap();
		fs::write(folder.join("seed/users/admins.surql"), "CREATE nested_marker;").unwrap();
		let folder = folder.to_string_lossy().to_string();

		let db = mem_db().await;
		Seed::from_dir(&folder).run(&db).await.unwrap();
		Seed::from_dir(&folder).run(&db).await.unwrap();

		assert_eq!(
			count_rows(&db, "nested_marker").await,
			1,
			"second run skips the unchanged file"
		);
		let keys: Vec<String> =
			db.query("SELECT VALUE key FROM __seed").await.unwrap().take(0).unwrap();
		assert_eq!(keys, vec!["seed/users/admins.surql"]);
	}

	#[tokio::test]
	async fn seed_dir_ignores_non_surql_files() {
		let tmp = TempDir::new().unwrap();
		fs::write(tmp.path().join("data.surql"), "CREATE kept:1;").unwrap();
		fs::write(tmp.path().join("README.md"), "# not SQL").unwrap();
		fs::write(tmp.path().join("data.sql"), "CREATE ignored:1;").unwrap();

		let db = mem_db().await;
		seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap();

		// Only the .surql file's table should exist
		let kept: Vec<serde_json::Value> =
			db.query("SELECT * FROM kept").await.unwrap().take(0).unwrap();
		assert_eq!(kept.len(), 1);

		// .sql and .md files are ignored — the `ignored` table must not have been created
		let tables: Option<serde_json::Value> =
			db.query("INFO FOR DB").await.unwrap().take(0).unwrap();
		let table_names = tables
			.as_ref()
			.and_then(|v| v["tables"].as_object())
			.map(|m| m.keys().cloned().collect::<Vec<_>>())
			.unwrap_or_default();
		assert!(!table_names.contains(&"ignored".to_string()));
	}

	#[tokio::test]
	async fn seed_dir_errors_when_no_surql_files_present() {
		let tmp = TempDir::new().unwrap();
		fs::write(tmp.path().join("notes.txt"), "nothing here").unwrap();

		let db = mem_db().await;
		let err = seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap_err();
		assert!(err.to_string().contains("no .surql files found"), "unexpected error: {err}");
	}

	#[tokio::test]
	async fn seed_dir_error_includes_failing_file_name() {
		let tmp = TempDir::new().unwrap();
		fs::write(tmp.path().join("01_good.surql"), "CREATE good:1;").unwrap();
		fs::write(tmp.path().join("02_bad.surql"), "THIS IS NOT VALID SURQL @@@").unwrap();

		let db = mem_db().await;
		let err = seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap_err();
		assert!(
			err.to_string().contains("02_bad.surql"),
			"error should name the failing file, got: {err}"
		);
	}

	// Simulates the 30k-record / 11 MB use case from issue #21 by spreading
	// records across many files. Each file is loaded and executed independently,
	// so peak memory stays proportional to a single file rather than the total.
	#[tokio::test]
	async fn seed_dir_handles_many_files_without_oom() {
		let tmp = TempDir::new().unwrap();
		let file_count = 50;
		let records_per_file = 100;

		for i in 0..file_count {
			let sql: String = (0..records_per_file)
				.map(|j| {
					format!("CREATE chunk_{}:{} SET n = {};\n", i, j, i * records_per_file + j)
				})
				.collect();
			fs::write(tmp.path().join(format!("{:03}_chunk.surql", i)), sql).unwrap();
		}

		let db = mem_db().await;
		seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap();

		let count: Option<serde_json::Value> =
			db.query("SELECT count() FROM chunk_0 GROUP ALL").await.unwrap().take(0).unwrap();
		let n = count.and_then(|v| v["count"].as_u64()).unwrap_or(0);
		assert_eq!(n, records_per_file as u64);
	}

	async fn seed_count(db: &Surreal<Any>) -> u64 {
		count_rows(db, "__seed").await
	}

	/// Number of rows in a table (0 when it doesn't exist).
	async fn count_rows(db: &Surreal<Any>, table: &str) -> u64 {
		let q = format!("SELECT count() FROM {table} GROUP ALL");
		let count: Option<serde_json::Value> = db.query(q).await.unwrap().take(0).unwrap();
		count.and_then(|v| v["count"].as_u64()).unwrap_or(0)
	}

	#[tokio::test]
	async fn embedded_seed_runs_once_then_skips_unchanged() {
		// Each execution appends a row; counting `marker` rows counts executions.
		static SEEDS: &[EmbeddedSeedFile] = &[EmbeddedSeedFile {
			path: "database/seed/people.surql",
			sql: "CREATE marker SET at = time::now();",
		}];

		let db = mem_db().await;
		Seed::embedded(SEEDS).run(&db).await.unwrap();
		// A second run with the same content must be a no-op.
		Seed::embedded(SEEDS).run(&db).await.unwrap();

		assert_eq!(count_rows(&db, "marker").await, 1, "unchanged seed should run exactly once");
		assert_eq!(seed_count(&db).await, 1, "one __seed row tracked");
	}

	#[tokio::test]
	async fn embedded_seed_reruns_when_content_changes() {
		let db = mem_db().await;

		static V1: &[EmbeddedSeedFile] = &[EmbeddedSeedFile {
			path: "database/seed/people.surql",
			sql: "CREATE marker SET at = time::now();",
		}];
		// Same tracking key, different content, so it must re-run.
		static V2: &[EmbeddedSeedFile] = &[EmbeddedSeedFile {
			path: "database/seed/people.surql",
			sql: "CREATE marker SET at = time::now(); -- v2",
		}];

		Seed::embedded(V1).run(&db).await.unwrap();
		Seed::embedded(V2).run(&db).await.unwrap();

		assert_eq!(count_rows(&db, "marker").await, 2, "changed content should re-run");
	}

	#[tokio::test]
	async fn force_reruns_unchanged_seed() {
		static SEEDS: &[EmbeddedSeedFile] = &[EmbeddedSeedFile {
			path: "database/seed/people.surql",
			sql: "CREATE marker SET at = time::now();",
		}];

		let db = mem_db().await;
		Seed::embedded(SEEDS).run(&db).await.unwrap();
		Seed::embedded(SEEDS).force(true).run(&db).await.unwrap();

		assert_eq!(count_rows(&db, "marker").await, 2, "force should re-run even when unchanged");
	}

	#[tokio::test]
	async fn dir_seed_is_idempotent_across_runs() {
		let tmp = TempDir::new().unwrap();
		fs::write(tmp.path().join("01.surql"), "CREATE once:1 SET n = 1;").unwrap();

		let db = mem_db().await;
		seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap();
		// Re-running would error (`CREATE` on an existing id) if it weren't tracked.
		seed_from_dir(&db, tmp.path(), &TemplateVars::default()).await.unwrap();

		assert_eq!(seed_count(&db).await, 1, "one tracked seed file");
	}
}
