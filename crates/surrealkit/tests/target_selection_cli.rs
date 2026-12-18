//! Which database `sync` and `seed` write to, through the binary.
//!
//! Each project points at one embedded SurrealKV store through `SURREALDB_HOST`,
//! so every invocation sees the same data and the test can read back which
//! database the schema and the seed rows landed in. The host comes from the
//! environment rather than `--host` because naming a connection with a flag is
//! itself one of the rules under test.
//!
//! Before 1.0.0-rc.4, `seed` always used the ambient connection: `--target` was
//! accepted and ignored, and with a `primary` target declared, `sync` sent the
//! schema there while `seed` sent the rows to the ambient database.

#![cfg(feature = "kv-surrealkv")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use surrealdb::Surreal;
use surrealdb::engine::any::{Any, connect};

const NAMESPACE: &str = "app";

struct Project {
	_tmp: tempfile::TempDir,
	root: PathBuf,
	store: String,
}

impl Project {
	/// A project with one schema module and two targets, `dev` (primary) and
	/// `other`, which differ only in their database.
	fn new() -> Self {
		let tmp = tempfile::TempDir::new().expect("tempdir");
		let root = tmp.path().to_path_buf();
		write(
			&root.join("database/modules/core/schema/001_visit.surql"),
			"DEFINE TABLE visit SCHEMALESS;\n",
		);
		write(&root.join("database/seed/000_visit.surql"), "CREATE visit:one;\n");
		write(
			&root.join("surrealkit.toml"),
			"[schema.core]\n\n[target.dev]\ndb = \"dev\"\nprimary = true\n\n[target.other]\ndb = \"other\"\n",
		);
		let store = format!("surrealkv://{}", root.join("store").display());
		Self {
			_tmp: tmp,
			root,
			store,
		}
	}

	fn run(&self, args: &[&str]) {
		let mut command = Command::new(env!("CARGO_BIN_EXE_surrealkit"));
		for (key, _) in std::env::vars() {
			if key.starts_with("SURREALDB_") {
				command.env_remove(key);
			}
		}
		let output = command
			.current_dir(&self.root)
			.env("SURREALDB_HOST", &self.store)
			.env("SURREALDB_NAMESPACE", NAMESPACE)
			.args(args)
			.output()
			.expect("run surrealkit");
		assert!(
			output.status.success(),
			"surrealkit {args:?} failed:\n{}{}",
			String::from_utf8_lossy(&output.stdout),
			String::from_utf8_lossy(&output.stderr)
		);
	}

	async fn open(&self) -> Surreal<Any> {
		connect(self.store.as_str()).await.expect("open the store")
	}
}

fn write(path: &Path, contents: &str) {
	fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
	fs::write(path, contents).expect("write");
}

/// What `database` holds: whether `visit` is defined, and how many visits it has.
/// A database nothing was written to holds neither.
async fn contents(db: &Surreal<Any>, database: &str) -> (bool, i64) {
	db.use_ns(NAMESPACE).use_db(database).await.expect("use database");
	let Ok(mut response) = db
		.query(
			"RETURN (INFO FOR DB).tables.visit != NONE; \
			 RETURN (SELECT count() FROM visit GROUP ALL)[0].count ?? 0;",
		)
		.await
		.and_then(|r| r.check())
	else {
		return (false, 0);
	};
	let defined: Option<bool> = response.take(0).expect("table check");
	let rows: Option<i64> = response.take(1).expect("row count");
	(defined.unwrap_or(false), rows.unwrap_or(0))
}

#[tokio::test]
async fn seed_writes_to_the_named_target() {
	let project = Project::new();
	project.run(&["sync", "--target", "other"]);
	project.run(&["seed", "--target", "other"]);

	let db = project.open().await;
	assert_eq!(contents(&db, "other").await, (true, 1), "schema and seed both in `other`");
	assert_eq!(contents(&db, "dev").await, (false, 0), "nothing in the primary target");
}

#[tokio::test]
async fn sync_and_seed_follow_the_primary_target_together() {
	let project = Project::new();
	project.run(&["sync"]);
	project.run(&["seed"]);

	let db = project.open().await;
	assert_eq!(contents(&db, "dev").await, (true, 1), "schema and seed both in `dev`");
}

#[tokio::test]
async fn a_db_flag_without_target_beats_the_primary_target() {
	let project = Project::new();
	project.run(&["sync", "--db", "scratch"]);
	project.run(&["seed", "--db", "scratch"]);

	let db = project.open().await;
	assert_eq!(contents(&db, "scratch").await, (true, 1), "schema and seed both in `scratch`");
	assert_eq!(contents(&db, "dev").await, (false, 0), "nothing in the primary target");
}
