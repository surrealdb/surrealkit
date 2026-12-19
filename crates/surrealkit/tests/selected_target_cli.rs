//! A named target must select the connection before the command can write.
//! Each invocation sees its own empty memory engine.
#![cfg(all(feature = "cli", feature = "kv-mem"))]

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use tempfile::TempDir;

const PRIMARY: &str = r#"
[target.first]
ns = "local"
db = "first"
primary = true

[target.second]
ns = "local"
db = "second"

[typegen]
schema_version = 2
"#;

const COMMANDS: &[&[&str]] =
	&[&["setup"], &["seed"], &["status"], &["apply", "assert.surql"], &["typegen", "--stdout"]];

fn project(config: &str, expected: &str) -> TempDir {
	let tmp = TempDir::new().expect("temporary project");
	let root = tmp.path();
	fs::write(root.join("surrealkit.toml"), config).expect("target configuration");
	let check = format!(
		r#"IF session::ns() != "local" OR session::db() != "{expected}" {{ THROW "wrong target" }};"#
	);
	fs::write(root.join("assert.surql"), &check).expect("selection assertion");
	for (folder, sql) in [("cli", check.as_str()), ("env", "THROW 'wrong folder';")] {
		let dir = root.join(folder);
		fs::create_dir_all(dir.join("seed")).expect("seed directory");
		fs::write(dir.join("setup.surql"), sql).expect("setup script");
		fs::write(dir.join("seed/check.surql"), sql).expect("seed script");
	}
	tmp
}

/// How the ambient connection is named. `--host`/`--ns`/`--db` select it over the
/// primary target. The same values in `SURREALDB_*` leave the primary in charge.
#[derive(Clone, Copy)]
enum Ambient {
	Flags,
	Env,
}

fn invoke(root: &Path, selection: &[&str], command: &[&str]) -> Output {
	invoke_with(Ambient::Flags, root, selection, command)
}

fn invoke_with(ambient: Ambient, root: &Path, selection: &[&str], command: &[&str]) -> Output {
	let mut cmd = Command::new(env!("CARGO_BIN_EXE_surrealkit"));
	cmd.current_dir(root)
		.env_clear()
		.env("SURREALDB_FOLDER", "env")
		.env("TOKIO_WORKER_THREADS", "2");
	match ambient {
		Ambient::Flags => {
			cmd.args(["--host", "mem://", "--ns", "local", "--db", "ambient"]);
		}
		Ambient::Env => {
			cmd.env("SURREALDB_HOST", "mem://")
				.env("SURREALDB_NAMESPACE", "local")
				.env("SURREALDB_NAME", "ambient");
		}
	}
	cmd.args(["--folder", "cli"])
		.args(selection)
		.args(command)
		.output()
		.expect("run selected command")
}

fn check_selected(config: &str, selection: &[&str], expected: &str) {
	check_selected_with(Ambient::Flags, config, selection, expected);
}

fn check_selected_with(ambient: Ambient, config: &str, selection: &[&str], expected: &str) {
	let tmp = project(config, expected);
	for command in COMMANDS {
		let result = invoke_with(ambient, tmp.path(), selection, command);
		assert!(result.status.success(), "{selection:?} {command:?} {result:?}");
		if command[0] == "typegen" {
			let doc: serde_json::Value =
				serde_json::from_slice(&result.stdout).expect("typegen JSON document");
			assert_eq!(doc["provenance"]["source"]["database"], expected);
		}
	}
}

#[test]
fn explicit_target_overrides_the_primary_and_the_ambient_database() {
	check_selected(PRIMARY, &["--target", "second"], "second");
}

#[test]
fn primary_only_and_ambient_defaults_follow_selection() {
	check_selected_with(Ambient::Env, PRIMARY, &[], "first");
	let only = "[target.only]\ndb='single'\n[typegen]\nschema_version=2";
	check_selected_with(Ambient::Env, only, &[], "single");
	check_selected_with(Ambient::Env, "[typegen]\nschema_version=2", &[], "ambient");
}

#[test]
fn connection_flags_select_the_ambient_database_over_declared_targets() {
	check_selected(PRIMARY, &[], "ambient");
	check_selected("[target.only]\ndb='single'\n[typegen]\nschema_version=2", &[], "ambient");
}

#[test]
fn refuse_multiple_destinations_before_setup_or_application() {
	let tmp = project(PRIMARY, "ambient");
	for selection in [&["--all"][..], &["-t", "first", "-t", "second"]] {
		for command in COMMANDS {
			let result = invoke(tmp.path(), selection, command);
			assert!(!result.status.success(), "{command:?} {result:?}");
			assert!(
				String::from_utf8_lossy(&result.stderr).contains("one database target"),
				"{result:?}"
			);
		}
	}
}

#[test]
fn tests_never_silently_ignore_an_explicit_database_selection() {
	let tmp = project(PRIMARY, "ambient");
	for selection in [&["--all"][..], &["-t", "second"]] {
		let result = invoke(tmp.path(), selection, &["test"]);
		assert!(!result.status.success());
		assert!(
			String::from_utf8_lossy(&result.stderr).contains("per-suite databases"),
			"{result:?}"
		);
	}
}
