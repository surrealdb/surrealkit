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

fn invoke(root: &Path, selection: &[&str], command: &[&str]) -> Output {
	Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(root)
		.env_clear()
		.env("SURREALDB_FOLDER", "env")
		.env("TOKIO_WORKER_THREADS", "2")
		.args(["--host", "mem://", "--ns", "local", "--db", "ambient", "--folder", "cli"])
		.args(selection)
		.args(command)
		.output()
		.expect("run selected command")
}

fn check_selected(config: &str, selection: &[&str], expected: &str) {
	let tmp = project(config, expected);
	for command in COMMANDS {
		let result = invoke(tmp.path(), selection, command);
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
	check_selected(PRIMARY, &[], "first");
	check_selected("[target.only]\ndb='single'\n[typegen]\nschema_version=2", &[], "single");
	check_selected("[typegen]\nschema_version=2", &[], "ambient");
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
