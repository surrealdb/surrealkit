//! The `typegen` command's TypeScript output options (#75), through the binary.

use std::fs;
use std::process::Command;

/// Run the binary with an unreachable ambient connection, 127.0.0.1:1. It comes from
/// `SURREALDB_HOST`, not `--host`, because `--host` without `--target` selects the
/// ambient connection over a declared target.
fn surrealkit(dir: &std::path::Path, args: &[&str]) -> (bool, String) {
	let output = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(dir)
		.env("SURREALDB_HOST", "http://127.0.0.1:1")
		.args(args)
		.output()
		.expect("run surrealkit");
	let text = format!(
		"{}{}",
		String::from_utf8_lossy(&output.stdout),
		String::from_utf8_lossy(&output.stderr)
	);
	(output.status.success(), text)
}

/// Run the binary against its embedded in-memory engine (a fresh, empty database
/// per invocation). Returns the exit code and the combined output.
fn surrealkit_mem(dir: &std::path::Path, args: &[&str]) -> (Option<i32>, String) {
	let output = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(dir)
		.args(["--host", "mem://"])
		.args(args)
		.output()
		.expect("run surrealkit");
	let text = format!(
		"{}{}",
		String::from_utf8_lossy(&output.stdout),
		String::from_utf8_lossy(&output.stderr)
	);
	(output.status.code(), text)
}

#[test]
fn typegen_check_exits_non_zero_on_drift_and_writes_nothing() {
	let tmp = tempfile::TempDir::new().expect("tempdir");
	fs::write(tmp.path().join("surrealkit.toml"), "[typegen]\ntypescript = \"types\"\n")
		.expect("config");
	let json = tmp.path().join("database/types/schema.json");
	let ts = tmp.path().join("types/index.ts");

	let (code, text) = surrealkit_mem(tmp.path(), &["typegen", "--check"]);
	assert_eq!(code, Some(1), "{text}");
	assert!(text.contains("missing"), "{text}");
	assert!(!json.exists() && !ts.exists(), "--check must not write");

	let (code, text) = surrealkit_mem(tmp.path(), &["typegen"]);
	assert_eq!(code, Some(0), "{text}");
	let (code, text) = surrealkit_mem(tmp.path(), &["typegen", "--check"]);
	assert_eq!(code, Some(0), "an unchanged schema is up to date despite generatedAt: {text}");

	fs::write(&ts, "// edited\n").expect("edit");
	let (code, text) = surrealkit_mem(tmp.path(), &["typegen", "--check"]);
	assert_eq!(code, Some(1), "{text}");
	assert!(text.contains("stale:") && text.contains("index.ts"), "{text}");
	assert_eq!(fs::read_to_string(&ts).unwrap(), "// edited\n");
}

#[test]
fn typegen_without_generated_at_is_byte_for_byte_repeatable() {
	let tmp = tempfile::TempDir::new().expect("tempdir");
	let json = tmp.path().join("database/types/schema.json");
	let (code, text) = surrealkit_mem(tmp.path(), &["typegen", "--no-generated-at"]);
	assert_eq!(code, Some(0), "{text}");
	let first = fs::read(&json).expect("json written");
	assert!(!String::from_utf8_lossy(&first).contains("generatedAt"));

	fs::write(tmp.path().join("surrealkit.toml"), "[typegen]\ngenerated_at = false\n")
		.expect("config");
	let (code, text) = surrealkit_mem(tmp.path(), &["typegen"]);
	assert_eq!(code, Some(0), "{text}");
	assert!(text.contains("is up to date"), "unchanged bytes are not rewritten: {text}");
	assert_eq!(fs::read(&json).unwrap(), first);
}

#[test]
fn typegen_check_and_stdout_are_exclusive() {
	let tmp = tempfile::TempDir::new().expect("tempdir");
	let (ok, text) = surrealkit(tmp.path(), &["typegen", "--check", "--stdout"]);
	assert!(!ok);
	assert!(text.contains("cannot be used with"), "{text}");
}

#[test]
fn typegen_offers_a_typescript_flag() {
	let tmp = tempfile::TempDir::new().expect("tempdir");
	let (_, help) = surrealkit(tmp.path(), &["typegen", "--help"]);
	assert!(help.contains("--typescript <PATH>"), "{help}");
}

#[test]
fn a_misspelt_typegen_key_fails_before_connecting() {
	let tmp = tempfile::TempDir::new().expect("tempdir");
	fs::write(tmp.path().join("surrealkit.toml"), "[typegen]\ntypescrpt = \"types\"\n")
		.expect("config");
	let (ok, text) = surrealkit(tmp.path(), &["typegen"]);
	assert!(!ok);
	assert!(text.contains("unknown field `typescrpt`"), "{text}");
	assert!(!text.contains("127.0.0.1:1"), "the config error must come before connecting: {text}");
}

#[test]
fn typegen_connects_to_the_selected_target_not_the_ambient_one() {
	// The ambient connection is 127.0.0.1:1 (see `surrealkit`); each target names
	// its own unreachable port, so the connect error shows which one was used.
	let tmp = tempfile::TempDir::new().expect("tempdir");
	fs::write(
		tmp.path().join("surrealkit.toml"),
		"[target.acme]\nhost = \"http://127.0.0.1:2\"\n\n\
		 [target.globex]\nhost = \"http://127.0.0.1:3\"\nprimary = true\n",
	)
	.expect("config");

	let (ok, text) =
		surrealkit(tmp.path(), &["--connect-timeout-secs", "5", "typegen", "--target", "acme"]);
	assert!(!ok);
	assert!(text.contains("127.0.0.1:2"), "--target must pick the database: {text}");

	let (ok, text) = surrealkit(tmp.path(), &["--connect-timeout-secs", "5", "typegen"]);
	assert!(!ok);
	assert!(text.contains("127.0.0.1:3"), "the primary target is the default: {text}");

	// `--host` without `--target` names the connection to use instead of the primary.
	let (ok, text) = surrealkit(
		tmp.path(),
		&["--connect-timeout-secs", "5", "--host", "http://127.0.0.1:4", "typegen"],
	);
	assert!(!ok);
	assert!(text.contains("127.0.0.1:4"), "--host beats the primary target: {text}");

	// A named target still wins over the flag.
	let (ok, text) = surrealkit(
		tmp.path(),
		&[
			"--connect-timeout-secs",
			"5",
			"--host",
			"http://127.0.0.1:4",
			"typegen",
			"--target",
			"acme",
		],
	);
	assert!(!ok);
	assert!(text.contains("127.0.0.1:2"), "--target beats --host: {text}");

	let (ok, text) = surrealkit(tmp.path(), &["typegen", "--all"]);
	assert!(!ok);
	assert!(text.contains("one database target at a time"), "{text}");
}

#[test]
fn a_contradictory_typegen_config_fails_before_connecting() {
	let tmp = tempfile::TempDir::new().expect("tempdir");
	fs::write(
		tmp.path().join("surrealkit.toml"),
		"[typegen]\ntypescript = \"types/database.ts\"\nfilename = \"other.ts\"\n",
	)
	.expect("config");
	let (ok, text) = surrealkit(tmp.path(), &["typegen"]);
	assert!(!ok);
	assert!(text.contains("already names a file"), "{text}");
	assert!(!text.contains("127.0.0.1:1"), "the config error must come before connecting: {text}");

	// A file on the command line overrides the configured name instead of
	// clashing with it.
	fs::write(
		tmp.path().join("surrealkit.toml"),
		"[typegen]\ntypescript = \"types\"\nfilename = \"other.ts\"\n",
	)
	.expect("config");
	let (ok, text) = surrealkit(tmp.path(), &["typegen", "--typescript", "types/database.ts"]);
	assert!(!ok);
	assert!(text.contains("127.0.0.1:1"), "expected to get as far as connecting: {text}");
}

#[cfg(feature = "kv-mem")]
mod document_parity {
	use std::path::Path;
	use std::process::Output;

	use serde_json::Value;
	use tempfile::TempDir;

	use super::*;

	fn cli(root: &Path, host: &str, args: &[&str]) -> Output {
		Command::new(env!("CARGO_BIN_EXE_surrealkit"))
			.current_dir(root)
			.env_remove("SURREAL_KIT_JSON")
			.args(["--host", host, "--ns", "sample", "--db", "catalog", "--folder", "database"])
			.args(args)
			.output()
			.expect("run typegen")
	}

	fn success(out: Output) -> Vec<u8> {
		assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
		out.stdout
	}

	fn rejected_json(out: Output, expected: &str) {
		assert!(!out.status.success());
		assert!(out.stdout.is_empty());
		let err: Value = serde_json::from_slice(&out.stderr).expect("one JSON error");
		assert!(err["message"].as_str().is_some_and(|s| s.contains(expected)), "{err}");
	}

	#[test]
	fn json_stdout_and_files_agree_on_the_configured_document() {
		for version in [1, 2] {
			let dir = TempDir::new().expect("project");
			let root = dir.path();
			let json = root.join("catalog.json");
			let ts = root.join("interfaces.ts");
			fs::write(
				root.join("surrealkit.toml"),
				format!("[typegen]\nschema_version = {version}\ngenerated_at = false\njson = 'catalog.json'\ntypescript = 'interfaces.ts'\n"),
			)
			.expect("config");
			let dry = success(cli(root, "mem://", &["typegen", "--json"]));
			assert!(!json.exists() && !ts.exists());
			let doc: Value = serde_json::from_slice(&dry).expect("one document");
			assert_eq!(doc["version"], version);
			assert!(doc.get("generatedAt").is_none());
			let stdout = success(cli(root, "mem://", &["typegen", "--stdout"]));
			assert!(!json.exists());
			let types = fs::read(&ts).expect("stdout still writes TypeScript");
			fs::remove_file(&ts).expect("remove first types");
			success(cli(root, "mem://", &["typegen"]));
			assert_eq!(fs::read(&ts).expect("types"), types);
			assert_eq!(fs::read(&json).expect("JSON"), stdout);
			assert_eq!(stdout, dry);
		}
	}

	#[test]
	fn json_honors_the_timestamp_flag_and_rejects_invalid_config() {
		let dir = TempDir::new().expect("project");
		let root = dir.path();
		let dry =
			success(cli(root, "mem://", &["--json", "typegen", "--no-generated-at", "--compact"]));
		let doc: Value = serde_json::from_slice(&dry).expect("compact JSON");
		assert!(doc.get("generatedAt").is_none());
		for (config, message) in [
			("[typegen.acknowledge]\nunrecognized = ' '", "has no reason"),
			("[typegen]\nschema_version = 3", "is not supported"),
		] {
			fs::write(root.join("surrealkit.toml"), config).expect("config");
			rejected_json(cli(root, "mem://", &["typegen", "--json"]), message);
		}
		assert!(!root.join("database/types/schema.json").exists());
	}

	#[cfg(feature = "kv-surrealkv")]
	#[test]
	fn strict_json_refuses_diagnostics_until_acknowledged() {
		let dir = TempDir::new().expect("project");
		let root = dir.path();
		let host = "surrealkv://./data";
		fs::write(
			root.join("schema.surql"),
			"DEFINE TABLE shape SCHEMAFULL; DEFINE FIELD plain ON shape TYPE object;",
		)
		.expect("schema");
		success(cli(root, host, &["apply", "schema.surql"]));
		let config = root.join("surrealkit.toml");
		let base = "[typegen]\nschema_version = 2\nstrict = true\n";
		fs::write(&config, base).expect("config");
		rejected_json(cli(root, host, &["typegen", "--json"]), "object-without-fields");
		fs::write(
			&config,
			format!(
				"{base}[typegen.acknowledge]\nobject-without-fields = 'empty object by design'\n"
			),
		)
		.expect("acknowledgment");
		let bytes = success(cli(root, host, &["typegen", "--json"]));
		let doc: Value = serde_json::from_slice(&bytes).expect("accepted JSON");
		assert_eq!(doc["diagnostics"][0]["code"], "object-without-fields");
		let output = root.join("database/types/schema.json");
		assert!(!output.exists());
		success(cli(root, host, &["typegen"]));
		assert_eq!(fs::read(output).expect("written JSON"), bytes);
	}
	#[test]
	fn nested_project_output_paths_belong_to_the_config_unless_overridden() {
		let project = TempDir::new().expect("project");
		let root = project.path();
		let here = root.join("nested");
		let schema = here.join("database/schema");
		fs::create_dir_all(&schema).expect("schema folder");
		fs::write(schema.join("item.surql"), "DEFINE TABLE item SCHEMAFULL;").expect("schema");
		fs::write(
			root.join("surrealkit.toml"),
			"[typegen]\nschema_version = 2\njson = 'generated/catalog.json'\ntypescript = 'generated/model.ts'\n",
		).expect("config");
		let dry = success(cli(&here, "mem://", &["typegen", "--json"]));
		assert_eq!(serde_json::from_slice::<Value>(&dry).expect("document")["version"], 2);
		assert!(!root.join("generated").exists());
		let json = root.join("generated/catalog.json");
		let ts = root.join("generated/model.ts");
		for command in ["typegen", "compile", "sync"] {
			success(cli(&here, "mem://", &[command]));
			let written = fs::read(&json).expect("project JSON");
			assert_eq!(serde_json::from_slice::<Value>(&written).expect("document")["version"], 2);
			if command == "typegen" {
				assert_eq!(written, dry);
			}
			fs::remove_file(&json).expect("reset project JSON");
			fs::remove_file(&ts).expect("reset project types");
			assert!(!here.join("generated").exists());
		}
		success(cli(
			&here,
			"mem://",
			&["typegen", "--out", "local.json", "--typescript", "local.ts"],
		));
		assert!(here.join("local.json").is_file() && here.join("local.ts").is_file());
		assert!(!json.exists() && !ts.exists());
	}

	#[test]
	fn nested_cli_requires_the_project_root_for_configured_commands() {
		let project = TempDir::new().expect("project");
		let root = project.path();
		let here = root.join("nested");
		let schema = here.join("database/schema");
		fs::create_dir_all(&schema).expect("folder");
		fs::write(schema.join("item.surql"), "DEFINE TABLE item SCHEMAFULL;").expect("schema");
		// Neither empty fixture can execute a program. Check the directory decision first.
		for settings in [
			"[typegen.emit.example]\ncommand = []\nout = 'generated'",
			"typescript = 'generated/model.ts'\nformat = ' '",
		] {
			fs::write(
				root.join("surrealkit.toml"),
				format!("[typegen]\nschema_version = 2\n{settings}\n"),
			)
			.expect("config");
			let dry = success(cli(&here, "mem://", &["typegen", "--json"]));
			assert_eq!(serde_json::from_slice::<Value>(&dry).expect("document")["version"], 2);
			success(cli(&here, "mem://", &["sync", "--dry-run"]));
			for args in [
				&["typegen"][..],
				&["typegen", "--stdout"][..],
				&["typegen", "--check"][..],
				&["typegen", "--from", "missing.json"][..],
				&["compile"][..],
				&["sync"][..],
			] {
				let out = cli(&here, "mem://", args);
				let text = String::from_utf8_lossy(&out.stderr);
				assert!(!out.status.success() && text.contains("project root"), "{args:?} {text}");
			}
			assert!(!root.join("generated").exists() && !here.join("generated").exists());
			assert!(!here.join("database/types").exists());
		}
	}
}

#[test]
fn typegen_under_json_honours_check_and_generated_at() {
	let tmp = tempfile::TempDir::new().expect("tempdir");

	// `--json typegen --no-generated-at` emits the schema document on stdout with
	// an empty `generatedAt` field, and writes no files on disk.
	let out = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(tmp.path())
		.args(["--json", "--host", "mem://", "typegen", "--no-generated-at"])
		.output()
		.expect("run surrealkit");
	assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
	let doc: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json stdout");
	assert!(doc.get("generatedAt").is_none(), "{doc}");
	assert!(!tmp.path().join("database/types/schema.json").exists());

	// `--json typegen --check` checks disk drift rather than returning 0 with a
	// fresh document on stdout.
	let check = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(tmp.path())
		.args(["--json", "--host", "mem://", "typegen", "--check"])
		.output()
		.expect("run surrealkit");
	assert_eq!(check.status.code(), Some(1), "{}", String::from_utf8_lossy(&check.stderr));
	assert!(check.stdout.is_empty(), "{}", String::from_utf8_lossy(&check.stdout));
	let envelope: serde_json::Value =
		serde_json::from_slice(&check.stderr).expect("json error envelope");
	assert!(envelope["message"].as_str().unwrap_or_default().contains("missing"), "{envelope}");
}
