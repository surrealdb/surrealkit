//! The regression test that matters most for the stdio transport.
//!
//! On stdio, stdout *is* the JSON-RPC channel. SurrealKit's library modules
//! report progress through `log`, and the CLI's logger writes `info` to stdout --
//! so a single mis-wired logger, one reintroduced `println!`, or a subprocess
//! spawned with inherited stdio silently corrupts every message.
//!
//! Nothing else catches that: the code still compiles, the tools still work in
//! isolation, and the failure shows up as an unparseable frame in somebody's
//! editor. So this drives the real binary and asserts that **every** byte on
//! stdout is JSON-RPC.

use std::io::Write;
use std::process::{Command, Stdio};

use tempfile::TempDir;

/// A scaffolded project to serve.
fn project() -> TempDir {
	let dir = TempDir::new().expect("tempdir");
	let status = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.arg("init")
		.arg("--yes")
		.current_dir(dir.path())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.status()
		.expect("running init");
	assert!(status.success(), "init failed");
	dir
}

/// Drive `surrealkit mcp` with `requests` and return `(stdout, stderr)`.
fn drive(dir: &TempDir, requests: &[&str], verbose: bool) -> (String, String) {
	// A host that cannot be reached is fine: the point is what the server writes,
	// not whether the database answered.
	drive_on(dir, requests, verbose, "http://127.0.0.1:9", false)
}

/// As [`drive`], against `host`. Tools that only misbehave once they reach a
/// database (a formatter runs after typegen succeeds) need a real one: `mem://`.
fn drive_on(
	dir: &TempDir,
	requests: &[&str],
	verbose: bool,
	host: &str,
	allow_commands: bool,
) -> (String, String) {
	let mut cmd = Command::new(env!("CARGO_BIN_EXE_surrealkit"));
	cmd.arg("mcp").current_dir(dir.path());
	if allow_commands {
		cmd.arg("--allow-configured-commands");
	}
	if verbose {
		cmd.arg("--verbose");
	}
	// Exercise the binary as an editor starts it, without Cargo's test stack.
	cmd.env("SURREALDB_HOST", host).env_remove("RUST_MIN_STACK");
	// A separate temporary root lets compile tests observe the engine's
	// cleanup even when the host closes stdin immediately after its request.
	let tmp = dir.path().join("engine-temp");
	std::fs::create_dir_all(&tmp).expect("isolated engine temp directory");
	cmd.env("TMPDIR", &tmp).env("TEMP", &tmp).env("TMP", &tmp);

	let mut child = cmd
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("spawning the server");

	{
		let stdin = child.stdin.as_mut().expect("stdin");
		for request in requests {
			writeln!(stdin, "{request}").expect("writing a request");
		}
	}
	// Dropping stdin closes it, which is how a stdio MCP client says goodbye.
	drop(child.stdin.take());

	let out = child.wait_with_output().expect("waiting for the server");
	(
		String::from_utf8_lossy(&out.stdout).into_owned(),
		String::from_utf8_lossy(&out.stderr).into_owned(),
	)
}

const INITIALIZE: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"purity","version":"0"}}}"#;
const INITIALIZED: &str = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;

/// Assert every non-empty stdout line is a JSON-RPC message, and return them.
fn assert_pure(stdout: &str) -> Vec<serde_json::Value> {
	let mut messages = Vec::new();
	for (index, line) in stdout.lines().enumerate() {
		if line.trim().is_empty() {
			continue;
		}
		let value: serde_json::Value = serde_json::from_str(line).unwrap_or_else(|err| {
			panic!(
				"stdout line {index} is not JSON ({err}); something wrote to stdout on the \
				 JSON-RPC channel:\n{line}"
			)
		});
		assert_eq!(
			value.get("jsonrpc").and_then(|v| v.as_str()),
			Some("2.0"),
			"stdout line {index} is JSON but not JSON-RPC:\n{line}"
		);
		messages.push(value);
	}
	messages
}

#[test]
fn a_tool_call_that_logs_heavily_keeps_stdout_pure() {
	let dir = project();
	// `init` is the loudest tool that needs no database: its template engine
	// reports every file it writes, and those calls used to be `println!`.
	let (stdout, _stderr) = drive(
		&dir,
		&[
			INITIALIZE,
			INITIALIZED,
			r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"init","arguments":{}}}"#,
		],
		false,
	);
	let messages = assert_pure(&stdout);
	assert_eq!(messages.len(), 2, "expected one response per request, got {messages:#?}");
}

#[test]
fn the_progress_a_tool_logs_is_returned_rather_than_printed() {
	let dir = project();
	let (stdout, _stderr) = drive(
		&dir,
		&[
			INITIALIZE,
			INITIALIZED,
			r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"init","arguments":{}}}"#,
		],
		false,
	);
	let messages = assert_pure(&stdout);
	let call =
		messages.iter().find(|m| m.get("id") == Some(&serde_json::json!(2))).expect("response");
	let text = serde_json::to_string(call).expect("serialize");
	assert!(
		text.contains("Using template"),
		"the template engine's progress should reach the caller in the tool result, \
		 not vanish: {text}"
	);
}

#[test]
fn verbose_mode_does_not_leak_debug_logging_onto_stdout() {
	// `-v` raises the log level to debug. If the MCP path ever installed the
	// CLI's logger, this is where it would show.
	let dir = project();
	let (stdout, _stderr) = drive(
		&dir,
		&[
			INITIALIZE,
			INITIALIZED,
			r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"project_info","arguments":{}}}"#,
		],
		true,
	);
	assert_pure(&stdout);
}

#[test]
fn a_failing_tool_call_keeps_stdout_pure() {
	// The error path runs different code: context chains, a different result
	// shape, and a connection failure logged from deep inside the library.
	let dir = project();
	let (stdout, _stderr) = drive(
		&dir,
		&[
			INITIALIZE,
			INITIALIZED,
			r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"setup","arguments":{}}}"#,
		],
		false,
	);
	let messages = assert_pure(&stdout);
	assert_eq!(messages.len(), 2);
}

/// A `[typegen] format` command that prints to stdout, as many formatters do.
#[cfg(unix)]
fn configure_noisy_formatter(dir: &TempDir) -> String {
	use std::os::unix::fs::PermissionsExt;
	let script = dir.path().join("noisy-format.sh");
	std::fs::write(&script, "#!/bin/sh\necho \"NOISY $1\"\n").expect("writing the formatter");
	std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");
	let config = dir.path().join("surrealkit.toml");
	let mut toml = std::fs::read_to_string(&config).unwrap_or_default();
	// The scaffold documents `[typegen]` in comments; only a live table would clash.
	assert!(
		!toml.lines().any(|line| line.trim() == "[typegen]"),
		"the scaffold already has a [typegen] table: {toml}"
	);
	toml.push_str(&format!(
		"\n[typegen]\ntypescript = \"out/index.ts\"\nformat = \"{}\"\n",
		script.display()
	));
	std::fs::write(&config, toml).expect("writing surrealkit.toml");
	"NOISY".to_string()
}

#[cfg(unix)]
#[test]
fn a_formatter_that_prints_to_stdout_keeps_stdout_pure() {
	let dir = project();
	let marker = configure_noisy_formatter(&dir);
	let (stdout, stderr) = drive_on(
		&dir,
		&[
			INITIALIZE,
			INITIALIZED,
			r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"typegen","arguments":{"write":true,"confirm_commands":true}}}"#,
		],
		false,
		"mem://",
		true,
	);
	let messages = assert_pure(&stdout);
	assert_eq!(messages.len(), 2, "expected one response per request, got {messages:#?}");
	let call =
		messages.iter().find(|m| m.get("id") == Some(&serde_json::json!(2))).expect("response");
	assert_ne!(
		call.pointer("/result/isError"),
		Some(&serde_json::json!(true)),
		"typegen must succeed so the formatter actually runs: {call:#?}"
	);
	assert!(
		dir.path().join("out/index.ts").exists(),
		"typegen should have written the TypeScript the formatter ran on"
	);
	assert!(
		stderr.contains(&marker),
		"the formatter's output belongs on stderr, so the run is still visible: {stderr:?}"
	);
}

#[test]
fn the_servers_own_startup_logging_goes_to_stderr() {
	let dir = project();
	let (stdout, stderr) = drive(&dir, &[INITIALIZE, INITIALIZED], false);
	assert_pure(&stdout);
	assert!(
		stderr.contains("serving"),
		"the server should say what it is serving, on stderr: {stderr:?}"
	);
}

#[cfg(all(unix, feature = "kv-mem"))]
mod commands {
	use super::*;
	use serde_json::{Value, json};
	use std::fs;

	fn call(dir: &TempDir, allow: bool, name: &str, arguments: Value) -> Value {
		let request = json!({"jsonrpc":"2.0", "id":2, "method":"tools/call",
			"params":{"name":name, "arguments":arguments}})
		.to_string();
		let (stdout, _) =
			drive_on(dir, &[INITIALIZE, INITIALIZED, &request], false, "mem://", allow);
		let frames = assert_pure(&stdout);
		assert_eq!(frames.len(), 2);
		let result = frames.iter().find(|m| m["id"] == 2).expect("tool response");
		result.get("result").expect("tool result").clone()
	}

	fn project_with_emitter() -> std::io::Result<TempDir> {
		let dir = TempDir::new()?;
		fs::create_dir_all(dir.path().join("database/schema"))?;
		fs::write(dir.path().join("database/schema/task.surql"), "DEFINE TABLE task SCHEMALESS;")?;
		fs::write(
			dir.path().join("surrealkit.toml"),
			r#"
[typegen]
schema_version = 2
json = "out/schema.json"
[typegen.emit.demo]
command = ["sh", "emit.sh"]
out = "out/demo"
"#,
		)?;
		fs::write(
			dir.path().join("emit.sh"),
			r#"cat >/dev/null
echo ran >> calls
echo '{"protocol":1,"files":[{"path":"marker.txt","contents":"generated"}]}'
"#,
		)?;
		Ok(dir)
	}

	#[test]
	fn configured_emitters_require_both_approvals_before_any_output() {
		for (tool, args) in [("sync", json!({"no_prune":true})), ("typegen", json!({"write":true}))]
		{
			let dir = project_with_emitter().unwrap();
			for (startup, confirm) in [(false, false), (true, false), (false, true)] {
				let mut input = args.clone();
				if confirm {
					input["confirm_commands"] = json!(true);
				}
				let result = call(&dir, startup, tool, input);
				assert_eq!(result["isError"], true, "{result}");
				let text = result["content"][0]["text"].as_str().unwrap();
				assert!(
					text.contains("--allow-configured-commands")
						&& text.contains("confirm_commands"),
					"{text}"
				);
				assert!(!dir.path().join("out").exists());
				assert!(!dir.path().join("calls").exists());
			}
			let mut input = args;
			input["confirm_commands"] = json!(true);
			let result = call(&dir, true, tool, input);
			assert_ne!(result["isError"], true, "{result}");
			assert_eq!(fs::read_to_string(dir.path().join("calls")).unwrap(), "ran\n");
			assert_eq!(
				fs::read_to_string(dir.path().join("out/demo/marker.txt")).unwrap(),
				"generated"
			);
			assert!(dir.path().join("out/schema.json").is_file());
		}
	}

	#[test]
	fn preview_and_read_skip_commands_and_command_approval_never_permits_pruning() {
		let dir = project_with_emitter().unwrap();
		for (name, args) in [("sync", json!({"dry_run":true})), ("typegen", json!({}))] {
			let result = call(&dir, false, name, args);
			assert_ne!(result["isError"], true, "{result}");
		}
		let result = call(&dir, true, "sync", json!({"confirm_commands":true}));
		assert_eq!(result["isError"], true, "{result}");
		assert!(result["content"][0]["text"].as_str().unwrap().contains("prune"));
		assert!(!dir.path().join("out").exists());
		assert!(!dir.path().join("calls").exists());
	}

	#[test]
	fn pruning_permission_alone_cannot_launch_the_formatter() {
		let dir = project();
		configure_noisy_formatter(&dir);
		for (name, args) in [("sync", json!({"confirm":true})), ("typegen", json!({"write":true}))]
		{
			let result = call(&dir, true, name, args);
			assert_eq!(result["isError"], true, "{result}");
			assert!(result["content"][0]["text"].as_str().unwrap().contains("confirm_commands"));
			assert!(!dir.path().join("out").exists());
			assert!(!dir.path().join("database/types/schema.json").exists());
		}
	}

	#[test]
	fn offline_compile_matches_the_cli_even_when_commands_are_enabled() {
		let dir = project_with_emitter().unwrap();
		let config = dir.path().join("surrealkit.toml");
		let settings = fs::read_to_string(&config).unwrap();
		fs::write(&config, "[typegen]\nschema_version = 2\n").unwrap();
		let output = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
			.args(["compile", "--stdout"])
			.current_dir(dir.path())
			.output()
			.unwrap();
		assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
		let expected: Value = serde_json::from_slice(&output.stdout).unwrap();
		fs::write(&config, settings).unwrap();
		for allow in [false, true] {
			let result = call(&dir, allow, "compile", json!({"all":true}));
			assert_ne!(result["isError"], true, "{result}");
			assert_eq!(result["structuredContent"], expected);
			assert_eq!(
				serde_json::from_str::<Value>(
					result["content"].as_array().unwrap().last().unwrap()["text"].as_str().unwrap()
				)
				.unwrap(),
				expected
			);
			assert!(!dir.path().join("out").exists());
			assert!(!dir.path().join("calls").exists());
			assert!(!dir.path().join("database/types").exists());
			let temp = dir.path().join("engine-temp/surrealdb");
			if temp.exists() {
				assert_eq!(fs::read_dir(temp).unwrap().count(), 0, "engine files survived exit");
			}
		}
	}

	#[test]
	fn command_confirmation_does_not_carry_to_another_call() {
		let dir = project_with_emitter().unwrap();
		let allowed = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"typegen","arguments":{"write":true,"confirm_commands":true}}}"#;
		let denied = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"typegen","arguments":{"write":true}}}"#;
		let (stdout, _) =
			drive_on(&dir, &[INITIALIZE, INITIALIZED, allowed, denied], false, "mem://", true);
		let messages = assert_pure(&stdout);
		assert_eq!(messages.len(), 3);
		let reply = |id| &messages.iter().find(|m| m["id"] == id).unwrap()["result"];
		assert_ne!(reply(2)["isError"], true);
		assert_eq!(reply(3)["isError"], true);
		assert!(reply(3)["content"][0]["text"].as_str().unwrap().contains("confirm_commands"));
		assert_eq!(fs::read_to_string(dir.path().join("calls")).unwrap(), "ran\n");
	}

	#[test]
	fn an_unused_formatter_does_not_require_command_approval() {
		let dir = project_with_emitter().unwrap();
		fs::write(
			dir.path().join("surrealkit.toml"),
			"[typegen]\njson = 'out/schema.json'\nformat = 'sh emit.sh'\n",
		)
		.unwrap();
		for (name, args) in [("sync", json!({"no_prune":true})), ("typegen", json!({"write":true}))]
		{
			let result = call(&dir, false, name, args);
			assert_ne!(result["isError"], true, "{result}");
			fs::remove_file(dir.path().join("out/schema.json")).unwrap();
			assert!(!dir.path().join("calls").exists());
		}
	}
}
