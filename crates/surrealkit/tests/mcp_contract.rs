//! Contract tests for the MCP surface.
//!
//! These assert the *invariants* rather than the exact catalog, so they keep
//! holding as tools are added. The one that matters most is the annotation
//! contract: a host's approval prompt is driven entirely by `destructiveHint`
//! and `readOnlyHint`, so a tool that can drop a table while advertising itself
//! as read-only would silently bypass the only real safety boundary there is.

use std::collections::BTreeSet;

use surrealkit::config::DbOverrides;
use surrealkit::mcp::{ServerConfig, SurrealKitMcp};

fn server() -> SurrealKitMcp {
	let root = std::env::current_dir().expect("cwd");
	let config = ServerConfig::new(root, DbOverrides::default(), Vec::new()).expect("config");
	SurrealKitMcp::new(config)
}

fn tools() -> Vec<rmcp::model::Tool> {
	server().tool_list()
}

/// Tools that can remove data or overwrite files. Kept as an explicit list so
/// that adding a destructive tool without gating it fails here rather than in
/// someone's database.
const DESTRUCTIVE: &[&str] = &[
	"apply",
	"rollout_baseline",
	"rollout_complete",
	"rollout_discard",
	"rollout_rollback",
	"rollout_up",
	"sync",
	"test",
];

#[test]
fn every_tool_declares_all_three_behaviour_hints() {
	for tool in tools() {
		let annotations =
			tool.annotations.as_ref().unwrap_or_else(|| panic!("{} has no annotations", tool.name));
		assert!(
			annotations.read_only_hint.is_some(),
			"{} does not declare readOnlyHint; the host cannot tell whether to prompt",
			tool.name
		);
		assert!(
			annotations.destructive_hint.is_some(),
			"{} does not declare destructiveHint",
			tool.name
		);
		assert!(
			annotations.idempotent_hint.is_some(),
			"{} does not declare idempotentHint",
			tool.name
		);
	}
}

#[test]
fn destructive_tools_are_annotated_destructive_and_not_read_only() {
	let expected: BTreeSet<&str> = DESTRUCTIVE.iter().copied().collect();
	for tool in tools() {
		let annotations = tool.annotations.as_ref().expect("annotations");
		let name: &str = &tool.name;
		if expected.contains(name) {
			assert_eq!(
				annotations.destructive_hint,
				Some(true),
				"{name} can remove data but is not annotated destructive"
			);
			assert_eq!(
				annotations.read_only_hint,
				Some(false),
				"{name} can remove data but claims to be read-only"
			);
		}
	}
}

#[test]
fn read_only_tools_never_claim_to_be_destructive() {
	for tool in tools() {
		let annotations = tool.annotations.as_ref().expect("annotations");
		if annotations.read_only_hint == Some(true) {
			assert_eq!(
				annotations.destructive_hint,
				Some(false),
				"{} is both read-only and destructive, which cannot be true",
				tool.name
			);
		}
	}
}

#[test]
fn destructive_tools_take_a_confirm_flag() {
	// The gate is not an authorization boundary -- the caller fills `confirm` in
	// itself -- but a destructive tool that cannot be gated at all has no way to
	// surface its blast radius before running.
	for tool in tools() {
		let name: &str = &tool.name;
		if !DESTRUCTIVE.contains(&name) {
			continue;
		}
		// `test` creates and drops its own isolated namespaces rather than
		// touching the caller's data, so it is deliberately not gated.
		if name == "test" {
			continue;
		}
		let schema = serde_json::to_value(&tool.input_schema).expect("schema");
		let properties = schema.get("properties").expect("properties");
		assert!(
			properties.get("confirm").is_some(),
			"{name} is destructive but has no `confirm` parameter"
		);
	}
}

#[test]
fn every_tool_has_a_description_that_says_more_than_its_name() {
	for tool in tools() {
		let description =
			tool.description.as_ref().unwrap_or_else(|| panic!("{} has no description", tool.name));
		assert!(
			description.len() > 40,
			"{}'s description is too thin to choose from: {description:?}",
			tool.name
		);
	}
}

#[test]
fn tool_names_are_unique_and_host_safe() {
	let mut seen = BTreeSet::new();
	for tool in tools() {
		assert!(seen.insert(tool.name.clone()), "duplicate tool name {}", tool.name);
		assert!(
			tool.name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
			"{} is not a safe tool name: many hosts restrict these to [A-Za-z0-9_-]",
			tool.name
		);
		assert!(tool.name.len() <= 64, "{} is too long for some hosts", tool.name);
	}
}

#[test]
fn the_catalog_covers_every_cli_capability() {
	// Parity with the CLI is the whole point: a capability reachable from the
	// terminal but not from an agent is a gap, not a design choice.
	let names: BTreeSet<String> = tools().into_iter().map(|t| t.name.to_string()).collect();
	for expected in [
		"init",
		"setup",
		"sync",
		"seed",
		"apply",
		"typegen",
		"compile",
		"test",
		"project_info",
		"rollout_baseline",
		"rollout_plan",
		"rollout_lint",
		"rollout_start",
		"rollout_complete",
		"rollout_rollback",
		"rollout_repair",
		"rollout_status",
		"rollout_up",
		"rollout_freeze",
		"rollout_discard",
		"compat_status",
		"compat_raise",
	] {
		assert!(names.contains(expected), "missing tool {expected}; have {names:?}");
	}
}

#[test]
fn compile_is_read_only_and_rejects_output_and_connection_options() {
	use surrealkit::mcp::tools::CompileInput;

	let tool = tools().into_iter().find(|tool| tool.name == "compile").expect("compile tool");
	let hints = tool.annotations.expect("annotations");
	assert_eq!(hints.read_only_hint, Some(true));
	assert_eq!(hints.destructive_hint, Some(false));
	assert_eq!(hints.idempotent_hint, Some(true));
	assert_eq!(hints.open_world_hint, Some(false));
	let schema = serde_json::to_value(tool.input_schema).expect("schema");
	assert_eq!(schema["additionalProperties"], false);
	for key in ["target", "host", "write", "out", "emit", "format", "command", "allow_experimental"]
	{
		assert!(schema["properties"].get(key).is_none());
		assert!(serde_json::from_value::<CompileInput>(serde_json::json!({(key): true})).is_err());
	}
}

#[tokio::test]
async fn compile_uses_only_project_and_explicit_variables_and_reports_errors() {
	use std::fs;

	use rmcp::handler::server::wrapper::Parameters;
	use surrealkit::mcp::tools::CompileInput;

	let tmp = tempfile::TempDir::new().expect("tempdir");
	let root = tmp.path();
	fs::create_dir_all(root.join("sub/database/schema")).unwrap();
	fs::write(root.join("surrealkit.toml"), "[variables]\nentity = 'project'\n").unwrap();
	let cfg = ServerConfig::new(
		root.join("sub"),
		DbOverrides::default(),
		vec![("entity".into(), "from_flag".into())],
	)
	.unwrap()
	.with_dotenv([("ambient".into(), "local".into())].into());
	let server = SurrealKitMcp::new(cfg);
	let compile = || server.compile(Parameters(CompileInput::default()));
	let path = root.join("sub/database/schema/item.surql");
	fs::write(&path, "DEFINE TABLE ${ambient} SCHEMAFULL;").unwrap();
	let error = compile().await;
	assert_eq!(error.is_error, Some(true));
	let text = serde_json::to_string(&error.content).unwrap();
	if !cfg!(feature = "kv-mem") {
		assert!(text.contains("kv-mem"), "{text}");
		return;
	}
	assert!(text.contains("AMBIENT"), "{text}");
	fs::write(&path, "DEFINE TABLE ${entity} SCHEMAFULL;").unwrap();
	let doc = compile().await.structured_content.expect("server variable");
	assert_eq!(doc["tables"][0]["name"], "from_flag");
	let result = server
		.compile(Parameters(CompileInput {
			vars: [("entity".into(), "from_call".into())].into(),
			..CompileInput::default()
		}))
		.await;
	assert_eq!(result.structured_content.unwrap()["tables"][0]["name"], "from_call");
	let config = root.join("surrealkit.toml");
	fs::write(&config, "[typegen]\nengine = '3.1'\n").unwrap();
	let mismatch = compile().await;
	assert_eq!(mismatch.is_error, Some(true));
	assert!(serde_json::to_string(&mismatch.content).unwrap().contains("compile-engine-mismatch"));
	fs::write(config, "").unwrap();
	fs::write(&path, "REMOVE TABLE item;").unwrap();
	let error = compile().await;
	assert_eq!(error.is_error, Some(true));
	assert!(error.structured_content.is_none());
	assert!(!root.join("sub/database/types").exists());
}

/// A server given the project's `.env` resolves `${KEY}` from it under the key's own name,
/// below the server's `--var` flags and a call's `vars`, above `surrealkit.toml`.
#[test]
fn template_variables_resolve_from_the_servers_dotenv() {
	use std::collections::HashMap;
	use std::sync::Arc;

	use surrealkit::mcp::{CallContext, WorkRequest};

	let tmp = tempfile::TempDir::new().expect("tempdir");
	std::fs::write(
		tmp.path().join("surrealkit.toml"),
		"[variables]\nmcp_dotenv_test_secret = \"from_toml\"\nmcp_dotenv_test_other = \"toml_only\"\n",
	)
	.expect("config");
	let dotenv: HashMap<String, String> = [
		("MCP_DOTENV_TEST_SECRET".to_string(), "from_dotenv".to_string()),
		("MCP_DOTENV_TEST_FLAG".to_string(), "from_dotenv".to_string()),
	]
	.into();
	let config = ServerConfig::new(
		tmp.path().to_path_buf(),
		DbOverrides::default(),
		vec![("MCP_DOTENV_TEST_FLAG".to_string(), "from_flag".to_string())],
	)
	.expect("config")
	.with_dotenv(dotenv);
	let ctx = CallContext::resolve(&Arc::new(config), &WorkRequest::default()).expect("context");
	assert_eq!(ctx.vars.apply("${mcp_dotenv_test_secret}").unwrap(), "from_dotenv");
	assert_eq!(ctx.vars.apply("${MCP_DOTENV_TEST_FLAG}").unwrap(), "from_flag");
	assert_eq!(ctx.vars.apply("${MCP_DOTENV_TEST_OTHER}").unwrap(), "toml_only");
}

#[cfg(feature = "kv-mem")]
mod typegen_snapshot {
	use std::fs;

	use rmcp::handler::server::wrapper::Parameters;
	use rmcp::model::CallToolResult;
	use serde_json::Value;
	use surrealkit::mcp::tools::TypegenInput;
	use surrealkit::typegen::{LoadedDocument, canonical::semantic_digest, load_document};
	use tempfile::TempDir;

	use super::*;

	async fn generate(dir: &TempDir, config: &str, write: bool) -> CallToolResult {
		fs::write(dir.path().join("surrealkit.toml"), config).expect("configuration");
		let cfg = ServerConfig::new(
			dir.path().to_path_buf(),
			DbOverrides {
				host: Some("mem://".into()),
				ns: Some("sample".into()),
				db: Some("catalog".into()),
				folder: Some("database".into()),
				..DbOverrides::default()
			},
			Vec::new(),
		)
		.expect("server config");
		SurrealKitMcp::new(cfg)
			.typegen(Parameters(TypegenInput {
				confirm_commands: false,
				work: Default::default(),
				write,
			}))
			.await
	}

	async fn check(version: u32, stamp: bool, write: bool) -> Value {
		let dir = TempDir::new().expect("working folder");
		let mut config = format!("[typegen]\nschema_version = {version}\ngenerated_at = {stamp}\n");
		let default_path = dir.path().join("database/types/schema.json");
		let ts = dir.path().join("interfaces.ts");
		let path = if version == 2 {
			let json = dir.path().join("catalog.json");
			config.push_str(&format!(
				"json = {}\ntypescript = {}\n",
				toml::Value::String(json.display().to_string()),
				toml::Value::String(ts.display().to_string()),
			));
			json
		} else {
			default_path.clone()
		};
		let result = generate(&dir, &config, write).await;
		assert_ne!(result.is_error, Some(true), "{:?}", result.content);
		let doc = result.structured_content.expect("typed document");
		let blocks = serde_json::to_value(result.content).expect("content");
		let text = blocks
			.as_array()
			.and_then(|items| items.last())
			.and_then(|item| item["text"].as_str())
			.expect("legacy JSON response");
		assert_eq!(serde_json::from_str::<Value>(text).expect("text document"), doc);
		assert_eq!(doc["version"], version);
		assert_eq!(doc.get("generatedAt").is_some(), version == 1 && stamp);
		if version == 2 {
			assert_eq!(doc["semanticDigest"], semantic_digest(&doc).expect("digest"));
			assert!(!default_path.exists());
			assert_eq!(ts.is_file(), write);
		}
		if write {
			let stored: Value =
				serde_json::from_slice(&fs::read(&path).expect("output")).expect("JSON");
			assert_eq!(doc, stored);
			assert_eq!(
				matches!(load_document(&path).expect("valid document"), LoadedDocument::V2(_)),
				version == 2
			);
		} else {
			assert!(!path.exists());
		}
		doc
	}

	#[tokio::test]
	async fn stamped_v1() {
		for write in [false, true] {
			let doc = check(1, true, write).await;
			assert!(doc["generatedAt"].as_str().is_some_and(|s| !s.is_empty()));
		}
	}

	#[tokio::test]
	async fn unstamped_v1() {
		assert_eq!(check(1, false, false).await, check(1, false, true).await);
	}

	#[tokio::test]
	async fn v2_with_either_clock_setting() {
		for stamp in [false, true] {
			assert_eq!(check(2, stamp, false).await, check(2, stamp, true).await);
		}
	}

	#[tokio::test]
	async fn unsupported_version_never_returns_a_different_document() {
		let dir = TempDir::new().expect("working folder");
		for write in [false, true] {
			let result = generate(&dir, "[typegen]\nschema_version = 3\n", write).await;
			assert_eq!(result.is_error, Some(true));
			assert!(result.structured_content.is_none());
			assert!(!dir.path().join("database/types/schema.json").exists());
		}
	}
}

#[cfg(feature = "kv-mem")]
#[tokio::test]
async fn types_resource_reads_the_written_document_at_the_configured_location() {
	use std::fs;
	use std::sync::Arc;

	use rmcp::handler::server::wrapper::Parameters;
	use serde_json::Value;
	use surrealkit::mcp::tools::TypegenInput;
	use surrealkit::mcp::{CallContext, WorkRequest, resources};

	for output in ["", "json = 'generated/catalog.json'", "json = 'generated'"] {
		let dir = tempfile::TempDir::new().expect("project");
		fs::write(
			dir.path().join("surrealkit.toml"),
			format!("[typegen]\nschema_version = 2\n{output}\n"),
		)
		.expect("config");
		let cfg = ServerConfig::new(
			dir.path().to_path_buf(),
			DbOverrides {
				host: Some("mem://".into()),
				ns: Some("sample".into()),
				db: Some("catalog".into()),
				folder: Some("database".into()),
				..DbOverrides::default()
			},
			Vec::new(),
		)
		.expect("server");
		let work = WorkRequest::default();
		let ctx = CallContext::resolve(&Arc::new(cfg.clone()), &work).expect("context");
		let uri = "surrealkit://types/schema";
		if !output.is_empty() {
			let old = dir.path().join("database/types/schema.json");
			fs::create_dir_all(old.parent().expect("default folder")).expect("folder");
			fs::write(old, r#"{"version":1}"#).expect("previous default");
			assert!(resources::read(&ctx, uri).is_err(), "must not return the stale default");
		}
		let result = SurrealKitMcp::new(cfg)
			.typegen(Parameters(TypegenInput {
				confirm_commands: false,
				work,
				write: true,
			}))
			.await;
		let document = result.structured_content.expect("generated document");
		assert_eq!(document["version"], 2);
		let contents =
			serde_json::to_value(resources::read(&ctx, uri).expect("resource")).expect("contents");
		let text = contents[0]["text"].as_str().expect("resource text");
		assert_eq!(serde_json::from_str::<Value>(text).expect("document"), document);
	}
}

#[test]
fn configured_commands_are_confirmed_by_flag_only() {
	for name in ["sync", "typegen"] {
		let tool = tools().into_iter().find(|tool| tool.name == name).expect("tool");
		let schema = serde_json::to_value(&tool.input_schema).expect("schema");
		let properties = &schema["properties"];
		assert_eq!(properties["confirm_commands"]["type"], "boolean", "{name}");
		for key in ["allow_configured_commands", "command", "format", "emit"] {
			assert!(properties.get(key).is_none(), "{name} must not accept {key}");
		}
	}
}
