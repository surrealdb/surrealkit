//! CLI-surface regression tests for the `rollout` command family.
//!
//! Every rollout test before 1.0.0-beta.1 called the library functions directly
//! with a hand-built `RolloutExecutionOpts`, so nothing exercised clap. That is
//! how beta.1 shipped with a positional named `target` shadowing the global
//! `-t/--target`: the rollout id was hoisted into the global `Vec<String>` and
//! rejected as an unknown database target before `rollout::run_start` was ever
//! reached, and `--target` vanished from those subcommands entirely.
//!
//! These tests drive the real binary. `rollout lint` and `rollout plan` never
//! open a connection, so they are fast, hermetic parser probes.

#![expect(clippy::unwrap_used, reason = "test helpers fail the test on any unexpected state")]

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use tempfile::TempDir;

/// Every rollout subcommand that takes a rollout id.
const ID_SUBCOMMANDS: [&str; 7] =
	["start", "complete", "rollback", "status", "lint", "repair", "freeze"];

const ROLLOUT_ID: &str = "20260302153045__demo";

fn write_project(root: &Path, toml: &str) {
	fs::create_dir_all(root.join("database/schema")).expect("schema dir");
	fs::create_dir_all(root.join("database/rollouts")).expect("rollouts dir");
	fs::write(root.join("database/schema/001_fixture.surql"), "DEFINE TABLE fixture SCHEMAFULL;\n")
		.expect("schema source");
	fs::write(root.join("surrealkit.toml"), toml).expect("project marker");
}

fn run(root: &Path, args: &[&str]) -> Output {
	let mut command = Command::new(env!("CARGO_BIN_EXE_surrealkit"));
	command.current_dir(root);
	// A port nothing listens on: any command that gets as far as connecting fails
	// fast and locally, which is all these assertions need.
	command.args(["--host", "http://127.0.0.1:1"]);
	command.args(args);
	command.output().expect("run surrealkit")
}

fn combined(output: &Output) -> String {
	format!(
		"{}{}",
		String::from_utf8_lossy(&output.stdout),
		String::from_utf8_lossy(&output.stderr)
	)
}

/// The regression itself: a rollout id must never be read as a database target.
#[test]
fn rollout_id_is_not_parsed_as_a_database_target() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");

	for subcommand in ID_SUBCOMMANDS {
		let output = run(root, &["rollout", subcommand, ROLLOUT_ID]);
		let text = combined(&output);
		assert!(
			!text.contains("unknown target"),
			"`rollout {subcommand} <id>` parsed the rollout id as a --target name: {text}"
		);
		assert!(
			!text.contains(ROLLOUT_ID) || !text.contains("declared targets"),
			"`rollout {subcommand} <id>` leaked the rollout id into target resolution: {text}"
		);
	}
}

/// `lint` never connects, so its error proves the id reached the rollout code.
#[test]
fn rollout_lint_receives_the_rollout_id() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");

	let output = run(root, &["rollout", "lint", ROLLOUT_ID]);
	let text = combined(&output);
	assert!(
		text.contains("unable to find rollout") && text.contains(ROLLOUT_ID),
		"expected the rollout loader to report the missing manifest, got: {text}"
	);
}

/// `--target` must be usable on the subcommands that actually connect. Before the
/// fix clap refused it outright with `unexpected argument '--target' found`.
#[test]
fn rollout_execution_subcommands_accept_target() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "[target.prod]\nns = \"acme\"\ndb = \"prod\"\n");

	for subcommand in ["start", "complete", "rollback", "status", "repair"] {
		let output = run(root, &["rollout", subcommand, ROLLOUT_ID, "--target", "prod"]);
		let text = combined(&output);
		assert!(
			!text.contains("unexpected argument"),
			"`rollout {subcommand}` rejected --target: {text}"
		);
		assert!(
			!text.contains("unknown target"),
			"`rollout {subcommand}` failed to resolve the declared target: {text}"
		);
	}
}

/// `--help` is the cheapest possible detector for the shadowing: when it happens,
/// the global silently disappears from the subcommand.
#[test]
fn rollout_help_lists_both_the_id_and_the_target_flag() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");

	for subcommand in ID_SUBCOMMANDS {
		let output = run(root, &["rollout", subcommand, "--help"]);
		let text = combined(&output);
		assert!(text.contains("ROLLOUT_ID"), "`rollout {subcommand} --help` lost the id: {text}");
		assert!(
			text.contains("--target"),
			"`rollout {subcommand} --help` lost the global --target: {text}"
		);
	}
}

/// Rollout execution is a locked, resumable, per-database state machine, so it
/// must refuse a multi-target selection rather than half-apply across them.
#[test]
fn rollout_execution_refuses_multiple_targets() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "[target.a]\ndb = \"a\"\n[target.b]\ndb = \"b\"\n");

	let output = run(root, &["rollout", "start", ROLLOUT_ID, "--target", "a", "--target", "b"]);
	let text = combined(&output);
	assert!(
		text.contains("one database target at a time"),
		"expected a refusal to fan out a rollout, got: {text}"
	);
}

/// `plan` and `lint` read only the filesystem, so a target selection cannot mean
/// anything to them. They say so rather than either failing (which breaks CI
/// wrappers that pass the same flags everywhere) or staying silent (which reads
/// as "applied to that target").
#[test]
fn offline_rollout_subcommands_warn_about_a_target_selection() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "[target.prod]\ndb = \"prod\"\n");

	for args in [
		vec!["rollout", "plan", "--target", "prod"],
		vec!["rollout", "lint", ROLLOUT_ID, "--target", "prod"],
	] {
		let output = run(root, &args);
		let text = combined(&output);
		assert!(
			text.contains("has no effect here and was ignored"),
			"expected {args:?} to warn about the target selection, got: {text}"
		);
		// `lint` of a rollout that does not exist fails on its own account; what
		// must not happen is a failure over the target selection.
		assert!(
			!text.lines().any(|line| line.starts_with("error:") && line.contains("target")),
			"the warning must not become a hard failure for {args:?}: {text}"
		);
	}
}

/// The connect deadline. Before 1.0.0-beta.2 nothing between the CLI and the
/// database had one, so an endpoint that accepted the socket and never completed
/// the handshake blocked until CI killed the job — the reported "rollout start
/// hung for 25 minutes", which left `__rollout` in an intermediate state.
#[test]
fn connect_timeout_bounds_a_wedged_endpoint() {
	use std::net::TcpListener;
	use std::time::Instant;

	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");

	// Accept connections and never answer. Dropping the listener would refuse
	// them instead, which is a different (already fast) failure.
	let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
	let host = format!("ws://{}", listener.local_addr().expect("addr"));
	let accepted = std::thread::spawn(move || {
		let mut held = Vec::new();
		while let Ok((stream, _)) = listener.accept() {
			held.push(stream);
			if held.len() > 8 {
				break;
			}
		}
	});

	let started = Instant::now();
	let output = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(root)
		.args(["--host", &host, "--connect-timeout-secs", "2"])
		.args(["rollout", "status"])
		.output()
		.expect("run surrealkit");
	let elapsed = started.elapsed();

	let text = combined(&output);
	assert!(!output.status.success(), "a wedged endpoint must not report success: {text}");
	assert!(
		text.contains("timed out after 2s") && text.contains(&host),
		"expected a timeout naming the endpoint, got: {text}"
	);
	assert!(elapsed.as_secs() < 15, "the deadline did not bound the wait: {elapsed:?}");

	drop(accepted);
}

/// Manifest portability across environments.
///
/// Tracking keys used to be relative to the process working directory, and the
/// manifest's `target_schema_hash` covers those keys. A rollout planned from a
/// repo root (`database/schema/a.surql`) therefore failed `target schema hash
/// mismatch` when started inside a container resolving `/database/schema/a.surql`
/// — for byte-identical SQL. Keys are folder-relative now, so the same manifest
/// verifies from anywhere.
#[test]
fn a_manifest_verifies_from_a_different_working_directory() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	fs::write(
		root.join("database/schema/001_person.surql"),
		"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD age ON person TYPE int ASSERT $value >= 0;\n",
	)
	.expect("schema source");

	let planned = run(root, &["rollout", "plan", "--name", "portable"]);
	assert!(planned.status.success(), "plan failed: {}", combined(&planned));

	let manifest = only_manifest(root);

	// The manifest must record folder-relative paths, not the folder- or
	// cwd-prefixed ones: those are what the container fails to resolve.
	let manifest_body =
		fs::read_to_string(root.join("database/rollouts").join(format!("{manifest}.toml")))
			.expect("manifest");
	assert!(
		manifest_body.contains("path = \"schema/001_person.surql\""),
		"manifest should record folder-relative paths, got: {manifest_body}"
	);
	assert!(
		root.join("database/rollouts").join(&manifest).join("schema/001_person.surql").is_file(),
		"plan must freeze the changed file beside the manifest"
	);

	// The container case: a different working directory and an absolute --folder.
	let elsewhere = TempDir::new().expect("other cwd");
	let absolute_folder = root.join("database");
	let output = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(elsewhere.path())
		.args(["--host", "http://127.0.0.1:1"])
		.args(["rollout", "lint", &manifest])
		.args(["--folder", &absolute_folder.to_string_lossy()])
		.output()
		.expect("run surrealkit");

	let text = combined(&output);
	assert!(
		!text.contains("target schema hash mismatch"),
		"the manifest did not survive the environment change: {text}"
	);
	assert!(output.status.success(), "lint failed from another directory: {text}");
}

/// The id of the one manifest in `database/rollouts`. Its frozen directory has
/// the same name, so only files count.
fn only_manifest(root: &Path) -> String {
	let manifests: Vec<String> = fs::read_dir(root.join("database/rollouts"))
		.expect("rollouts dir")
		.filter_map(|e| e.ok())
		.filter(|e| e.path().is_file() && e.path().extension().is_some_and(|x| x == "toml"))
		.map(|e| e.path().file_stem().unwrap().to_string_lossy().into_owned())
		.collect();
	assert_eq!(manifests.len(), 1, "{manifests:?}");
	manifests.into_iter().next().unwrap()
}

#[test]
fn rollout_up_parses_its_flags_and_gets_as_far_as_connecting() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");

	let help = combined(&run(root, &["rollout", "up", "--help"]));
	for flag in ["--complete", "--from", "--dry-run", "--target"] {
		assert!(help.contains(flag), "`rollout up --help` is missing {flag}: {help}");
	}

	let output = run(root, &["rollout", "up", "--complete", "--from", ROLLOUT_ID, "--dry-run"]);
	let text = combined(&output);
	assert!(!output.status.success());
	assert!(!text.contains("unexpected argument") && !text.contains("unknown target"), "{text}");
	assert!(text.contains("127.0.0.1:1"), "expected a connection failure, got: {text}");

	let output = run(root, &["--target", "a", "--target", "b", "rollout", "up"]);
	assert!(!output.status.success());
}

#[test]
fn rollout_start_reaches_the_connection_when_a_frozen_directory_shares_the_id() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	let planned = run(root, &["rollout", "plan", "--name", "frozen"]);
	assert!(planned.status.success(), "{}", combined(&planned));
	let id = only_manifest(root);
	assert!(root.join("database/rollouts").join(&id).is_dir());

	let text = combined(&run(root, &["rollout", "start", &id]));
	assert!(!text.contains("Is a directory"), "the directory was taken for the manifest: {text}");
	assert!(text.contains("127.0.0.1:1"), "expected a connection failure, got: {text}");
}

#[test]
fn rollout_lint_without_an_id_lints_the_whole_directory() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");

	let output = run(root, &["rollout", "lint"]);
	assert!(output.status.success(), "{}", combined(&output));
	assert!(combined(&output).contains("No rollout manifests"));

	let planned = run(root, &["rollout", "plan", "--name", "first"]);
	assert!(planned.status.success(), "{}", combined(&planned));
	let output = run(root, &["rollout", "lint"]);
	assert!(output.status.success(), "{}", combined(&output));

	// A schema change nobody planned fails the check, which is what makes it
	// useful in CI.
	fs::write(root.join("database/schema/002_more.surql"), "DEFINE TABLE more;\n").unwrap();
	let output = run(root, &["rollout", "lint"]);
	assert!(!output.status.success());
	assert!(combined(&output).contains("no rollout plans"), "{}", combined(&output));
}

#[test]
fn rollout_freeze_works_offline_and_warns_about_an_unused_target() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "[target.prod]\nhost = \"http://127.0.0.1:1\"\n");
	let planned = run(root, &["rollout", "plan", "--name", "frozen"]);
	assert!(planned.status.success(), "{}", combined(&planned));
	let id = only_manifest(root);

	let output = run(root, &["--target", "prod", "rollout", "freeze", &id]);
	let text = combined(&output);
	assert!(output.status.success(), "{text}");
	assert!(text.contains("already carries its SQL"), "{text}");
	assert!(text.contains("--target"), "the unused --target should be called out: {text}");
}

/// #76: `--folder` used to be ignored in favour of `SURREALDB_FOLDER` and the
/// default. It was fixed in 1.0.0-beta.1; this pins it at the binary.
#[test]
fn the_folder_flag_chooses_where_rollout_files_go() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	let elsewhere = root.join("elsewhere");
	fs::create_dir_all(elsewhere.join("schema")).unwrap();
	fs::write(elsewhere.join("schema/a.surql"), "DEFINE TABLE a;\n").unwrap();

	let output = Command::new(env!("CARGO_BIN_EXE_surrealkit"))
		.current_dir(root)
		.env("SURREALDB_FOLDER", root.join("database"))
		.args(["--folder", &elsewhere.to_string_lossy(), "rollout", "plan", "--name", "here"])
		.output()
		.expect("run surrealkit");
	assert!(output.status.success(), "{}", combined(&output));
	assert!(elsewhere.join("snapshots/catalog_snapshot.json").is_file());
	let planned: Vec<_> = fs::read_dir(elsewhere.join("rollouts")).unwrap().collect();
	assert_eq!(planned.len(), 2, "a manifest and its frozen directory under --folder");
	assert!(fs::read_dir(root.join("database/rollouts")).unwrap().next().is_none());
}

// ---- rename proposals ------------------------------------------------------

const PERSON_EMAIL: &str =
	"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD email ON person TYPE string;\n";
const PERSON_MAIL: &str =
	"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD mail ON person TYPE string;\n";

fn write_person(root: &Path, sql: &str) {
	fs::write(root.join("database/schema/002_person.surql"), sql).expect("person schema");
}

/// Plan `name` and return the new manifest's id and text, or the plan's output
/// when it fails.
fn plan_named(root: &Path, name: &str) -> Result<(String, String), String> {
	let output = run(root, &["rollout", "plan", "--name", name]);
	let text = combined(&output);
	if !output.status.success() {
		return Err(text);
	}
	let suffix = format!("__{name}.toml");
	let path = fs::read_dir(root.join("database/rollouts"))
		.expect("rollouts dir")
		.filter_map(Result::ok)
		.map(|e| e.path())
		.find(|p| p.to_string_lossy().ends_with(&suffix))
		.unwrap_or_else(|| panic!("no manifest named {name}: {text}"));
	let id = path.file_stem().unwrap().to_string_lossy().into_owned();
	Ok((id, fs::read_to_string(path).unwrap()))
}

fn manifest_count(root: &Path) -> usize {
	fs::read_dir(root.join("database/rollouts"))
		.expect("rollouts dir")
		.filter_map(Result::ok)
		.filter(|e| e.path().extension().is_some_and(|x| x == "toml"))
		.count()
}

/// A field whose definition is the same apart from its name is planned as a
/// rename: the pair is recorded, unconfirmed and naming its copy, the copy runs
/// in the expand phase, and the old field is still removed only in the contract
/// phase. Lint refuses the manifest until the author confirms the rename.
#[test]
fn plan_proposes_a_rename_that_lint_refuses_until_it_is_confirmed() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	write_person(root, PERSON_EMAIL);
	plan_named(root, "people").expect("first plan");

	write_person(root, PERSON_MAIL);
	let (id, manifest) = plan_named(root, "rename_email").expect("a rename is planned");

	assert!(
		manifest.contains(
			"[[renames]]\nkind = \"field\"\nscope = \"person\"\nfrom = \"email\"\nto = \"mail\"\n\
			 step = \"copy_person_email_to_mail\"\nconfirmed = false\n"
		),
		"{manifest}"
	);
	assert!(
		manifest.contains(
			"[[steps]]\nid = \"copy_person_email_to_mail\"\nphase = \"start\"\nkind = \"run_sql\"\n\
			 sql = \"UPDATE person SET mail = email WHERE email != NONE;\"\n"
		),
		"{manifest}"
	);
	// The copy runs after the new field is defined, and the old one goes only
	// when the rollout completes.
	let apply = manifest.find("id = \"apply_expand_schema\"").expect("expand step");
	let copy = manifest.find("id = \"copy_person_email_to_mail\"").expect("copy step");
	assert!(apply < copy, "{manifest}");
	let remove =
		&manifest[manifest.find("id = \"remove_legacy_entities\"").expect("contract step")..];
	assert!(
		remove.starts_with("id = \"remove_legacy_entities\"\nphase = \"complete\""),
		"{manifest}"
	);
	assert!(remove.contains("name = \"email\""), "{manifest}");

	for args in [&["rollout", "lint", id.as_str()][..], &["rollout", "lint"][..]] {
		let output = run(root, args);
		let text = combined(&output);
		assert!(!output.status.success(), "{args:?} accepted an unconfirmed rename: {text}");
		assert!(
			text.contains("'copy_person_email_to_mail'") && text.contains("is unconfirmed"),
			"{text}"
		);
	}

	let path = root.join("database/rollouts").join(format!("{id}.toml"));
	fs::write(&path, manifest.replace("confirmed = false\n", "confirmed = true\n")).unwrap();
	let output = run(root, &["rollout", "lint", &id]);
	assert!(output.status.success(), "the confirmed manifest: {}", combined(&output));
	let output = run(root, &["rollout", "lint"]);
	assert!(output.status.success(), "the confirmed chain: {}", combined(&output));
}

/// Deleting the copy step must not leave a plan that adds `mail` empty and
/// removes `email` with its values, which `plan` refused before it proposed
/// renames. Lint refuses an entry without its copy, confirmed or not, and
/// points at `discard`.
#[test]
fn lint_refuses_a_rename_whose_copy_step_was_deleted() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	write_person(root, PERSON_EMAIL);
	plan_named(root, "people").expect("first plan");
	write_person(root, PERSON_MAIL);
	let (id, manifest) = plan_named(root, "rename_email").expect("a rename is planned");

	let without_copy: Vec<&str> = manifest
		.split("[[steps]]")
		.filter(|block| !block.contains("id = \"copy_person_email_to_mail\""))
		.collect();
	let without_copy = without_copy.join("[[steps]]");
	assert!(!without_copy.contains("kind = \"run_sql\""), "{without_copy}");
	let path = root.join("database/rollouts").join(format!("{id}.toml"));
	for edited in
		[without_copy.clone(), without_copy.replace("confirmed = false\n", "confirmed = true\n")]
	{
		fs::write(&path, &edited).unwrap();
		for args in [&["rollout", "lint", id.as_str()][..], &["rollout", "lint"][..]] {
			let output = run(root, args);
			let text = combined(&output);
			assert!(
				!output.status.success(),
				"{args:?} accepted a rename without its copy: {text}"
			);
			assert!(
				text.contains("its copy step 'copy_person_email_to_mail' is not in the rollout")
					&& text.contains(&format!("rollout discard {id}")),
				"{text}"
			);
		}
	}
}

/// A `[[renames]]` entry with no `step`, as releases before rename proposals
/// wrote one, is a hint nothing runs. Lint accepts the manifest, as it did
/// then, and says the hint is ignored.
#[test]
fn lint_accepts_a_legacy_rename_hint_and_says_it_is_ignored() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	write_person(root, PERSON_EMAIL);
	let (id, manifest) = plan_named(root, "people").expect("first plan");
	assert!(manifest.contains("renames = []\n"), "{manifest}");
	let path = root.join("database/rollouts").join(format!("{id}.toml"));
	fs::write(
		&path,
		format!(
			"{}\n[[renames]]\nkind = \"field\"\nscope = \"person\"\nfrom = \"email\"\nto = \
			 \"mail\"\n",
			manifest.replace("renames = []\n", "")
		),
	)
	.unwrap();
	for args in [&["rollout", "lint", id.as_str()][..], &["rollout", "lint"][..]] {
		let output = run(root, args);
		let text = combined(&output);
		assert!(output.status.success(), "{args:?} refused a legacy hint: {text}");
		assert!(
			text.contains(&format!(
				"rollout '{id}' records the rename of `person.email` to `person.mail` as a legacy \
				 rename hint"
			)),
			"{args:?}: {text}"
		);
	}
}

/// Definitions that differ in more than the name are not a rename, and are
/// still refused as an add and a remove that could be one.
#[test]
fn plan_proposes_no_rename_when_the_definitions_differ() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	write_person(root, PERSON_EMAIL);
	plan_named(root, "people").expect("first plan");

	for changed in [
		"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD mail ON person TYPE option<string>;\n",
		"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD mail ON person TYPE string ASSERT $value != '';\n",
		"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD mail ON person TYPE string READONLY;\n",
	] {
		write_person(root, changed);
		let text = plan_named(root, "rename_email").expect_err("not a rename");
		assert!(!text.contains("copy_person_email_to_mail"), "{text}");
		assert!(text.contains("cannot tell apart from a rename"), "{text}");
	}
	assert_eq!(manifest_count(root), 1, "a refused plan writes no manifest");
}

/// A schemaless table can already hold values under the new name, which the
/// copy would overwrite, and removing a field there does not clear its values,
/// so a rollback would leave the copies. `plan` proposes no rename there, says
/// why, and refuses the add and the remove as it did before it proposed renames.
#[test]
fn plan_proposes_no_rename_on_a_schemaless_table() {
	for table in ["DEFINE TABLE person SCHEMALESS;", "DEFINE TABLE person;"] {
		let temp = TempDir::new().expect("tempdir");
		let root = temp.path();
		write_project(root, "");
		write_person(root, &format!("{table}\nDEFINE FIELD email ON person TYPE string;\n"));
		plan_named(root, "people").expect("first plan");

		write_person(root, &format!("{table}\nDEFINE FIELD mail ON person TYPE string;\n"));
		let text = plan_named(root, "rename_email").expect_err("no rename on a schemaless table");
		assert!(
			text.contains("`person.email` and `person.mail`")
				&& text.contains("proposes no rename on `person`: it is not SCHEMAFULL")
				&& text.contains("Plan the rename by hand"),
			"{table}: {text}"
		);
		assert!(!text.contains("UPDATE person"), "{table}: {text}");
		assert!(text.contains("cannot tell apart from a rename"), "{table}: {text}");
		assert_eq!(manifest_count(root), 1, "{table}: a refused plan writes no manifest");
	}
}

/// A copy re-runs a `VALUE` clause and cannot write a `READONLY` field, and a
/// `COMPUTED` field stores nothing, so the same definitions under a new name
/// get no proposal, and the warning says why.
#[test]
fn plan_proposes_no_rename_for_a_field_a_copy_cannot_carry() {
	for (clause, old, new) in [
		(
			"READONLY",
			"DEFINE FIELD email ON person TYPE string READONLY;",
			"DEFINE FIELD mail ON person TYPE string READONLY;",
		),
		(
			"VALUE",
			"DEFINE FIELD email ON person TYPE string VALUE string::lowercase($value);",
			"DEFINE FIELD mail ON person TYPE string VALUE string::lowercase($value);",
		),
		(
			"COMPUTED",
			"DEFINE FIELD email ON person COMPUTED 'a@x.io';",
			"DEFINE FIELD mail ON person COMPUTED 'a@x.io';",
		),
	] {
		let temp = TempDir::new().expect("tempdir");
		let root = temp.path();
		write_project(root, "");
		write_person(root, &format!("DEFINE TABLE person SCHEMAFULL;\n{old}\n"));
		plan_named(root, "people").expect("first plan");
		write_person(root, &format!("DEFINE TABLE person SCHEMAFULL;\n{new}\n"));
		let text = plan_named(root, "rename_email")
			.err()
			.unwrap_or_else(|| panic!("{clause}: planned a copy it cannot make"));
		assert!(
			text.contains("`person.email` and `person.mail`")
				&& text.contains(&format!("proposes no copy for a {clause} field")),
			"{clause}: {text}"
		);
		assert!(!text.contains("UPDATE person"), "{clause}: {text}");
		assert!(text.contains("cannot tell apart from a rename"), "{clause}: {text}");
	}
}

/// Fields that could pair in more than one way get no proposal; the warning
/// names every candidate, and the plan is refused as before.
#[test]
fn plan_proposes_nothing_when_fields_could_pair_in_more_than_one_way() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	write_person(
		root,
		"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD home ON person TYPE string;\n\
		 DEFINE FIELD work ON person TYPE string;\n",
	);
	plan_named(root, "people").expect("first plan");

	write_person(
		root,
		"DEFINE TABLE person SCHEMAFULL;\nDEFINE FIELD private ON person TYPE string;\n\
		 DEFINE FIELD office ON person TYPE string;\n",
	);
	let text = plan_named(root, "ambiguous").expect_err("an ambiguous pairing");
	assert!(text.contains("could be renamed in more than one way"), "{text}");
	assert!(text.contains("`home` could be `office` or `private`"), "{text}");
	assert!(text.contains("`work` could be `office` or `private`"), "{text}");
	assert!(!text.contains("UPDATE person"), "{text}");
	assert!(text.contains("cannot tell apart from a rename"), "{text}");
	assert_eq!(manifest_count(root), 1, "a refused plan writes no manifest");
}

/// `discard` deletes `rollouts/<id>/` recursively and `freeze` writes there, and
/// the id comes from inside the manifest, not from the command line. Before
/// 1.0.0-beta.7 nothing checked it, so `id = "../../src"` made `rollout discard
/// --keep-snapshots` delete the project's `src/`.
#[test]
fn a_manifest_id_cannot_reach_outside_rollouts() {
	let dir = TempDir::new().unwrap();
	let root = dir.path();
	write_project(root, "");
	fs::create_dir_all(root.join("src")).unwrap();
	fs::write(root.join("src/main.rs"), "fn main() {}\n").unwrap();
	fs::write(
		root.join("database/rollouts/crafted.toml"),
		"id = \"../../src\"\nname = \"crafted\"\n",
	)
	.unwrap();

	for args in [
		&["rollout", "discard", "crafted.toml", "--keep-snapshots"][..],
		&["rollout", "discard", "crafted.toml"][..],
		&["rollout", "freeze", "crafted.toml"][..],
	] {
		let output = run(root, args);
		let text = combined(&output);
		assert!(!output.status.success(), "{args:?} should refuse: {text}");
		assert!(text.contains("not a plain name"), "{args:?} should say why: {text}");
		assert!(root.join("src/main.rs").exists(), "{args:?} reached outside rollouts/");
		assert!(
			root.join("database/rollouts/crafted.toml").exists(),
			"{args:?} deleted the manifest"
		);
	}
}

/// `plan` proposes a rename only on a `SCHEMAFULL` table, and `lint` holds a
/// hand-written one to the same rule: confirmed and with its copy, it is
/// refused on a schemaless table.
#[test]
fn lint_refuses_a_hand_written_rename_on_a_schemaless_table() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "");
	write_person(
		root,
		"DEFINE TABLE person SCHEMALESS;\nDEFINE FIELD email ON person TYPE string;\n",
	);
	plan_named(root, "people").expect("first plan");
	write_person(
		root,
		"DEFINE TABLE person SCHEMALESS;\nDEFINE FIELD email ON person TYPE string;\n\
		 DEFINE FIELD mail ON person TYPE option<string>;\n",
	);
	let (id, manifest) = plan_named(root, "add_mail").expect("an addition");
	let path = root.join("database/rollouts").join(format!("{id}.toml"));
	fs::write(
		&path,
		format!(
			"{}\n[[renames]]\nkind = \"field\"\nscope = \"person\"\nfrom = \"email\"\nto = \
			 \"mail\"\nstep = \"copy_person_email_to_mail\"\nconfirmed = true\n\n[[steps]]\nid = \
			 \"copy_person_email_to_mail\"\nphase = \"start\"\nkind = \"run_sql\"\nsql = \"UPDATE \
			 person SET mail = email WHERE email != NONE;\"\n",
			manifest.replace("renames = []\n", "")
		),
	)
	.unwrap();
	for args in [&["rollout", "lint", id.as_str()][..], &["rollout", "lint"][..]] {
		let output = run(root, args);
		let text = combined(&output);
		assert!(!output.status.success(), "{args:?} accepted a rename on a schemaless table");
		assert!(
			text.contains(
				"records the rename of `person.email` to `person.mail`, but `person` is not \
				 SCHEMAFULL in the schema it applies"
			),
			"{args:?}: {text}"
		);
	}
}

#[test]
fn offline_rollout_commands_do_not_require_target_env_vars() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(
		root,
		"[target.prod]\ndb = \"prod\"\nprimary = true\npass_env = \"SURREALKIT_TEST_UNSET_PASS\"\n",
	);

	let planned = run(root, &["rollout", "plan", "--name", "offline"]);
	assert!(planned.status.success(), "{}", combined(&planned));

	let linted = run(root, &["rollout", "lint"]);
	assert!(linted.status.success(), "{}", combined(&linted));
}

#[test]
fn rollout_rejects_named_schema_modules() {
	let temp = TempDir::new().expect("tempdir");
	let root = temp.path();
	write_project(root, "[schema.core]\n");

	let by_flag = run(root, &["--schema", "core", "rollout", "plan", "--name", "m"]);
	assert!(!by_flag.status.success(), "{}", combined(&by_flag));
	assert!(combined(&by_flag).contains("default schema folder"), "{}", combined(&by_flag));

	let baseline = run(root, &["rollout", "baseline"]);
	assert!(!baseline.status.success(), "{}", combined(&baseline));
	assert!(combined(&baseline).contains("default schema folder"), "{}", combined(&baseline));
}
