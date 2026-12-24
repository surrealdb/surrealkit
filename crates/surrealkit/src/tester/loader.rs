use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use walkdir::WalkDir;

use super::types::{
	CaseKind, FixtureSpec, GlobalTestConfig, HookPoint, LoadedSpecs, LoadedSuite, PermissionAction,
	SuiteSpec,
};

/// The test config and suites under `<folder>/tests`. Without suite files that is an error,
/// unless `exec` is set: then one implicit suite named `exec`, with no cases, runs the
/// command against a database prepared the usual way.
pub fn load_specs(folder: &str, exec: bool) -> Result<LoadedSpecs> {
	let tests_dir = PathBuf::from(folder).join("tests");
	let suites_dir = tests_dir.join("suites");
	let config_path = tests_dir.join("config.toml");

	let global = load_global_config(&config_path)?;
	let mut suites = load_suites(&suites_dir)?;

	if suites.is_empty() {
		if !exec {
			return Err(anyhow!("No suite files found in {}", suites_dir.display()));
		}
		suites.push(LoadedSuite {
			path: PathBuf::from("exec"),
			spec: SuiteSpec {
				name: Some("exec".to_string()),
				schema_from: None,
				tags: Vec::new(),
				actors: Default::default(),
				fixtures: Vec::new(),
				before_all: Vec::new(),
				before_each: Vec::new(),
				after_each: Vec::new(),
				after_all: Vec::new(),
				cases: Vec::new(),
			},
		});
	}

	Ok(LoadedSpecs {
		global,
		suites,
	})
}

fn load_global_config(path: &Path) -> Result<GlobalTestConfig> {
	if !path.exists() {
		return Ok(GlobalTestConfig::default());
	}

	let raw = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
	let cfg: GlobalTestConfig =
		toml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;
	validate_hooks(&[
		(HookPoint::BeforeAll, &cfg.before_all),
		(HookPoint::BeforeEach, &cfg.before_each),
		(HookPoint::AfterEach, &cfg.after_each),
		(HookPoint::AfterAll, &cfg.after_all),
	])
	.with_context(|| format!("in {}", path.display()))?;
	Ok(cfg)
}

fn load_suites(suites_dir: &Path) -> Result<Vec<LoadedSuite>> {
	let mut suites = Vec::new();
	for entry in WalkDir::new(suites_dir)
		.follow_links(true)
		.into_iter()
		.filter_map(|e| e.ok())
		.filter(|e| e.file_type().is_file())
	{
		let path = entry.path();
		if path.extension().and_then(|x| x.to_str()) != Some("toml") {
			continue;
		}

		let raw = fs::read_to_string(path).with_context(|| format!("reading {}", display(path)))?;
		let spec: SuiteSpec =
			toml::from_str(&raw).with_context(|| format!("parsing {}", display(path)))?;
		validate_suite(&spec).with_context(|| format!("in {}", display(path)))?;
		suites.push(LoadedSuite {
			path: relative(path),
			spec,
		});
	}

	suites.sort_by(|a, b| a.path.cmp(&b.path));
	Ok(suites)
}

/// Reject what parses but can never run.
pub(crate) fn validate_suite(spec: &SuiteSpec) -> Result<()> {
	validate_hooks(&[
		(HookPoint::BeforeAll, &spec.before_all),
		(HookPoint::BeforeEach, &spec.before_each),
		(HookPoint::AfterEach, &spec.after_each),
		(HookPoint::AfterAll, &spec.after_all),
	])?;
	for case in &spec.cases {
		let CaseKind::PermissionsMatrix(matrix) = &case.kind else {
			continue;
		};
		if matrix.record_id.as_deref() == Some("$auth")
			&& matrix.rules.iter().any(|rule| matches!(rule.action, PermissionAction::Create))
		{
			bail!(
				"permissions_matrix case '{}' has a create rule with record_id = \"$auth\". The \
				 signed-in record already exists (signup created it), so there is nothing to \
				 create; test creation in a case with another record_id.",
				case.name
			);
		}
	}
	Ok(())
}

/// Every hook needs exactly one of `sql` and `file`. Checked when the suite loads,
/// so a typo shows up before any database is prepared, not once per case.
fn validate_hooks(hooks: &[(HookPoint, &Vec<FixtureSpec>)]) -> Result<()> {
	for (point, specs) in hooks {
		for spec in specs.iter() {
			let name = spec.name.as_deref().unwrap_or("unnamed");
			match (&spec.sql, &spec.file) {
				(Some(_), None) | (None, Some(_)) => {}
				(Some(_), Some(_)) => {
					bail!("{} hook '{name}' cannot define both sql and file", point.label())
				}
				(None, None) => bail!("{} hook '{name}' requires sql or file", point.label()),
			}
		}
	}
	Ok(())
}

fn relative(path: &Path) -> PathBuf {
	let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
	path.strip_prefix(cwd).unwrap_or(path).to_path_buf()
}

fn display(path: &Path) -> String {
	path.to_string_lossy().replace('\\', "/")
}

#[cfg(test)]
mod tests {
	use super::*;

	fn suite(rules: &str) -> SuiteSpec {
		toml::from_str(&format!(
			"[[cases]]\nname = \"c\"\nkind = \"permissions_matrix\"\ntable = \"user\"\nrecord_id = \"$auth\"\n{rules}"
		))
		.unwrap()
	}

	#[test]
	fn a_create_rule_on_auth_is_rejected() {
		let err = validate_suite(&suite("[[cases.rules]]\naction = \"create\"\n"))
			.unwrap_err()
			.to_string();
		assert!(err.contains("case 'c'") && err.contains("nothing to create"), "{err}");
		validate_suite(&suite(
			"[[cases.rules]]\naction = \"select\"\n[[cases.rules]]\naction = \"delete\"\n",
		))
		.expect("select and delete on $auth are fine");
	}

	#[test]
	fn hooks_parse_from_a_suite() {
		let spec: SuiteSpec = toml::from_str(
			"[[before_all]]\nsql = \"CREATE a;\"\n\
			 [[before_each]]\nname = \"reset\"\nactor = \"root\"\nfile = \"reset.surql\"\n\
			 [[after_each]]\nsql = \"DELETE a;\"\n\
			 [[after_all]]\nsql = \"DELETE b;\"\n",
		)
		.unwrap();
		assert_eq!(spec.before_all.len(), 1);
		assert_eq!(spec.before_each[0].name.as_deref(), Some("reset"));
		assert_eq!(spec.after_each.len(), 1);
		assert_eq!(spec.after_all.len(), 1);
		validate_suite(&spec).expect("well-formed hooks validate");
	}

	#[test]
	fn a_hook_without_sql_or_file_is_rejected() {
		let spec: SuiteSpec = toml::from_str("[[before_each]]\nname = \"empty\"\n").unwrap();
		let err = validate_suite(&spec).unwrap_err().to_string();
		assert!(err.contains("before_each hook 'empty' requires sql or file"), "{err}");

		let spec: SuiteSpec =
			toml::from_str("[[after_all]]\nsql = \"RETURN 1;\"\nfile = \"x.surql\"\n").unwrap();
		let err = validate_suite(&spec).unwrap_err().to_string();
		assert!(err.contains("after_all hook 'unnamed' cannot define both"), "{err}");
	}

	#[test]
	fn an_unknown_hook_key_is_rejected() {
		let err = toml::from_str::<SuiteSpec>("[[before_every]]\nsql = \"RETURN 1;\"\n")
			.unwrap_err()
			.to_string();
		assert!(err.contains("before_every"), "{err}");
	}
}
