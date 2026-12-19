mod actors;
mod api;
mod assertions;
mod exec;
mod filters;
mod jwt;
mod loader;
mod report;
mod runner;
mod types;

use std::{env, io};

use anyhow::{Result, bail};
use rust_dotenv::dotenv::DotEnv;
pub use types::{AssertionReport, CaseReport, RunReport, SchemaSource, SuiteReport, TestOpts};

use crate::config::{AuthLevel, DbCfg, DbOverrides};
use crate::project::ProjectConfig;
use crate::selection::select_modules;
use crate::variables::TemplateVars;

/// How [`run_test_to`] writes a run's report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportFormat {
	/// The summary `surrealkit test` prints for a person.
	Human,
	/// The JSON document `--json-out` writes, pretty-printed.
	Json,
}

/// Run the test suites and print the human report on stdout.
pub async fn run_test(
	dotenv: Option<&DotEnv>,
	opts: TestOpts,
	vars: TemplateVars,
	overrides: &DbOverrides,
) -> Result<()> {
	run_test_to(dotenv, opts, vars, overrides, ReportFormat::Human, &mut io::stdout()).await
}

/// Run the test suites and write the report to `out` in `format`.
///
/// The report is written whether or not every case passed, and a run with a
/// failed case is then an error, as with [`run_test`].
pub async fn run_test_to(
	dotenv: Option<&DotEnv>,
	opts: TestOpts,
	vars: TemplateVars,
	overrides: &DbOverrides,
	format: ReportFormat,
	out: &mut (dyn io::Write + Send),
) -> Result<()> {
	let json_out = opts.json_out.clone();
	let report = run_test_report(dotenv, opts, vars, overrides).await?;
	match format {
		ReportFormat::Human => report::print_human_report(out, &report)?,
		ReportFormat::Json => {
			serde_json::to_writer_pretty(&mut *out, &report)?;
			writeln!(out)?;
		}
	}
	if let Some(path) = &json_out {
		report::write_json_report(path, &report)?;
	}
	if report.cases_failed > 0 {
		bail!("{} test cases failed", report.cases_failed);
	}
	Ok(())
}

/// Run the test suites and return the report as data.
///
/// Writes nothing and does not fail when a case fails: read
/// [`RunReport::cases_failed`] for that. Problems that stop a run from starting,
/// such as an unsupported auth level, an embedded endpoint or no suites matching
/// the filters, are still errors, because they are configuration rather than
/// results. `opts.json_out` is left to the caller, like the rendering.
pub async fn run_test_report(
	dotenv: Option<&DotEnv>,
	opts: TestOpts,
	vars: TemplateVars,
	overrides: &DbOverrides,
) -> Result<RunReport> {
	let cfg = DbCfg::from_env(dotenv, overrides)?;
	if matches!(cfg.auth_level(), AuthLevel::Database) {
		bail!(
			"`surrealkit test` requires auth level 'root' or 'namespace'/'ns'; got 'database'. \
			 Database-scoped users cannot create the per-suite database needed for test isolation."
		);
	}
	// Embedded endpoints resolve to `AuthLevel::None` (no signin). The test
	// harness signs in per actor and creates an isolated namespace/database per
	// suite, which the no-auth path does not yet support.
	if matches!(cfg.auth_level(), AuthLevel::None)
		|| crate::config::is_embedded_endpoint(cfg.host())
	{
		bail!(
			"`surrealkit test` does not yet support embedded engines or auth level 'none'; \
			 use a server endpoint with auth level 'root' or 'namespace'/'ns'."
		);
	}
	// The modules each suite database is synced with, resolved before any suite
	// database exists, so an unknown module or a bad `depends_on` fails the run
	// up front instead of in every suite.
	let project = ProjectConfig::load(opts.config.as_deref())?;
	let schema_layouts = select_modules(&project, &opts.schema, false, opts.no_deps)?
		.iter()
		.map(|module| project.layout_for(cfg.folder(), module))
		.collect();
	let loaded = loader::load_specs(cfg.folder(), !opts.exec.is_empty())?;
	let filter_input = types::FilterInput::from_opts(&opts);
	let suites = filters::apply_filters(loaded.suites, &filter_input);
	if suites.is_empty() {
		bail!("No suites matched the selected filters");
	}

	let base_url = resolve_base_url(&opts, &loaded.global, dotenv, overrides);
	let timeout_ms = resolve_timeout_ms(&opts, &loaded.global);
	let ctx = runner::RunnerContext::new(
		cfg,
		opts.clone(),
		loaded.global,
		base_url,
		timeout_ms,
		vars,
		schema_layouts,
	);
	ctx.run(suites).await
}

fn resolve_base_url(
	opts: &TestOpts,
	global: &types::GlobalTestConfig,
	dotenv: Option<&DotEnv>,
	overrides: &DbOverrides,
) -> Option<String> {
	opts.base_url
		.clone()
		.or_else(|| global.defaults.base_url.clone())
		.or_else(|| env::var("SURREALKIT_TEST_BASE_URL").ok().filter(|v| !v.is_empty()))
		.or_else(|| overrides.host.clone().filter(|v| !v.is_empty()))
		.or_else(|| env::var("SURREALDB_HOST").ok().filter(|v| !v.is_empty()))
		.or_else(|| {
			dotenv.and_then(|d| d.get_var("SURREALDB_HOST".to_string())).filter(|v| !v.is_empty())
		})
		.map(normalize_base_url)
}

fn resolve_timeout_ms(opts: &TestOpts, global: &types::GlobalTestConfig) -> u64 {
	opts.timeout_ms
		.or(global.defaults.timeout_ms)
		.or_else(|| {
			env::var("SURREALKIT_TEST_TIMEOUT_MS").ok().and_then(|raw| raw.parse::<u64>().ok())
		})
		.unwrap_or(10_000)
}

fn normalize_base_url(raw: String) -> String {
	let trimmed = raw.trim().trim_end_matches('/');
	let stripped = trimmed.strip_suffix("/rpc").unwrap_or(trimmed).trim_end_matches('/');
	if let Some(rest) = stripped.strip_prefix("ws://") {
		return format!("http://{rest}");
	}
	if let Some(rest) = stripped.strip_prefix("wss://") {
		return format!("https://{rest}");
	}
	stripped.to_string()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn normalize_base_url_strips_rpc_and_trailing_slashes() {
		assert_eq!(normalize_base_url("ws://127.0.0.1:8000/rpc".into()), "http://127.0.0.1:8000");
		assert_eq!(
			normalize_base_url("wss://db.example.com/rpc/".into()),
			"https://db.example.com"
		);
		assert_eq!(normalize_base_url("http://127.0.0.1:8000/".into()), "http://127.0.0.1:8000");
	}
}
