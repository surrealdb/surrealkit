use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;
use surrealdb::Surreal;
use surrealdb::engine::any::Any;
use surrealdb::opt::auth::{Database, Namespace, Record, Root};
use surrealdb_types::SurrealValue;

fn toml_to_surreal(val: toml::Value) -> surrealdb_types::Value {
	match val {
		toml::Value::String(s) => surrealdb_types::Value::String(s),
		toml::Value::Integer(i) => surrealdb_types::Value::Number(surrealdb_types::Number::Int(i)),
		toml::Value::Float(f) => surrealdb_types::Value::Number(surrealdb_types::Number::Float(f)),
		toml::Value::Boolean(b) => surrealdb_types::Value::Bool(b),
		toml::Value::Datetime(dt) => {
			let s = dt.to_string();
			// Only an offset datetime names an instant. SurrealDB 3.3's parser also
			// accepts a bare date or a local time, which 3.2 rejected, so promoting
			// those would quietly turn `dob = 1979-05-27` from a string into a
			// midnight-UTC datetime. Keep the 3.2 behaviour: they stay strings.
			if dt.date.is_none() || dt.time.is_none() || dt.offset.is_none() {
				return surrealdb_types::Value::String(s);
			}
			s.parse::<surrealdb_types::Datetime>()
				.map(surrealdb_types::Value::Datetime)
				.unwrap_or_else(|_| surrealdb_types::Value::String(s))
		}
		toml::Value::Array(a) => surrealdb_types::Value::Array(
			a.into_iter().map(toml_to_surreal).collect::<surrealdb_types::Array>(),
		),
		toml::Value::Table(t) => {
			let mut obj = surrealdb_types::Object::new();
			for (k, v) in t {
				obj.insert(k, toml_to_surreal(v));
			}
			surrealdb_types::Value::Object(obj)
		}
	}
}

use super::jwt::{SuiteSigner, rekey_access_definition, toml_claims_to_json};
use super::types::{ActorKind, ActorSpec};
use crate::config::{AuthLevel, DbCfg};
use crate::core::create_surreal_client;

#[derive(Debug, Clone)]
pub struct ActorSession {
	pub db: Surreal<Any>,
	pub headers: BTreeMap<String, String>,
	/// `$auth` as JSON: for a record user, its record id as a string.
	pub auth: Option<Value>,
	/// The record a record user is signed in as, kept typed so a case can act on
	/// it with `record_id = "$auth"`.
	pub auth_record: Option<surrealdb_types::RecordId>,
	/// The access token the session signed in or authenticated with, if any. `surrealkit
	/// test --exec` hands it to the command.
	pub token: Option<String>,
}

pub fn merged_actor_specs(
	global: &BTreeMap<String, ActorSpec>,
	suite: &BTreeMap<String, ActorSpec>,
) -> BTreeMap<String, ActorSpec> {
	let mut merged = global.clone();
	for (name, spec) in suite {
		merged.insert(name.clone(), spec.clone());
	}
	merged
}

pub async fn build_actor_sessions(
	cfg: &DbCfg,
	host: &str,
	namespace: &str,
	database: &str,
	specs: &BTreeMap<String, ActorSpec>,
) -> Result<HashMap<String, ActorSession>> {
	let mut out = HashMap::new();

	let root = build_default_bootstrap_session(cfg, host, namespace, database).await?;

	// Claims actors sign their tokens with a key of this suite's own. The access
	// methods they name are pointed at it first, before any actor signs in, so a
	// record actor of the same access gets a token the rekeyed method accepts.
	let claims_accesses = claims_actor_accesses(specs)?;
	let signer = if claims_accesses.is_empty() {
		None
	} else {
		let signer = SuiteSigner::generate();
		rekey_accesses(&root.db, &claims_accesses, &signer).await?;
		Some(signer)
	};
	out.insert("root".to_string(), root);

	for (name, spec) in specs {
		let session =
			build_session(name, spec, cfg, host, namespace, database, signer.as_ref()).await?;
		out.insert(name.clone(), session);
	}

	Ok(out)
}

/// The access methods named by `kind = "token"` actors that mint from `claims`.
///
/// Also where a misplaced `claims` is caught, before anything signs in.
fn claims_actor_accesses(specs: &BTreeMap<String, ActorSpec>) -> Result<BTreeSet<String>> {
	let mut accesses = BTreeSet::new();
	for (name, spec) in specs {
		let Some(_) = &spec.claims else {
			continue;
		};
		if spec.kind != ActorKind::Token {
			bail!("actor '{name}' sets `claims`, which only a `kind = \"token\"` actor reads");
		}
		if spec.token.is_some() || spec.token_env.is_some() {
			bail!(
				"actor '{name}' sets both `claims` and `token`/`token_env`; a token actor either \
				 mints its token from `claims` or uses the one it is given, not both"
			);
		}
		let access = required_string(
			spec.access.as_deref(),
			spec.access_env.as_deref(),
			format!(
				"actor '{name}' access (a `claims` actor needs `access`, the access method its \
				 token is for)"
			),
		)?;
		accesses.insert(access);
	}
	Ok(accesses)
}

/// Redefine each of `accesses` on the suite database to verify with `signer`'s key.
async fn rekey_accesses(
	root: &Surreal<Any>,
	accesses: &BTreeSet<String>,
	signer: &SuiteSigner,
) -> Result<()> {
	let mut response = root
		.query("INFO FOR DB;")
		.await
		.and_then(|r| r.check())
		.context("reading the suite database's access methods")?;
	let raw: surrealdb_types::Value = response.take(0)?;
	let info = Value::from_value(raw).unwrap_or(Value::Null);
	for name in accesses {
		let Some(define) = info.get("accesses").and_then(|a| a.get(name)).and_then(Value::as_str)
		else {
			bail!(
				"a `claims` actor names access '{name}', but the suite database defines no access \
				 method by that name. It must be a DEFINE ACCESS ... ON DATABASE in the schema."
			);
		};
		let rekeyed = rekey_access_definition(define, signer.key())
			.with_context(|| format!("pointing access '{name}' at the suite's signing key"))?;
		root.query(rekeyed)
			.await
			.and_then(|r| r.check())
			.with_context(|| format!("redefining access '{name}' with the suite's signing key"))?;
	}
	Ok(())
}

async fn build_default_bootstrap_session(
	cfg: &DbCfg,
	host: &str,
	namespace: &str,
	database: &str,
) -> Result<ActorSession> {
	let db = create_surreal_client(&host.to_string())
		.await
		.with_context(|| format!("connecting bootstrap actor to {host}"))?;
	let token = sign_in_as_connection(&db, cfg, namespace, "bootstrap").await?;
	db.use_ns(namespace)
		.use_db(database)
		.await
		.with_context(|| format!("switching bootstrap actor to ns={namespace} db={database}"))?;

	let (auth, auth_record) = fetch_auth(&db).await?;
	Ok(ActorSession {
		auth,
		auth_record,
		db,
		headers: BTreeMap::new(),
		token: Some(token),
	})
}

/// Sign `db` in as the run's own connection, returning the access token.
///
/// With a configured token (`--token` / `SURREALDB_TOKEN`) the session
/// authenticates with it. Otherwise it signs in with the connection's user and
/// password at its auth level. Selecting a namespace or database is left to the
/// caller.
pub(super) async fn sign_in_as_connection(
	db: &Surreal<Any>,
	cfg: &DbCfg,
	namespace: &str,
	what: &str,
) -> Result<String> {
	if let Some(token) = cfg.token() {
		db.authenticate(token.to_string())
			.await
			.with_context(|| format!("{what} token authentication failed"))?;
		return Ok(token.to_string());
	}
	let token = match cfg.auth_level() {
		AuthLevel::Root => db
			.signin(Root {
				username: cfg.user().to_string(),
				password: cfg.pass().to_string(),
			})
			.await
			.with_context(|| format!("{what} signin failed (auth_level=root)"))?,
		AuthLevel::Namespace => db
			.signin(Namespace {
				namespace: namespace.to_string(),
				username: cfg.user().to_string(),
				password: cfg.pass().to_string(),
			})
			.await
			.with_context(|| format!("{what} signin failed (auth_level=namespace)"))?,
		AuthLevel::Database | AuthLevel::None => {
			unreachable!(
				"AuthLevel::Database/None are rejected by tester::run_test before reaching here"
			)
		}
	};
	Ok(token.access.as_insecure_token().to_string())
}

async fn build_session(
	name: &str,
	spec: &ActorSpec,
	cfg: &DbCfg,
	host: &str,
	namespace: &str,
	database: &str,
	signer: Option<&SuiteSigner>,
) -> Result<ActorSession> {
	let mut session_headers = spec.headers.clone();
	let actor_ns = resolve_string(
		spec.namespace.as_deref(),
		spec.namespace_env.as_deref(),
		some_default(namespace),
	)?;
	let actor_db = resolve_string(
		spec.database.as_deref(),
		spec.database_env.as_deref(),
		some_default(database),
	)?;

	let db = create_surreal_client(&host.to_string())
		.await
		.with_context(|| format!("connecting actor '{name}' to {host}"))?;
	let access_token = match spec.kind {
		// A root actor that names no credentials of its own is the run's own
		// connection, so a configured token stands in for the default user/pass.
		ActorKind::Root if cfg.token().is_some() && !names_credentials(spec) => {
			let token = cfg.token().unwrap_or_default().to_string();
			db.authenticate(token.clone())
				.await
				.with_context(|| format!("actor '{name}' token authentication failed"))?;
			Some(token)
		}
		ActorKind::Root => {
			let username = resolve_string(
				spec.username.as_deref(),
				spec.username_env.as_deref(),
				some_default(cfg.user()),
			)?;
			let password = resolve_string(
				spec.password.as_deref(),
				spec.password_env.as_deref(),
				some_default(cfg.pass()),
			)?;
			let token = db
				.signin(Root {
					username,
					password,
				})
				.await
				.with_context(|| format!("actor '{name}' root signin failed"))?;
			Some(token.access.as_insecure_token().to_string())
		}
		ActorKind::Namespace => {
			let username = required_string(
				spec.username.as_deref(),
				spec.username_env.as_deref(),
				format!("actor '{name}' namespace username"),
			)?;
			let password = required_string(
				spec.password.as_deref(),
				spec.password_env.as_deref(),
				format!("actor '{name}' namespace password"),
			)?;
			let token = db
				.signin(Namespace {
					namespace: actor_ns.clone(),
					username,
					password,
				})
				.await
				.with_context(|| format!("actor '{name}' namespace signin failed"))?;
			Some(token.access.as_insecure_token().to_string())
		}
		ActorKind::Database => {
			let username = required_string(
				spec.username.as_deref(),
				spec.username_env.as_deref(),
				format!("actor '{name}' database username"),
			)?;
			let password = required_string(
				spec.password.as_deref(),
				spec.password_env.as_deref(),
				format!("actor '{name}' database password"),
			)?;
			let token = db
				.signin(Database {
					namespace: actor_ns.clone(),
					database: actor_db.clone(),
					username,
					password,
				})
				.await
				.with_context(|| format!("actor '{name}' database signin failed"))?;
			Some(token.access.as_insecure_token().to_string())
		}
		ActorKind::Record => {
			let access = required_string(
				spec.access.as_deref(),
				spec.access_env.as_deref(),
				format!("actor '{name}' access method"),
			)?;
			if let Some(params) = spec.signup_params.clone() {
				db.signup(Record {
					namespace: actor_ns.clone(),
					database: actor_db.clone(),
					access: access.clone(),
					params: toml_to_surreal(params),
				})
				.await
				.with_context(|| format!("actor '{name}' record signup failed"))?;
			}
			let params = spec
				.signin_params
				.clone()
				.or_else(|| spec.params.clone())
				.map(toml_to_surreal)
				.unwrap_or_else(|| surrealdb_types::Value::Object(surrealdb_types::Object::new()));
			let token = db
				.signin(Record {
					namespace: actor_ns.clone(),
					database: actor_db.clone(),
					access,
					params,
				})
				.await
				.with_context(|| format!("actor '{name}' record signin failed"))?;
			Some(token.access.as_insecure_token().to_string())
		}
		ActorKind::Token => {
			let token = match (&spec.claims, signer) {
				(Some(claims), Some(signer)) => {
					let access = required_string(
						spec.access.as_deref(),
						spec.access_env.as_deref(),
						format!("actor '{name}' access"),
					)?;
					let claims = toml_claims_to_json(claims)
						.with_context(|| format!("actor '{name}' claims"))?;
					signer
						.mint(&actor_ns, &actor_db, &access, &claims)
						.with_context(|| format!("minting actor '{name}' token"))?
				}
				(Some(_), None) => {
					bail!("actor '{name}' sets `claims`, but the suite has no signing key")
				}
				(None, _) => required_string(
					spec.token.as_deref(),
					spec.token_env.as_deref(),
					format!("actor '{name}' token"),
				)?,
			};
			db.authenticate(token.clone())
				.await
				.with_context(|| format!("actor '{name}' token authentication failed"))?;
			Some(token)
		}
		ActorKind::Headers => {
			let token = match cfg.token() {
				Some(token) => {
					db.authenticate(token.to_string())
						.await
						.with_context(|| format!("actor '{name}' token authentication failed"))?;
					token.to_string()
				}
				None => db
					.signin(Root {
						username: cfg.user().to_string(),
						password: cfg.pass().to_string(),
					})
					.await
					.with_context(|| format!("actor '{name}' default root signin failed"))?
					.access
					.as_insecure_token()
					.to_string(),
			};
			Some(token)
		}
	};

	db.use_ns(&actor_ns).use_db(&actor_db).await.with_context(|| {
		format!("actor '{name}' use_ns/use_db failed for {actor_ns}/{actor_db}")
	})?;

	if let Some(token) = &access_token {
		session_headers
			.entry("authorization".to_string())
			.or_insert_with(|| format!("Bearer {token}"));
	}

	let (auth, auth_record) = fetch_auth(&db).await?;
	Ok(ActorSession {
		auth,
		auth_record,
		db,
		headers: session_headers,
		token: access_token,
	})
}

async fn fetch_auth(
	db: &Surreal<Any>,
) -> Result<(Option<Value>, Option<surrealdb_types::RecordId>)> {
	let mut response = db.query("RETURN $auth;").await?.check()?;
	let raw: surrealdb_types::Value = response.take(0)?;
	let record = raw.as_record().cloned();
	let json = Value::from_value(raw).unwrap_or(Value::Null);
	Ok(((json != Value::Null).then_some(json), record))
}

pub fn actor_name_or_default(name: Option<&str>) -> &str {
	name.unwrap_or("root")
}

pub fn require_actor<'a>(
	actors: &'a HashMap<String, ActorSession>,
	name: &str,
) -> Result<&'a ActorSession> {
	actors.get(name).ok_or_else(|| anyhow!("actor '{}' not configured", name))
}

pub fn resolve_string(
	literal: Option<&str>,
	env_name: Option<&str>,
	default: Option<&str>,
) -> Result<String> {
	if let Some(value) = literal
		&& !value.trim().is_empty()
	{
		return Ok(value.to_string());
	}

	if let Some(key) = env_name {
		let value = env::var(key).with_context(|| format!("reading env var {}", key))?;
		if !value.trim().is_empty() {
			return Ok(value);
		}
	}

	if let Some(value) = default
		&& !value.trim().is_empty()
	{
		return Ok(value.to_string());
	}

	bail!("required value missing")
}

/// Whether an actor names a username or password of its own, rather than
/// inheriting the connection's.
fn names_credentials(spec: &ActorSpec) -> bool {
	spec.username.is_some()
		|| spec.username_env.is_some()
		|| spec.password.is_some()
		|| spec.password_env.is_some()
}

fn required_string(literal: Option<&str>, env_name: Option<&str>, label: String) -> Result<String> {
	resolve_string(literal, env_name, None).with_context(|| format!("missing {label}"))
}

fn some_default(value: &str) -> Option<&str> {
	Some(value)
}

#[cfg(test)]
mod tests {
	use super::toml_to_surreal;

	/// The whole claims path on a real engine: an access that verifies with a
	/// JWKS URL is rekeyed from what `INFO FOR DB` renders, and a minted token
	/// then authenticates through its `AUTHENTICATE`, with `$auth`, `$access`
	/// and `$token` as they would be in production.
	#[tokio::test]
	async fn a_minted_token_authenticates_through_the_rekeyed_access() {
		use std::collections::BTreeSet;

		use serde_json::{Map, Value, json};
		use surrealdb::engine::any::connect;
		use surrealdb::opt::Config;
		use surrealdb::opt::auth::Root;
		use surrealdb::opt::capabilities::Capabilities;
		use surrealdb_types::SurrealValue;

		use super::super::jwt::SuiteSigner;
		use super::rekey_accesses;

		let root = || Root {
			username: "root".into(),
			password: "root".into(),
		};
		// A configured user turns authentication on for the embedded engine.
		let config = Config::new().user(root()).capabilities(Capabilities::all());
		let db = connect(("mem://", config)).await.unwrap();
		db.signin(root()).await.unwrap();
		db.use_ns("t").use_db("t").await.unwrap();
		db.query(
			"DEFINE TABLE user SCHEMAFULL PERMISSIONS FOR select WHERE id = $auth;
			 DEFINE FIELD sub ON user TYPE string;
			 DEFINE FIELD org ON user TYPE string;
			 DEFINE ACCESS app ON DATABASE TYPE RECORD
				WITH JWT URL 'https://idp.invalid/.well-known/jwks.json'
				AUTHENTICATE {
					IF $token.iss != 'https://idp.invalid' { THROW 'wrong issuer' };
					RETURN (SELECT VALUE id FROM user WHERE sub = $token.sub)[0];
				}
				DURATION FOR SESSION 1h;
			 CREATE user:alice SET sub = 'alice', org = 'o1';
			 CREATE user:bob SET sub = 'bob', org = 'o2';",
		)
		.await
		.unwrap()
		.check()
		.unwrap();

		let signer = SuiteSigner::generate();
		rekey_accesses(&db, &BTreeSet::from(["app".to_string()]), &signer).await.unwrap();

		let mut claims = Map::new();
		claims.insert("sub".into(), json!("alice"));
		claims.insert("iss".into(), json!("https://idp.invalid"));
		claims.insert("https://idp.invalid/org".into(), json!("o1"));
		let token = signer.mint("t", "t", "app", &claims).unwrap();
		db.authenticate(token).await.expect("the rekeyed access accepts the minted token");

		let mut response = db
			.query("RETURN [<string> $auth, $access, $token['https://idp.invalid/org']]; SELECT VALUE sub FROM user;")
			.await
			.unwrap()
			.check()
			.unwrap();
		let session: surrealdb_types::Value = response.take(0).unwrap();
		assert_eq!(
			Value::from_value(session).unwrap(),
			json!(["user:alice", "app", "o1"]),
			"AUTHENTICATE resolved the bearer and the custom claim is readable"
		);
		let visible: surrealdb_types::Value = response.take(1).unwrap();
		assert_eq!(
			Value::from_value(visible).unwrap(),
			json!(["alice"]),
			"permissions see the record user"
		);

		// The access's own checks still run: a token from another issuer is refused.
		let mut wrong = Map::new();
		wrong.insert("sub".into(), json!("alice"));
		let wrong_issuer = signer.mint("t", "t", "app", &wrong).unwrap();
		// The server reports a generic authentication failure, so only the refusal is checked.
		db.authenticate(wrong_issuer).await.expect_err("AUTHENTICATE throws for the wrong issuer");
	}

	#[test]
	fn toml_datetime_converts_to_surreal_datetime() {
		let val: toml::Value = toml::from_str("key = 1968-10-18T00:00:00Z\n").unwrap();
		let result = toml_to_surreal(val);
		match result {
			surrealdb_types::Value::Object(obj) => {
				let dt = obj.get("key").unwrap();
				assert!(
					matches!(dt, surrealdb_types::Value::Datetime(_)),
					"TOML native datetime must become Value::Datetime, got: {dt:?}"
				);
			}
			other => panic!("expected Object, got {other:?}"),
		}
	}

	#[test_case::test_case("dob = 1979-05-27\n" ; "local date")]
	#[test_case::test_case("at = 07:32:00\n" ; "local time")]
	#[test_case::test_case("at = 1979-05-27T07:32:00\n" ; "local datetime")]
	fn toml_datetime_without_offset_stays_string(src: &str) {
		let val: toml::Value = toml::from_str(src).unwrap();
		let surrealdb_types::Value::Object(obj) = toml_to_surreal(val) else {
			panic!("expected Object");
		};
		let (_, value) = obj.iter().next().expect("one key");
		assert!(
			matches!(value, surrealdb_types::Value::String(_)),
			"a TOML date or time without an offset must stay a string, got: {value:?}"
		);
	}

	#[test]
	fn toml_offset_datetime_with_non_utc_offset_converts() {
		let val: toml::Value = toml::from_str("at = 1979-05-27T00:32:00-07:00\n").unwrap();
		let surrealdb_types::Value::Object(obj) = toml_to_surreal(val) else {
			panic!("expected Object");
		};
		assert!(matches!(obj.get("at").unwrap(), surrealdb_types::Value::Datetime(_)));
	}

	#[test]
	fn toml_string_stays_string() {
		let val: toml::Value = toml::from_str(r#"email = "user@example.com""#).unwrap();
		let result = toml_to_surreal(val);
		match result {
			surrealdb_types::Value::Object(obj) => {
				assert!(matches!(obj.get("email").unwrap(), surrealdb_types::Value::String(_)));
			}
			other => panic!("expected Object, got {other:?}"),
		}
	}

	#[test]
	fn toml_quoted_datetime_string_stays_string() {
		// Single-quoted TOML literal strings must not be silently promoted to datetime.
		let val: toml::Value = toml::from_str(r#"birth_date = '1968-10-18T00:00:00Z'"#).unwrap();
		let result = toml_to_surreal(val);
		match result {
			surrealdb_types::Value::Object(obj) => {
				assert!(
					matches!(obj.get("birth_date").unwrap(), surrealdb_types::Value::String(_)),
					"literal strings must stay as Value::String"
				);
			}
			other => panic!("expected Object, got {other:?}"),
		}
	}

	#[test]
	fn toml_integer_converts_to_number_int() {
		let val: toml::Value = toml::from_str("age = 42\n").unwrap();
		let result = toml_to_surreal(val);
		match result {
			surrealdb_types::Value::Object(obj) => {
				assert!(matches!(obj.get("age").unwrap(), surrealdb_types::Value::Number(_)));
			}
			other => panic!("expected Object, got {other:?}"),
		}
	}
}
