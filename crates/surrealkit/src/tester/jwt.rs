//! Signed tokens for `kind = "token"` actors that carry `claims`.
//!
//! An application that signs its users in through an external identity provider
//! verifies their JWTs with a record or JWT access method, often with a JWKS
//! `URL`. A test cannot get the provider to sign tokens for it, so each suite
//! gets its own signing key instead:
//!
//! 1. The suite generates a random HS512 key ([`SuiteSigner::generate`]).
//! 2. Every access method a claims actor names is redefined, in the suite's
//!    throwaway database only, to verify tokens with that key
//!    ([`rekey_access_definition`]). Its `AUTHENTICATE`, `DURATION`, `AUDIENCE`
//!    and every other clause stay as written, so the access method under test is
//!    still the one that decides who the token's bearer is.
//! 3. The actor's token is minted with the claims it declares and signed with the
//!    suite key ([`SuiteSigner::mint`]).
//!
//! The project's own databases are never touched: the rekeyed definition lives
//! and dies with the suite database.

use anyhow::{Context, Result, bail};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde_json::{Map, Value, json};
use sha2::Sha512;
use time::OffsetDateTime;

use crate::surql_scan::{TokKind, scan};

/// How long a minted token is valid. Long enough for any suite.
const TOKEN_LIFETIME_SECS: i64 = 60 * 60;

/// The `iss` a minted token carries unless the actor sets its own.
const ISSUER: &str = "surrealkit-test";

/// A suite's signing key.
pub(crate) struct SuiteSigner {
	key: String,
}

impl std::fmt::Debug for SuiteSigner {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("SuiteSigner").field("key", &"<redacted>").finish()
	}
}

impl SuiteSigner {
	/// A fresh random key: 256 bits from two v4 UUIDs, as hex.
	///
	/// Hex keeps the key safe to embed in a SurrealQL string literal.
	pub(crate) fn generate() -> Self {
		let a = surrealdb_types::uuid::Uuid::new_v4().simple().to_string();
		let b = surrealdb_types::uuid::Uuid::new_v4().simple().to_string();
		Self {
			key: format!("{a}{b}"),
		}
	}

	#[cfg(test)]
	pub(crate) fn with_key(key: &str) -> Self {
		Self {
			key: key.to_string(),
		}
	}

	/// The key, for the rekeyed access definitions.
	pub(crate) fn key(&self) -> &str {
		&self.key
	}

	/// Mint an HS512 JWT for access method `access` on `namespace`/`database`.
	///
	/// The token carries `iss`, `iat`, `nbf`, `exp`, `NS`, `DB` and `AC`, then
	/// every entry of `claims`, which win over those defaults. SurrealDB reads its
	/// own claims in uppercase (`NS`, `DB`, `AC`, `ID`); anything else is the
	/// application's, readable as `$token.<name>` in `AUTHENTICATE` and in
	/// permissions.
	pub(crate) fn mint(
		&self,
		namespace: &str,
		database: &str,
		access: &str,
		claims: &Map<String, Value>,
	) -> Result<String> {
		let now = OffsetDateTime::now_utc().unix_timestamp();
		let mut payload = Map::new();
		payload.insert("iss".into(), json!(ISSUER));
		payload.insert("iat".into(), json!(now));
		payload.insert("nbf".into(), json!(now));
		payload.insert("exp".into(), json!(now + TOKEN_LIFETIME_SECS));
		payload.insert("NS".into(), json!(namespace));
		payload.insert("DB".into(), json!(database));
		payload.insert("AC".into(), json!(access));
		for (name, value) in claims {
			payload.insert(name.clone(), value.clone());
		}

		let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS512","typ":"JWT"}"#);
		let body = URL_SAFE_NO_PAD
			.encode(serde_json::to_vec(&Value::Object(payload)).context("encoding JWT claims")?);
		let signing_input = format!("{header}.{body}");
		let mut mac = Hmac::<Sha512>::new_from_slice(self.key.as_bytes())
			.context("an HMAC key can be any length")?;
		mac.update(signing_input.as_bytes());
		let signature = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
		Ok(format!("{signing_input}.{signature}"))
	}
}

/// Rewrite a `DEFINE ACCESS` statement, as `INFO FOR DB` renders it, to verify
/// tokens with the HS512 `key`, and make it an `OVERWRITE`.
///
/// Only the verification clause changes: `ALGORITHM <alg> KEY '...'` or
/// `URL '...'` becomes `ALGORITHM HS512 KEY '<key>'`, and a `WITH ISSUER KEY`
/// is dropped, since a symmetric key signs as well as verifies. A record
/// access's own signins then issue tokens with the suite key too. `AUDIENCE`,
/// `AUTHENTICATE`, `DURATION` and the rest are kept as written.
///
/// A bearer access has no JWT clause and is refused, as is anything that is not
/// a single `DEFINE ACCESS` statement.
pub(crate) fn rekey_access_definition(define: &str, key: &str) -> Result<String> {
	let stmts = scan(define).map_err(|err| anyhow::anyhow!("{err}"))?;
	let [stmt] = stmts.as_slice() else {
		bail!("expected one DEFINE ACCESS statement, got {}", stmts.len());
	};
	let src = define;
	let toks = &stmt.tokens;
	if !(stmt.is_word(src, 0, "DEFINE") && stmt.is_word(src, 1, "ACCESS")) {
		bail!("expected a DEFINE ACCESS statement, got: {define}");
	}
	let top = |i: usize, word: &str| {
		toks.get(i).is_some_and(|t| t.depth == 0) && stmt.is_word(src, i, word)
	};

	// Where the JWT clause starts: after `TYPE JWT`, or after a record access's
	// `WITH JWT`. Only top-level tokens count, so text inside a SIGNIN or
	// AUTHENTICATE block is never mistaken for the clause.
	let mut start = None;
	for i in 0..toks.len() {
		if top(i, "TYPE") && top(i + 1, "BEARER") {
			bail!(
				"it is a bearer access, which has no JWT verification to point at the suite's \
				 signing key; claims actors need a JWT or RECORD access"
			);
		}
		if (top(i, "TYPE") || top(i, "WITH")) && top(i + 1, "JWT") {
			start = Some(i + 2);
			break;
		}
	}
	let Some(start) = start else {
		bail!("found no JWT clause in: {define}");
	};

	let is_str = |i: usize| toks.get(i).is_some_and(|t| t.kind == TokKind::Str);
	// The verification: ALGORITHM <alg> KEY '<key>' | URL '<url>'.
	let verify_end = if top(start, "ALGORITHM") && top(start + 2, "KEY") && is_str(start + 3) {
		start + 3
	} else if top(start, "URL") && is_str(start + 1) {
		start + 1
	} else {
		bail!("could not read the JWT verification clause in: {define}");
	};
	// An optional AUDIENCE '<a>'[, '<b>' ...], kept as is.
	let mut next = verify_end + 1;
	if top(next, "AUDIENCE") {
		next += 1;
		while is_str(next) {
			next += 1;
			if toks.get(next).is_some_and(|t| &src[t.span.clone()] == ",") {
				next += 1;
			} else {
				break;
			}
		}
	}
	// An optional WITH ISSUER KEY '<key>', dropped.
	let issuer =
		(top(next, "WITH") && top(next + 1, "ISSUER") && top(next + 2, "KEY") && is_str(next + 3))
			.then(|| toks[next].span.start..toks[next + 3].span.end);

	let mut out = String::with_capacity(define.len() + key.len());
	let after_access = toks[1].span.end;
	out.push_str(&src[stmt.span.start..after_access]);
	if !top(2, "OVERWRITE") {
		// `IF NOT EXISTS` would keep the original definition, so it goes.
		if top(2, "IF") && top(3, "NOT") && top(4, "EXISTS") {
			out.push_str(" OVERWRITE");
			out.push_str(&src[toks[4].span.end..toks[start].span.start]);
		} else {
			out.push_str(" OVERWRITE");
			out.push_str(&src[after_access..toks[start].span.start]);
		}
	} else {
		out.push_str(&src[after_access..toks[start].span.start]);
	}
	out.push_str(&format!("ALGORITHM HS512 KEY '{key}'"));
	match issuer {
		Some(span) => {
			out.push_str(src[toks[verify_end].span.end..span.start].trim_end());
			out.push_str(&src[span.end..stmt.span.end]);
		}
		None => out.push_str(&src[toks[verify_end].span.end..stmt.span.end]),
	}
	Ok(out)
}

/// TOML claims as JSON. A TOML datetime becomes its RFC 3339 text.
pub(crate) fn toml_claims_to_json(value: &toml::Value) -> Result<Map<String, Value>> {
	fn convert(value: &toml::Value) -> Value {
		match value {
			toml::Value::String(s) => Value::String(s.clone()),
			toml::Value::Integer(i) => json!(i),
			toml::Value::Float(f) => json!(f),
			toml::Value::Boolean(b) => Value::Bool(*b),
			toml::Value::Datetime(dt) => Value::String(dt.to_string()),
			toml::Value::Array(items) => Value::Array(items.iter().map(convert).collect()),
			toml::Value::Table(table) => {
				Value::Object(table.iter().map(|(k, v)| (k.clone(), convert(v))).collect())
			}
		}
	}
	match convert(value) {
		Value::Object(map) => Ok(map),
		_ => bail!("`claims` must be a table, such as claims = {{ sub = \"user_1\" }}"),
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn decode(part: &str) -> Value {
		serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).expect("base64url")).expect("json")
	}

	#[test]
	fn mints_a_verifiable_hs512_token_with_defaults_and_claims() {
		let signer = SuiteSigner::with_key("k");
		let mut claims = Map::new();
		claims.insert("sub".into(), json!("user_1"));
		claims.insert("https://example.com/org".into(), json!("org_9"));
		claims.insert("iss".into(), json!("https://idp.example.com"));
		let token = signer.mint("ns", "db", "app", &claims).unwrap();

		let parts: Vec<&str> = token.split('.').collect();
		assert_eq!(parts.len(), 3);
		assert_eq!(decode(parts[0]), json!({ "alg": "HS512", "typ": "JWT" }));
		let payload = decode(parts[1]);
		assert_eq!(payload["NS"], "ns");
		assert_eq!(payload["DB"], "db");
		assert_eq!(payload["AC"], "app");
		assert_eq!(payload["sub"], "user_1");
		assert_eq!(payload["https://example.com/org"], "org_9");
		assert_eq!(payload["iss"], "https://idp.example.com", "an actor's claim wins");
		let (iat, exp) = (payload["iat"].as_i64().unwrap(), payload["exp"].as_i64().unwrap());
		assert_eq!(exp - iat, TOKEN_LIFETIME_SECS);

		let mut mac = Hmac::<Sha512>::new_from_slice(b"k").unwrap();
		mac.update(format!("{}.{}", parts[0], parts[1]).as_bytes());
		mac.verify_slice(&URL_SAFE_NO_PAD.decode(parts[2]).unwrap()).expect("signature checks out");
	}

	#[test]
	fn generated_keys_are_hex_and_differ() {
		let (a, b) = (SuiteSigner::generate(), SuiteSigner::generate());
		assert_eq!(a.key().len(), 64);
		assert!(a.key().chars().all(|c| c.is_ascii_hexdigit()));
		assert_ne!(a.key(), b.key());
		assert!(!format!("{a:?}").contains(a.key()), "Debug must not print the key");
	}

	#[test]
	fn rekeys_a_record_access_with_a_jwks_url_and_keeps_authenticate() {
		let def = "DEFINE ACCESS app ON DATABASE TYPE RECORD WITH JWT URL 'https://idp.example.com/jwks' \
			AUTHENTICATE { IF $token.iss != 'https://idp.example.com' { THROW 'bad issuer' }; \
			RETURN (SELECT * FROM user WHERE sub = $token.sub)[0].id } DURATION FOR TOKEN 15m, FOR SESSION 12h";
		let out = rekey_access_definition(def, "abc").unwrap();
		assert_eq!(
			out,
			"DEFINE ACCESS OVERWRITE app ON DATABASE TYPE RECORD WITH JWT ALGORITHM HS512 KEY 'abc' \
			AUTHENTICATE { IF $token.iss != 'https://idp.example.com' { THROW 'bad issuer' }; \
			RETURN (SELECT * FROM user WHERE sub = $token.sub)[0].id } DURATION FOR TOKEN 15m, FOR SESSION 12h"
		);
	}

	#[test]
	fn rekeys_a_record_access_with_signin_and_an_issuer_key() {
		let def = "DEFINE ACCESS user ON DATABASE TYPE RECORD \
			SIGNIN (SELECT * FROM user WHERE email = $email AND crypto::argon2::compare(pass, $pass)) \
			WITH JWT ALGORITHM RS256 KEY '[REDACTED]' WITH ISSUER KEY '[REDACTED]' DURATION FOR TOKEN 1h";
		let out = rekey_access_definition(def, "abc").unwrap();
		assert_eq!(
			out,
			"DEFINE ACCESS OVERWRITE user ON DATABASE TYPE RECORD \
			SIGNIN (SELECT * FROM user WHERE email = $email AND crypto::argon2::compare(pass, $pass)) \
			WITH JWT ALGORITHM HS512 KEY 'abc' DURATION FOR TOKEN 1h"
		);
	}

	#[test]
	fn rekeys_a_jwt_access_and_keeps_its_audience() {
		let def = "DEFINE ACCESS api ON DATABASE TYPE JWT ALGORITHM HS256 KEY '[REDACTED]' \
			AUDIENCE 'a', 'b' WITH ISSUER KEY '[REDACTED]' DURATION FOR SESSION 1h";
		assert_eq!(
			rekey_access_definition(def, "abc").unwrap(),
			"DEFINE ACCESS OVERWRITE api ON DATABASE TYPE JWT ALGORITHM HS512 KEY 'abc' \
			AUDIENCE 'a', 'b' DURATION FOR SESSION 1h"
		);
	}

	#[test]
	fn a_with_jwt_inside_a_block_is_not_the_clause() {
		let def = "DEFINE ACCESS app ON DATABASE TYPE RECORD \
			SIGNIN { RETURN 'WITH JWT URL'; } WITH JWT URL 'https://x/jwks'";
		assert_eq!(
			rekey_access_definition(def, "k").unwrap(),
			"DEFINE ACCESS OVERWRITE app ON DATABASE TYPE RECORD \
			SIGNIN { RETURN 'WITH JWT URL'; } WITH JWT ALGORITHM HS512 KEY 'k'"
		);
	}

	#[test]
	fn keeps_an_existing_overwrite_and_replaces_if_not_exists() {
		assert_eq!(
			rekey_access_definition("DEFINE ACCESS OVERWRITE a ON DATABASE TYPE JWT URL 'u'", "k")
				.unwrap(),
			"DEFINE ACCESS OVERWRITE a ON DATABASE TYPE JWT ALGORITHM HS512 KEY 'k'"
		);
		assert_eq!(
			rekey_access_definition(
				"DEFINE ACCESS IF NOT EXISTS a ON DATABASE TYPE JWT URL 'u'",
				"k"
			)
			.unwrap(),
			"DEFINE ACCESS OVERWRITE a ON DATABASE TYPE JWT ALGORITHM HS512 KEY 'k'"
		);
	}

	#[test]
	fn refuses_a_bearer_access() {
		let err =
			rekey_access_definition("DEFINE ACCESS b ON DATABASE TYPE BEARER FOR RECORD", "k")
				.unwrap_err()
				.to_string();
		assert!(err.contains("bearer"), "{err}");
	}

	#[test]
	fn toml_claims_become_json() {
		let value: toml::Value = toml::from_str(
			"sub = \"u\"\nroles = [\"a\", \"b\"]\nn = 3\nat = 1979-05-27T07:32:00Z\n",
		)
		.unwrap();
		let claims = toml_claims_to_json(&value).unwrap();
		assert_eq!(claims["sub"], "u");
		assert_eq!(claims["roles"], json!(["a", "b"]));
		assert_eq!(claims["n"], 3);
		assert_eq!(claims["at"], "1979-05-27T07:32:00Z");
		assert!(toml_claims_to_json(&toml::Value::Integer(1)).is_err());
	}
}
