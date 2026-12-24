//! The version-qualified `INFO … STRUCTURE` adapter (contract sections 1 and 15).
//!
//! `INFO FOR DB STRUCTURE` and `INFO FOR TABLE <t> STRUCTURE` are documented by SurrealDB as
//! internal and subject to change, so they are read only through an adapter per supported
//! engine minor. An adapter knows every key its minor returns: a key it does not know is an
//! error diagnostic (`structure-unknown-key`), never silently dropped, and an engine minor
//! with no adapter is an error (`structure-unsupported-engine`) — the caller then falls back
//! to [`super::info_v2`].
//!
//! Supported: SurrealDB 3.2.x (`structure-3.2`), 3.3.x (`structure-3.3`) and 4.0.x
//! (`structure-4.0`). The adapters differ only where the engines do (section 15): 3.3 adds `lightweight`, `inline`, a module's
//! `unsigned`, a sequence's `resume`, a user's `scram`, an access's `context` and a JWT's
//! `audience` (both reported as `definition-unsupported`), and parenthesises statements in
//! event `THEN` lists and access `SIGNUP`/`SIGNIN`/`AUTHENTICATE`, which `structure-3.3` removes.
//! 4.0 reads as 3.3 does and renames modules to extensions (`extensions`, which also carry
//! `digest` and `capabilities`, both reported as `definition-unsupported`), adds `DEFINE TYPE`
//! (`types`, reported as `definition-unsupported`) and the bookkeeping `compatibility`, a bucket's
//! `presign_nonce` and a table's `migrations`, none of which is schema.
//!
//! Plain `INFO` text, when the caller has it, is attached to tables and fields as `define`
//! evidence. For a known 3.3 wildcard duplicate it can corroborate which structured entry
//! is effective. Structured entries remain the source of semantic values.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use super::build_v2::{RawField, RawFunction, RawIndex, RawKeyComponent, RawSchema, RawTable};
use super::define::parse_field;
use super::diagnostics::{Diagnostic, Severity, codes};
use super::document::{
	Access, AccessMethod, Analyzer, Api, ApiAction, BearerSubject, Bucket, Changefeed, Config,
	Durations, Event, Executable, FieldPermissions, Kind, Middleware, ModuleDef, Param, Permission,
	Sequence, TablePermissions, TableType, User, Verify, VerifyAlg, VerifyUrl,
};
use super::info_v2;
use super::kind_v2::parse_top;
use super::refine::strip_statement_parens;
use super::scan::{field_path, split_field_name};

/// A supported engine minor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Adapter {
	/// SurrealDB 3.2.x.
	Structure32,
	/// SurrealDB 3.3.x.
	Structure33,
	/// SurrealDB 4.0.x.
	Structure40,
}

impl Adapter {
	/// The adapter for an engine version (`MAJOR.MINOR.PATCH`, anything after ignored), or
	/// `None` when that minor is not supported.
	pub fn for_engine(version: &str) -> Option<Adapter> {
		let mut parts = version.split(['.', '-', '+']);
		match (parts.next(), parts.next()) {
			(Some("3"), Some("2")) => Some(Adapter::Structure32),
			(Some("3"), Some("3")) => Some(Adapter::Structure33),
			(Some("4"), Some("0")) => Some(Adapter::Structure40),
			_ => None,
		}
	}

	/// The name recorded in `provenance.adapter`.
	pub fn name(self) -> &'static str {
		match self {
			Adapter::Structure32 => "structure-3.2",
			Adapter::Structure33 => "structure-3.3",
			Adapter::Structure40 => "structure-4.0",
		}
	}

	/// Whether the engine has what 3.3 added: its keys, and statements written without the
	/// parentheses 3.2 puts around them.
	fn is_33(self) -> bool {
		matches!(self, Adapter::Structure33 | Adapter::Structure40)
	}

	fn is_40(self) -> bool {
		self == Adapter::Structure40
	}
}

/// The keys only 4.0 returns, as `(what, key)` on an object [`Reader::object`] reads. Three are
/// engine bookkeeping that is not schema: the database's `compatibility` level, a bucket's
/// `presign_nonce` (random for every definition) and a table's `migrations`, with its
/// `generation` counter. `extensions` and `types` are definitions, read below, and so are a
/// field's `components`: the named parts of a record id, which only an `id` field whose
/// `TYPE` names them has ([`read_key_components`]).
const KEYS_40: &[(&str, &str)] = &[
	("db", "compatibility"),
	("db", "extensions"),
	("db", "types"),
	("bucket", "presign_nonce"),
	("tableInfo", "migrations"),
	("field", "components"),
];

/// What one introspection read: `INFO FOR DB STRUCTURE`, and per table `INFO FOR TABLE
/// STRUCTURE`, plus — optional evidence — the plain `INFO` results.
pub struct StructureInput<'a> {
	pub db: &'a Value,
	/// `(table name, INFO FOR TABLE <t> STRUCTURE)`.
	pub tables: &'a [(String, Value)],
	/// Plain `INFO FOR DB`, for `define` evidence.
	pub db_info: Option<&'a Value>,
	/// `(table name, INFO FOR TABLE <t>)`, for `define` evidence.
	pub tables_info: &'a [(String, Value)],
}

/// Reading context: the adapter, and where unknown keys are reported.
struct Reader {
	adapter: Adapter,
	diagnostics: Vec<Diagnostic>,
}

impl Reader {
	/// The object `value` is, after reporting every key outside `known` (and outside `known33`
	/// unless the adapter is 3.3 or later, and outside [`KEYS_40`] unless it is 4.0).
	fn object<'v>(
		&mut self,
		value: &'v Value,
		what: &str,
		known: &[&str],
		known33: &[&str],
		table: Option<&str>,
	) -> Option<&'v Map<String, Value>> {
		let Some(map) = value.as_object() else {
			self.shape(what, value, "an object", table);
			return None;
		};
		for key in map.keys() {
			let ok = known.contains(&key.as_str())
				|| (self.adapter.is_33() && known33.contains(&key.as_str()))
				|| (self.adapter.is_40() && KEYS_40.contains(&(what, key.as_str())));
			if !ok {
				let mut d = Diagnostic::new(
					Severity::Error,
					codes::STRUCTURE_UNKNOWN_KEY,
					format!("{what}.{key}"),
					format!(
						"INFO STRUCTURE returned the key `{key}` on {what}, which the {} adapter \
						 does not map",
						self.adapter.name()
					),
				);
				if let Some(t) = table {
					d = d.on_table(t);
				}
				self.diagnostics.push(d);
			}
		}
		Some(map)
	}

	/// Report a value of the wrong JSON type.
	fn shape(&mut self, what: &str, value: &Value, expected: &str, table: Option<&str>) {
		let mut d = Diagnostic::new(
			Severity::Error,
			codes::STRUCTURE_UNKNOWN_KEY,
			format!("{what}: {value}"),
			format!(
				"INFO STRUCTURE returned {value} for {what}, where the {} adapter expects {expected}",
				self.adapter.name()
			),
		);
		if let Some(t) = table {
			d = d.on_table(t);
		}
		self.diagnostics.push(d);
	}

	fn string(
		&mut self,
		map: &Map<String, Value>,
		key: &str,
		what: &str,
		table: Option<&str>,
	) -> Option<String> {
		match map.get(key) {
			None | Some(Value::Null) => None,
			Some(Value::String(s)) => Some(s.clone()),
			Some(other) => {
				self.shape(&format!("{what}.{key}"), other, "a string", table);
				None
			}
		}
	}

	fn flag(
		&mut self,
		map: &Map<String, Value>,
		key: &str,
		what: &str,
		table: Option<&str>,
	) -> bool {
		match map.get(key) {
			None | Some(Value::Null) => false,
			Some(Value::Bool(b)) => *b,
			Some(other) => {
				self.shape(&format!("{what}.{key}"), other, "a boolean", table);
				false
			}
		}
	}

	fn integer(
		&mut self,
		map: &Map<String, Value>,
		key: &str,
		what: &str,
		table: Option<&str>,
	) -> Option<u64> {
		match map.get(key) {
			None | Some(Value::Null) => None,
			Some(Value::Number(n)) if n.as_u64().is_some() => n.as_u64(),
			Some(other) => {
				self.shape(&format!("{what}.{key}"), other, "a non-negative integer", table);
				None
			}
		}
	}

	fn strings(
		&mut self,
		map: &Map<String, Value>,
		key: &str,
		what: &str,
		table: Option<&str>,
	) -> Vec<String> {
		match map.get(key) {
			None | Some(Value::Null) => Vec::new(),
			Some(Value::Array(items)) => items
				.iter()
				.filter_map(|item| match item {
					Value::String(s) => Some(s.clone()),
					other => {
						self.shape(&format!("{what}.{key}[]"), other, "a string", table);
						None
					}
				})
				.collect(),
			Some(other) => {
				self.shape(&format!("{what}.{key}"), other, "an array", table);
				Vec::new()
			}
		}
	}

	fn array<'v>(
		&mut self,
		map: &'v Map<String, Value>,
		key: &str,
		what: &str,
		table: Option<&str>,
	) -> &'v [Value] {
		match map.get(key) {
			Some(Value::Array(items)) => items,
			None | Some(Value::Null) => &[],
			Some(other) => {
				self.shape(&format!("{what}.{key}"), other, "an array", table);
				&[]
			}
		}
	}

	fn permission(
		&mut self,
		map: &Map<String, Value>,
		key: &str,
		what: &str,
		table: Option<&str>,
		absent: bool,
	) -> Permission {
		match map.get(key) {
			None | Some(Value::Null) => Permission::Bool(absent),
			Some(Value::Bool(b)) => Permission::Bool(*b),
			Some(Value::String(s)) => Permission::Expr(s.clone()),
			Some(other) => {
				self.shape(&format!("{what}.{key}"), other, "a boolean or an expression", table);
				Permission::Bool(absent)
			}
		}
	}

	fn statement(&self, text: String) -> String {
		if self.adapter.is_33() {
			strip_statement_parens(&text)
		} else {
			text
		}
	}
}

/// The `DEFINE …` string under `category.name` in a plain `INFO` result.
fn define_of(info: Option<&Value>, category: &str, name: &str) -> Option<String> {
	info?.get(category)?.get(name)?.as_str().map(str::to_string)
}

/// Read a whole schema through `adapter`.
pub(super) fn read(adapter: Adapter, input: &StructureInput<'_>) -> RawSchema {
	let mut r = Reader {
		adapter,
		diagnostics: Vec::new(),
	};
	let mut raw = RawSchema::default();
	let Some(db) = r.object(
		input.db,
		"db",
		&[
			"accesses",
			"analyzers",
			"apis",
			"buckets",
			"configs",
			"functions",
			"models",
			"modules",
			"params",
			"sequences",
			"tables",
			"users",
		],
		&[],
		None,
	) else {
		raw.diagnostics = r.diagnostics;
		return raw;
	};

	for table in r.array(db, "tables", "db", None).to_vec() {
		if let Some(t) = read_table(&mut r, &table, input) {
			raw.tables.push(t);
		}
	}
	for f in r.array(db, "functions", "db", None).to_vec() {
		if let Some(f) = read_function(&mut r, &f) {
			raw.functions.push(f);
		}
	}
	for p in r.array(db, "params", "db", None).to_vec() {
		if let Some(map) =
			r.object(&p, "param", &["name", "value", "permissions", "comment"], &[], None)
		{
			raw.params.push(Param {
				name: r.string(map, "name", "param", None).unwrap_or_default(),
				value: r.string(map, "value", "param", None).unwrap_or_default(),
				permissions: r.permission(map, "permissions", "param", None, false),
				comment: r.string(map, "comment", "param", None),
			});
		}
	}
	for a in r.array(db, "accesses", "db", None).to_vec() {
		if let Some(a) = read_access(&mut r, &a) {
			raw.accesses.push(a);
		}
	}
	for a in r.array(db, "analyzers", "db", None).to_vec() {
		if let Some(map) = r.object(
			&a,
			"analyzer",
			&["name", "function", "tokenizers", "filters", "comment"],
			&[],
			None,
		) {
			raw.analyzers.push(Analyzer {
				name: r.string(map, "name", "analyzer", None).unwrap_or_default(),
				function: r.string(map, "function", "analyzer", None).map(|f| prefixed("fn::", f)),
				tokenizers: r.strings(map, "tokenizers", "analyzer", None),
				filters: r.strings(map, "filters", "analyzer", None),
				comment: r.string(map, "comment", "analyzer", None),
			});
		}
	}
	for s in r.array(db, "sequences", "db", None).to_vec() {
		if let Some(map) =
			r.object(&s, "sequence", &["name", "batch", "start", "timeout"], &["resume"], None)
		{
			raw.sequences.push(Sequence {
				name: r.string(map, "name", "sequence", None).unwrap_or_default(),
				batch: scalar_text(map.get("batch")),
				start: scalar_text(map.get("start")),
				timeout: r.string(map, "timeout", "sequence", None),
			});
		}
	}
	for b in r.array(db, "buckets", "db", None).to_vec() {
		if let Some(map) = r.object(
			&b,
			"bucket",
			&["name", "backend", "readonly", "permissions", "comment"],
			&[],
			None,
		) {
			raw.buckets.push(Bucket {
				name: r.string(map, "name", "bucket", None).unwrap_or_default(),
				backend: r.string(map, "backend", "bucket", None).unwrap_or_default(),
				readonly: r.flag(map, "readonly", "bucket", None),
				permissions: r.permission(map, "permissions", "bucket", None, false),
				comment: r.string(map, "comment", "bucket", None),
			});
		}
	}
	for a in r.array(db, "apis", "db", None).to_vec() {
		if let Some(api) = read_api(&mut r, &a) {
			raw.apis.push(api);
		}
	}
	for m in r.array(db, "modules", "db", None).to_vec() {
		if let Some(map) = r.object(
			&m,
			"module",
			&["name", "executable", "permissions", "comment"],
			&["unsigned"],
			None,
		) {
			raw.modules.push(read_module(&mut r, map, "module"));
		}
	}
	// 4.0 calls modules extensions. They keep the document's `mod::` name, the alias 4.0 still
	// accepts.
	for e in r.array(db, "extensions", "db", None).to_vec() {
		if let Some(map) = r.object(
			&e,
			"extension",
			&["name", "executable", "permissions", "comment", "unsigned", "digest", "capabilities"],
			&[],
			None,
		) {
			let name = r.string(map, "name", "extension", None).unwrap_or_default();
			// Known, and not modelled: the same warning the plain-INFO reader gives.
			for clause in ["digest", "capabilities"] {
				if map.contains_key(clause) {
					r.diagnostics.push(Diagnostic::new(
						Severity::Warning,
						codes::DEFINITION_UNSUPPORTED,
						format!("module {name}"),
						format!(
							"{} is not carried by schema document v2",
							clause.to_ascii_uppercase()
						),
					));
				}
			}
			raw.modules.push(read_module(&mut r, map, "extension"));
		}
	}
	for c in r.array(db, "configs", "db", None).to_vec() {
		if let Some(config) = read_config(&mut r, &c) {
			raw.configs.push(config);
		}
	}
	for u in r.array(db, "users", "db", None).to_vec() {
		if let Some(map) = r.object(
			&u,
			"user",
			&["name", "roles", "duration", "comment", "hash"],
			&["scram"],
			None,
		) {
			raw.users.push(User {
				name: r.string(map, "name", "user", None).unwrap_or_default(),
				roles: r.strings(map, "roles", "user", None),
				durations: read_durations(&mut r, map.get("duration"), "user"),
				comment: r.string(map, "comment", "user", None),
			});
		}
	}
	for category in ["models", "types"] {
		for m in r.array(db, category, "db", None).to_vec() {
			r.diagnostics.push(Diagnostic::new(
				Severity::Warning,
				codes::DEFINITION_UNSUPPORTED,
				m.to_string(),
				format!("INFO FOR DB category `{category}` is not part of schema document v2"),
			));
		}
	}

	raw.diagnostics = r.diagnostics;
	raw
}

/// A module (4.0: an extension) from its structure object, which `what` names in diagnostics.
fn read_module(r: &mut Reader, map: &Map<String, Value>, what: &str) -> ModuleDef {
	let executable_what = format!("{what}.executable");
	let executable = map
		.get("executable")
		.and_then(|e| r.object(e, &executable_what, &["type", "bucket", "key"], &[], None))
		.map(|e| Executable {
			executable_type: r.string(e, "type", &executable_what, None).unwrap_or_default(),
			bucket: r.string(e, "bucket", &executable_what, None),
			key: r.string(e, "key", &executable_what, None),
		});
	ModuleDef {
		name: prefixed("mod::", r.string(map, "name", what, None).unwrap_or_default()),
		executable: executable.unwrap_or(Executable {
			executable_type: String::new(),
			bucket: None,
			key: None,
		}),
		permissions: r.permission(map, "permissions", what, None, false),
		comment: r.string(map, "comment", what, None),
	}
}

/// `prefix` + `name`, unless `name` already starts with it.
fn prefixed(prefix: &str, name: String) -> String {
	if name.starts_with(prefix) {
		name
	} else {
		format!("{prefix}{name}")
	}
}

/// A string or number as text (sequence parameters are strings on both minors).
fn scalar_text(value: Option<&Value>) -> String {
	match value {
		Some(Value::String(s)) => s.clone(),
		Some(Value::Number(n)) => n.to_string(),
		_ => String::new(),
	}
}

fn read_table(r: &mut Reader, value: &Value, input: &StructureInput<'_>) -> Option<RawTable> {
	let map = r.object(
		value,
		"table",
		&[
			"name",
			"id",
			"kind",
			"schemafull",
			"drop",
			"view",
			"changefeed",
			"permissions",
			"comment",
		],
		&[],
		None,
	)?;
	let name = r.string(map, "name", "table", None).unwrap_or_default();
	let t = Some(name.as_str());

	let kind = map.get("kind").and_then(|k| {
		r.object(k, "table.kind", &["kind", "in", "out", "enforced"], &["lightweight"], t)
	});
	let table_type = match kind {
		Some(k) => {
			let word =
				r.string(k, "kind", "table.kind", t).unwrap_or_default().to_ascii_uppercase();
			match word.as_str() {
				"RELATION" => {
					let mut from = r.strings(k, "in", "table.kind", t);
					let mut to = r.strings(k, "out", "table.kind", t);
					from.sort();
					from.dedup();
					to.sort();
					to.dedup();
					TableType::Relation {
						from,
						to,
						enforced: r.flag(k, "enforced", "table.kind", t),
						lightweight: r.flag(k, "lightweight", "table.kind", t),
					}
				}
				"ANY" => TableType::Any,
				"NORMAL" => TableType::Normal,
				other => {
					r.shape(
						"table.kind.kind",
						&Value::String(other.to_string()),
						"NORMAL, ANY or RELATION",
						t,
					);
					TableType::Any
				}
			}
		}
		None => TableType::Any,
	};

	let changefeed = map
		.get("changefeed")
		.filter(|v| !v.is_null())
		.and_then(|c| r.object(c, "table.changefeed", &["expiry", "original"], &[], t))
		.map(|c| Changefeed {
			expiry: r.string(c, "expiry", "table.changefeed", t).unwrap_or_default(),
			include_original: r.flag(c, "original", "table.changefeed", t),
		});
	let permissions = match map.get("permissions") {
		Some(p) => match r.object(
			p,
			"table.permissions",
			&["select", "create", "update", "delete"],
			&[],
			t,
		) {
			Some(p) => TablePermissions {
				select: r.permission(p, "select", "table.permissions", t, false),
				create: r.permission(p, "create", "table.permissions", t, false),
				update: r.permission(p, "update", "table.permissions", t, false),
				delete: r.permission(p, "delete", "table.permissions", t, false),
			},
			None => none_table_permissions(),
		},
		None => none_table_permissions(),
	};
	let view = r
		.string(map, "view", "table", t)
		.map(|v| v.strip_prefix("AS ").map_or(v.clone(), str::to_string));

	let empty = Value::Null;
	let info = input.tables.iter().find(|(n, _)| *n == name).map_or(&empty, |(_, i)| i);
	let plain = input.tables_info.iter().find(|(n, _)| *n == name).map(|(_, i)| i);
	let (fields, indexes, events) = read_table_info(r, &name, info, plain);

	let schemafull = r.flag(map, "schemafull", "table", t);
	let drop = r.flag(map, "drop", "table", t);
	let comment = r.string(map, "comment", "table", t);
	Some(RawTable {
		define: define_of(input.db_info, "tables", &name),
		name,
		table_type,
		schemafull,
		drop,
		view,
		changefeed,
		permissions,
		comment,
		fields,
		indexes,
		events,
	})
}

fn none_table_permissions() -> TablePermissions {
	TablePermissions {
		select: Permission::Bool(false),
		create: Permission::Bool(false),
		update: Permission::Bool(false),
		delete: Permission::Bool(false),
	}
}

fn read_table_info(
	r: &mut Reader,
	table: &str,
	info: &Value,
	plain: Option<&Value>,
) -> (Vec<RawField>, Vec<RawIndex>, Vec<super::document::Event>) {
	let t = Some(table);
	let mut fields = Vec::new();
	let mut indexes = Vec::new();
	let mut events = Vec::new();
	if info.is_null() {
		return (fields, indexes, events);
	}
	// `lives` are running live queries and `tables` the views fed by this table: neither is
	// schema of this table.
	let Some(map) =
		r.object(info, "tableInfo", &["events", "fields", "indexes", "lives", "tables"], &[], t)
	else {
		return (fields, indexes, events);
	};
	for f in r.array(map, "fields", "tableInfo", t).to_vec() {
		let Some(f) = r.object(
			&f,
			"field",
			&[
				"name",
				"table",
				"kind",
				"flexible",
				"readonly",
				"default",
				"default_always",
				"value",
				"computed",
				"assert",
				"reference",
				"permissions",
				"comment",
			],
			&["inline"],
			t,
		) else {
			continue;
		};
		let name = r.string(f, "name", "field", t).unwrap_or_default();
		let reference = f
			.get("reference")
			.filter(|v| !v.is_null())
			.and_then(|v| r.object(v, "field.reference", &["on_delete"], &[], t))
			.map(|v| r.string(v, "on_delete", "field.reference", t).unwrap_or_default());
		let permissions = match f.get("permissions") {
			Some(p) => {
				match r.object(p, "field.permissions", &["select", "create", "update"], &[], t) {
					Some(p) => FieldPermissions {
						select: r.permission(p, "select", "field.permissions", t, true),
						create: r.permission(p, "create", "field.permissions", t, true),
						update: r.permission(p, "update", "field.permissions", t, true),
					},
					None => FieldPermissions::full(),
				}
			}
			None => FieldPermissions::full(),
		};
		let default = r
			.string(f, "default", "field", t)
			.map(|expr| (expr, r.flag(f, "default_always", "field", t)));
		let key_components = read_key_components(r, f, t);
		fields.push(RawField {
			define: plain.and_then(|p| p.get("fields")?.get(&name)?.as_str().map(str::to_string)),
			kind: r.string(f, "kind", "field", t),
			flexible: r.flag(f, "flexible", "field", t),
			readonly: r.flag(f, "readonly", "field", t),
			inline: r.flag(f, "inline", "field", t),
			default,
			value: r.string(f, "value", "field", t),
			computed: r.string(f, "computed", "field", t),
			assert: r.string(f, "assert", "field", t),
			reference,
			permissions,
			comment: r.string(f, "comment", "field", t),
			key_components,
			name,
		});
	}
	for i in r.array(map, "indexes", "tableInfo", t).to_vec() {
		let Some(i) = r.object(&i, "index", &["name", "table", "cols", "index", "comment"], &[], t)
		else {
			continue;
		};
		indexes.push(RawIndex {
			name: r.string(i, "name", "index", t).unwrap_or_default(),
			columns: r.strings(i, "cols", "index", t),
			clause: r.string(i, "index", "index", t).unwrap_or_default(),
			comment: r.string(i, "comment", "index", t),
		});
	}
	for e in r.array(map, "events", "tableInfo", t).to_vec() {
		let Some(e) = r.object(
			&e,
			"event",
			&["name", "what", "when", "then", "async", "retry", "maxdepth", "comment"],
			&[],
			t,
		) else {
			continue;
		};
		let then = r.strings(e, "then", "event", t).into_iter().map(|s| r.statement(s)).collect();
		events.push(Event {
			name: r.string(e, "name", "event", t).unwrap_or_default(),
			when: r.string(e, "when", "event", t).unwrap_or_else(|| "true".to_string()),
			then,
			is_async: r.flag(e, "async", "event", t),
			retry: r.integer(e, "retry", "event", t),
			max_depth: r.integer(e, "maxdepth", "event", t),
			comment: r.string(e, "comment", "event", t),
		});
	}
	(normalize_fields(r, table, fields, plain), indexes, events)
}

/// The named parts of a record id: the `components` SurrealDB 4.0 lists on an `id` field whose
/// `TYPE` names them, `[{ name, position, kind }, …]`, one for each item of the key's tuple
/// and in its order. The kind beside it is written without the names (`[string, datetime]`),
/// so this list is where STRUCTURE says them.
///
/// `None` when the field has no `components`. A list this reader does not understand (an
/// empty one, an entry without a name, or positions that are not `0, 1, 2, …` in order) is
/// reported as an error and read as far as it can be, so the builder then refuses names that
/// do not fit the kind instead of trusting them.
fn read_key_components(
	r: &mut Reader,
	field: &Map<String, Value>,
	table: Option<&str>,
) -> Option<Vec<RawKeyComponent>> {
	let listed = field.get("components")?;
	if listed.is_null() {
		return None;
	}
	let entries = r.array(field, "components", "field", table);
	if entries.is_empty() && listed.is_array() {
		r.shape("field.components", listed, "at least one component", table);
	}
	let mut components = Vec::new();
	for (index, entry) in entries.iter().enumerate() {
		let what = "field.components[]";
		let Some(entry) = r.object(entry, what, &["name", "position", "kind"], &[], table) else {
			continue;
		};
		let position = r.integer(entry, "position", what, table);
		if position != Some(index as u64) {
			r.shape(
				&format!("{what}.position"),
				entry.get("position").unwrap_or(&Value::Null),
				&format!("{index}, its place in the list"),
				table,
			);
		}
		let Some(name) = r.string(entry, "name", what, table) else {
			r.shape(&format!("{what}.name"), &Value::Null, "the name of the part", table);
			continue;
		};
		components.push(RawKeyComponent {
			name,
			kind: r.string(entry, "kind", what, table),
		});
	}
	Some(components)
}

fn normalize_fields(
	r: &mut Reader,
	table: &str,
	fields: Vec<RawField>,
	plain: Option<&Value>,
) -> Vec<RawField> {
	let mut by_path: BTreeMap<Vec<String>, Vec<RawField>> = BTreeMap::new();
	for field in fields {
		by_path.entry(field_path(&field.name)).or_default().push(field);
	}
	let mut shadows = Vec::new();
	for (path, entries) in &by_path {
		if entries.len() == 1 {
			continue;
		}
		let winner = if r.adapter == Adapter::Structure33 {
			wildcard_definition(table, path, entries, &by_path, plain)
		} else {
			None
		};
		if let Some(winner) = winner {
			shadows.push((path.clone(), winner));
		} else {
			r.diagnostics.push(
				Diagnostic::new(
					Severity::Error,
					codes::FIELD_PATH_AMBIGUOUS,
					entries[0].name.clone(),
					"INFO STRUCTURE returned repeated definitions without a provable effective field.",
				)
				.on_table(table)
				.on_field(path.clone()),
			);
		}
	}
	for (path, winner) in shadows {
		if let Some(entries) = by_path.get_mut(&path) {
			let field = entries.swap_remove(winner);
			*entries = vec![field];
		}
	}
	by_path.into_values().flatten().collect()
}

/// In 3.3 the recursively generated wildcard can be stored under its SQL-rendered name,
/// while the explicit definition is stored under its raw name. Both render alike in
/// STRUCTURE. Require that key mismatch, a matching parent element type, an unadorned
/// generated entry, and a matching plain INFO definition before combining the pair.
fn wildcard_definition(
	table: &str,
	path: &[String],
	entries: &[RawField],
	by_path: &BTreeMap<Vec<String>, Vec<RawField>>,
	plain: Option<&Value>,
) -> Option<usize> {
	let [left, right] = entries else {
		return None;
	};
	let name = &left.name;
	let parts = split_field_name(name);
	if name != &right.name
		|| !parts.last().is_some_and(|(part, quoted)| part == "*" && !quoted)
		|| left.kind != right.kind
	{
		return None;
	}
	let (_, parent_path) = path.split_last()?;
	let (parent, others) = by_path.get(parent_path)?.split_first()?;
	if others.iter().any(|other| other.kind != parent.kind || other.flexible != parent.flexible) {
		return None;
	}
	let kind = parse_top(left.kind.as_deref()?);
	let container = parse_top(parent.kind.as_deref()?);
	let item = match container.kind {
		Kind::Array {
			item,
			..
		}
		| Kind::Set {
			item,
			..
		} => item,
		_ => return None,
	};
	if kind.optional
		|| !kind.problems.is_empty()
		|| !container.problems.is_empty()
		|| *item != kind.kind
	{
		return None;
	}
	let mut plain_fields =
		plain?.get("fields")?.as_object()?.iter().filter(|(key, _)| field_path(key) == path);
	let (key, definition) = plain_fields.next()?;
	if key == name || plain_fields.next().is_some() {
		return None;
	}
	let definition = definition.as_str()?;
	let parsed = parse_field(definition);
	if field_path(parsed.table) != [table] {
		return None;
	}
	let mut decoded = info_v2::read_field(definition, parsed);
	entries.iter().enumerate().find_map(|(index, field)| {
		decoded.define.clone_from(&field.define);
		(&decoded == field && is_wildcard_shadow(&entries[1 - index], parent)).then_some(index)
	})
}

fn is_wildcard_shadow(field: &RawField, parent: &RawField) -> bool {
	field.flexible == parent.flexible
		&& !field.readonly
		&& !field.inline
		&& field.default.is_none()
		&& field.value.is_none()
		&& field.computed.is_none()
		&& field.assert.is_none()
		&& field.reference.is_none()
		&& field.permissions == FieldPermissions::full()
		&& field.comment.is_none()
}

fn read_function(r: &mut Reader, value: &Value) -> Option<RawFunction> {
	let map = r.object(
		value,
		"function",
		&["name", "args", "returns", "block", "permissions", "comment"],
		&[],
		None,
	)?;
	let name = r.string(map, "name", "function", None).unwrap_or_default();
	let mut args = Vec::new();
	for arg in r.array(map, "args", "function", None).to_vec() {
		match arg.as_array().map(Vec::as_slice) {
			Some([Value::String(n), Value::String(k)]) => args.push((n.clone(), k.clone())),
			_ => r.shape("function.args[]", &arg, "a [name, kind] pair", None),
		}
	}
	Some(RawFunction {
		returns: r.string(map, "returns", "function", None),
		block: r.string(map, "block", "function", None).unwrap_or_default(),
		permissions: r.permission(map, "permissions", "function", None, false),
		comment: r.string(map, "comment", "function", None),
		args,
		name,
	})
}

fn read_durations(r: &mut Reader, value: Option<&Value>, what: &str) -> Durations {
	let what = format!("{what}.duration");
	let Some(map) = value
		.filter(|v| !v.is_null())
		.and_then(|v| r.object(v, &what, &["grant", "token", "session"], &[], None))
	else {
		return Durations::default();
	};
	Durations {
		grant: r.string(map, "grant", &what, None),
		token: r.string(map, "token", &what, None),
		session: r.string(map, "session", &what, None),
	}
}

/// An access clause schema document v2 does not carry: a warning, as the plain-INFO reader
/// gives for the same clause.
fn unsupported_access_clause(r: &mut Reader, name: &str, clause: &str) {
	r.diagnostics.push(Diagnostic::new(
		Severity::Warning,
		codes::DEFINITION_UNSUPPORTED,
		format!("access {name}"),
		format!("{clause} is not carried by schema document v2"),
	));
}

fn read_access(r: &mut Reader, value: &Value) -> Option<Access> {
	let map = r.object(
		value,
		"access",
		&["name", "kind", "duration", "comment", "authenticate"],
		&["context"],
		None,
	)?;
	let name = map.get("name").and_then(Value::as_str).unwrap_or_default().to_string();
	// Known, and not modelled: the same warning the plain-INFO reader gives.
	if map.contains_key("context") {
		unsupported_access_clause(r, &name, "CONTEXT");
	}
	let kind = map.get("kind").and_then(|k| {
		r.object(
			k,
			"access.kind",
			&["kind", "jwt", "refresh", "signin", "signup", "subject"],
			&[],
			None,
		)
	});
	let mut access = Access {
		name: r.string(map, "name", "access", None).unwrap_or_default(),
		method: AccessMethod::Jwt,
		signup: None,
		signin: None,
		authenticate: r.string(map, "authenticate", "access", None).map(|s| r.statement(s)),
		refresh: None,
		verify: None,
		subject: None,
		durations: read_durations(r, map.get("duration"), "access"),
		comment: r.string(map, "comment", "access", None),
	};
	let Some(kind) = kind else {
		return Some(access);
	};
	let word = r.string(kind, "kind", "access.kind", None).unwrap_or_default().to_ascii_uppercase();
	access.method = match word.as_str() {
		"RECORD" => AccessMethod::Record,
		"BEARER" => AccessMethod::Bearer,
		"JWT" => AccessMethod::Jwt,
		other => {
			r.shape(
				"access.kind.kind",
				&Value::String(other.to_string()),
				"RECORD, JWT or BEARER",
				None,
			);
			AccessMethod::Jwt
		}
	};
	if access.method == AccessMethod::Record {
		access.refresh = Some(r.flag(kind, "refresh", "access.kind", None));
		access.signup = r.string(kind, "signup", "access.kind", None).map(|s| r.statement(s));
		access.signin = r.string(kind, "signin", "access.kind", None).map(|s| r.statement(s));
	}
	if access.method == AccessMethod::Bearer {
		access.subject = r.string(kind, "subject", "access.kind", None).and_then(|s| {
			match s.to_ascii_uppercase().as_str() {
				"RECORD" => Some(BearerSubject::Record),
				"USER" => Some(BearerSubject::User),
				_ => None,
			}
		});
	}
	// A bearer access signs with an engine-internal key: its JWT settings are not schema
	// (plain INFO does not show them either), so `verify` is carried for RECORD and JWT only.
	if let Some(jwt) = kind
		.get("jwt")
		.and_then(|j| r.object(j, "access.kind.jwt", &["issuer", "verify"], &["audience"], None))
	{
		if let Some(issuer) = jwt.get("issuer").filter(|v| !v.is_null()) {
			r.object(issuer, "access.kind.jwt.issuer", &["alg", "key"], &[], None);
		}
		if jwt.get("audience").is_some_and(|v| !v.is_null()) {
			unsupported_access_clause(r, &access.name, "AUDIENCE");
		}
		let verify = jwt
			.get("verify")
			.filter(|v| !v.is_null())
			.and_then(|v| r.object(v, "access.kind.jwt.verify", &["alg", "key", "url"], &[], None))
			.and_then(|v| {
				match (
					r.string(v, "url", "access.kind.jwt.verify", None),
					r.string(v, "alg", "access.kind.jwt.verify", None),
				) {
					(Some(url), _) => Some(Verify::Url(VerifyUrl {
						url,
					})),
					(None, Some(alg)) => Some(Verify::Alg(VerifyAlg {
						alg,
					})),
					(None, None) => None,
				}
			});
		if access.method != AccessMethod::Bearer {
			access.verify = verify;
		}
	}
	Some(access)
}

/// A middleware map (`{ "api::timeout": ["1s"] }`) as name/args pairs. The map's key order is
/// not the declared order, which is why `api-middleware-order` exists.
fn read_middleware(r: &mut Reader, value: Option<&Value>, what: &str) -> Vec<Middleware> {
	let Some(value) = value.filter(|v| !v.is_null()) else {
		return Vec::new();
	};
	let Some(map) = value.as_object() else {
		r.shape(what, value, "an object of middleware", None);
		return Vec::new();
	};
	map.iter()
		.map(|(name, args)| Middleware {
			name: name.clone(),
			args: match args {
				Value::Array(items) => items.iter().map(scalar_or_json).collect(),
				other => vec![scalar_or_json(other)],
			},
		})
		.collect()
}

fn scalar_or_json(value: &Value) -> String {
	match value {
		Value::String(s) => s.clone(),
		other => other.to_string(),
	}
}

fn read_api(r: &mut Reader, value: &Value) -> Option<Api> {
	let map = r.object(value, "api", &["path", "actions", "config", "comment"], &[], None)?;
	let mut actions = Vec::new();
	for a in r.array(map, "actions", "api", None).to_vec() {
		let Some(a) = r.object(&a, "api.action", &["action", "config", "methods"], &[], None)
		else {
			continue;
		};
		let config = a.get("config").and_then(|c| {
			r.object(c, "api.action.config", &["middleware", "permissions"], &[], None)
		});
		let (middleware, permissions) = match config {
			Some(c) => (
				read_middleware(r, c.get("middleware"), "api.action.config.middleware"),
				r.permission(c, "permissions", "api.action.config", None, true),
			),
			None => (Vec::new(), Permission::Bool(true)),
		};
		actions.push(ApiAction {
			methods: r
				.strings(a, "methods", "api.action", None)
				.into_iter()
				.map(|m| m.to_ascii_lowercase())
				.collect(),
			middleware,
			permissions,
			action: r.string(a, "action", "api.action", None).unwrap_or_default(),
		});
	}
	let config = map
		.get("config")
		.and_then(|c| r.object(c, "api.config", &["middleware", "permissions"], &[], None));
	let (middleware, permissions) = match config {
		Some(c) => (
			read_middleware(r, c.get("middleware"), "api.config.middleware"),
			r.permission(c, "permissions", "api.config", None, true),
		),
		None => (Vec::new(), Permission::Bool(true)),
	};
	Some(Api {
		path: r.string(map, "path", "api", None).unwrap_or_default(),
		actions,
		middleware,
		permissions,
		comment: r.string(map, "comment", "api", None),
	})
}

fn read_config(r: &mut Reader, value: &Value) -> Option<Config> {
	let map = r.object(value, "config", &["api", "graphql"], &[], None)?;
	if let Some(g) = map.get("graphql") {
		let g = r.object(g, "config.graphql", &["tables", "functions"], &[], None)?;
		let text = |r: &mut Reader, key: &str| match g.get(key) {
			Some(Value::String(s)) => s.clone(),
			Some(other) => {
				r.shape(&format!("config.graphql.{key}"), other, "a string", None);
				other.to_string()
			}
			None => String::new(),
		};
		return Some(Config::Graphql {
			tables: text(r, "tables"),
			functions: text(r, "functions"),
		});
	}
	let a = map.get("api")?;
	let a = r.object(a, "config.api", &["middleware", "permissions"], &[], None)?;
	Some(Config::Api {
		middleware: read_middleware(r, a.get("middleware"), "config.api.middleware"),
		permissions: r.permission(a, "permissions", "config.api", None, true),
	})
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn adapters_exist_for_3_2_3_3_and_4_0_only() {
		assert_eq!(Adapter::for_engine("3.2.4"), Some(Adapter::Structure32));
		assert_eq!(Adapter::for_engine("3.3.0"), Some(Adapter::Structure33));
		assert_eq!(Adapter::for_engine("3.3.7+build"), Some(Adapter::Structure33));
		assert_eq!(Adapter::for_engine("4.0.0"), Some(Adapter::Structure40));
		assert_eq!(Adapter::for_engine("4.0.2+build"), Some(Adapter::Structure40));
		assert_eq!(Adapter::for_engine("3.4.0"), None);
		assert_eq!(Adapter::for_engine("4.1.0"), None);
		assert_eq!(Adapter::for_engine("2.3.10"), None);
		assert_eq!(Adapter::Structure33.name(), "structure-3.3");
		assert_eq!(Adapter::Structure40.name(), "structure-4.0");
	}

	#[test]
	fn unknown_and_version_gated_keys_are_errors() {
		let db = serde_json::json!({
			"tables": [{
				"name": "t", "id": 1, "drop": false, "schemafull": true,
				"kind": { "kind": "RELATION", "in": ["a"], "out": ["b"], "enforced": true, "lightweight": true },
				"permissions": { "select": true, "create": true, "update": true, "delete": true },
				"surprise": 1,
			}],
		});
		let input = StructureInput {
			db: &db,
			tables: &[],
			db_info: None,
			tables_info: &[],
		};
		let on_33 = read(Adapter::Structure33, &input).diagnostics;
		assert_eq!(on_33.len(), 1, "{on_33:?}");
		assert_eq!(on_33[0].code, codes::STRUCTURE_UNKNOWN_KEY);
		assert_eq!(on_33[0].source, "table.surprise");
		// `lightweight` does not exist on 3.2.
		let on_32 = read(Adapter::Structure32, &input).diagnostics;
		let sources: Vec<&str> = on_32.iter().map(|d| d.source.as_str()).collect();
		assert_eq!(sources, vec!["table.surprise", "table.kind.lightweight"]);
	}

	#[test]
	fn wildcard_shadow_needs_corroboration_from_plain_info() {
		let parent = serde_json::json!({"name": "`after`.links", "kind": "array<object>"});
		let shadow = serde_json::json!({"name": "`after`.links.*", "kind": "object"});
		let explicit = serde_json::json!({
			"name": "`after`.links.*", "kind": "object", "assert": "$value != NONE"
		});
		let plain = serde_json::json!({
			"fields": {
				"after.links.*": "DEFINE FIELD `after`.links.* ON probe TYPE object ASSERT $value != NONE PERMISSIONS FULL"
			}
		});
		let wrong_table = serde_json::json!({
			"fields": {
				"after.links.*": "DEFINE FIELD `after`.links.* ON other TYPE object ASSERT $value != NONE PERMISSIONS FULL"
			}
		});
		let info = serde_json::json!({"fields": [&explicit, &parent, &shadow]});
		let read = |adapter, info: &_, plain| {
			let mut reader = Reader {
				adapter,
				diagnostics: Vec::new(),
			};
			let (fields, _, _) = read_table_info(&mut reader, "probe", info, plain);
			(fields, reader.diagnostics)
		};
		let (fields, diagnostics) = read(Adapter::Structure33, &info, Some(&plain));
		assert!(diagnostics.is_empty(), "{diagnostics:?}");
		assert_eq!(fields.len(), 2);
		assert_eq!(fields[1].assert.as_deref(), Some("$value != NONE"));
		for (adapter, plain) in [
			(Adapter::Structure33, None),
			(Adapter::Structure33, Some(&wrong_table)),
			(Adapter::Structure40, Some(&plain)),
		] {
			let (fields, diagnostics) = read(adapter, &info, plain);
			assert_eq!(fields.len(), 3);
			assert_eq!(diagnostics.len(), 1);
			assert_eq!(diagnostics[0].severity, Severity::Error);
			assert_eq!(diagnostics[0].code, codes::FIELD_PATH_AMBIGUOUS);
			assert_eq!(diagnostics[0].field, Some(field_path("`after`.links.*")));
		}
	}

	#[test]
	fn a_matching_plain_definition_cannot_hide_another_assertion() {
		let info = serde_json::json!({
			"fields": [
				{"name": "`after`.links", "kind": "array<object>"},
				{"name": "`after`.links.*", "kind": "object", "assert": "$value != NONE"},
				{"name": "`after`.links.*", "kind": "object", "assert": "type::is_object($value)"}
			]
		});
		let plain = serde_json::json!({
			"fields": {
				"after.links.*": "DEFINE FIELD `after`.links.* ON probe TYPE object ASSERT type::is_object($value) PERMISSIONS FULL"
			}
		});
		let mut reader = Reader {
			adapter: Adapter::Structure33,
			diagnostics: Vec::new(),
		};
		let (fields, _, _) = read_table_info(&mut reader, "probe", &info, Some(&plain));
		assert_eq!(fields.len(), 3);
		assert_eq!(reader.diagnostics.len(), 1);
		assert_eq!(reader.diagnostics[0].severity, Severity::Error);
		assert_eq!(reader.diagnostics[0].code, codes::FIELD_PATH_AMBIGUOUS);
	}

	/// Both adapters preserve the engine-rendered authentication expression.
	#[test]
	fn access_authenticate_is_preserved() {
		let db = serde_json::json!({
			"accesses": [{
				"authenticate": "{ RETURN $auth }",
				"duration": { "session": "1h", "token": "1h" },
				"kind": { "kind": "RECORD", "signin": "SELECT * FROM user" },
				"name": "acc",
			}],
		});
		let input = StructureInput {
			db: &db,
			tables: &[],
			db_info: None,
			tables_info: &[],
		};
		for adapter in [Adapter::Structure32, Adapter::Structure33] {
			let raw = read(adapter, &input);
			assert!(raw.diagnostics.is_empty(), "{:?}", raw.diagnostics);
			assert_eq!(raw.accesses[0].authenticate.as_deref(), Some("{ RETURN $auth }"));
		}
	}

	/// What 3.3.0 returns for `CONTEXT` and a JWT `AUDIENCE`: keys the 3.3 adapter knows and
	/// reports as warnings. 3.2 has neither clause.
	#[test]
	fn access_context_and_audience_are_known_on_3_3_and_unsupported() {
		let db = serde_json::json!({
			"accesses": [{
				"context": "{ RETURN { tier: 'member' } }",
				"duration": { "grant": "4w2d", "session": "12h", "token": "15m" },
				"kind": {
					"jwt": {
						"audience": ["members"],
						"issuer": { "alg": "HS256", "key": "[REDACTED]" },
						"verify": { "alg": "HS256", "key": "[REDACTED]" },
					},
					"kind": "RECORD",
					"refresh": true,
					"signin": "(SELECT * FROM account WHERE email = $email)",
				},
				"name": "members",
			}],
		});
		let input = StructureInput {
			db: &db,
			tables: &[],
			db_info: None,
			tables_info: &[],
		};
		let on_33 = read(Adapter::Structure33, &input).diagnostics;
		let reasons: Vec<(&str, Severity, &str)> =
			on_33.iter().map(|d| (d.code.as_str(), d.severity, d.reason.as_str())).collect();
		assert_eq!(
			reasons,
			vec![
				(
					codes::DEFINITION_UNSUPPORTED,
					Severity::Warning,
					"CONTEXT is not carried by schema document v2"
				),
				(
					codes::DEFINITION_UNSUPPORTED,
					Severity::Warning,
					"AUDIENCE is not carried by schema document v2"
				),
			]
		);
		let on_32 = read(Adapter::Structure32, &input).diagnostics;
		let unknown: Vec<&str> = on_32
			.iter()
			.filter(|d| d.code == codes::STRUCTURE_UNKNOWN_KEY)
			.map(|d| d.source.as_str())
			.collect();
		assert_eq!(unknown, vec!["access.context", "access.kind.jwt.audience"]);
	}

	/// What 4.0.0 returns for an extension, a type and the database and bucket bookkeeping keys: the 4.0 adapter
	/// reads them (an extension as a module), and the 3.3 adapter does not know them.
	#[test]
	fn four_oh_keys_are_known_on_4_0_and_errors_on_3_3() {
		let db = serde_json::json!({
			"compatibility": 4,
			"buckets": [{
				"backend": "memory", "name": "avatars", "permissions": true,
				"presign_nonce": "01a1a2ca-1aaf-7601-b6c8-1699c87398f6", "readonly": false,
			}],
			"extensions": [{
				"capabilities": { "functions": false, "net": false },
				"comment": "c",
				"digest": "sha256:00",
				"executable": { "bucket": "avatars", "key": "/demo.wasm", "type": "surrealism" },
				"name": "demo",
				"permissions": true,
				"unsigned": true,
			}],
			"types": [{ "kind": "'sad' | 'ok'", "name": "mood", "permissions": true }],
		});
		let input = StructureInput {
			db: &db,
			tables: &[],
			db_info: None,
			tables_info: &[],
		};
		let on_40 = read(Adapter::Structure40, &input);
		assert!(
			on_40.diagnostics.iter().all(|d| d.code == codes::DEFINITION_UNSUPPORTED),
			"{:?}",
			on_40.diagnostics
		);
		let reasons: Vec<&str> = on_40.diagnostics.iter().map(|d| d.reason.as_str()).collect();
		assert_eq!(
			reasons,
			vec![
				"DIGEST is not carried by schema document v2",
				"CAPABILITIES is not carried by schema document v2",
				"INFO FOR DB category `types` is not part of schema document v2",
			]
		);
		assert_eq!(on_40.modules.len(), 1);
		assert_eq!(on_40.modules[0].name, "mod::demo");
		assert_eq!(on_40.modules[0].executable.bucket.as_deref(), Some("avatars"));
		assert_eq!(on_40.buckets.len(), 1);

		let on_33 = read(Adapter::Structure33, &input);
		let unknown: Vec<&str> = on_33
			.diagnostics
			.iter()
			.filter(|d| d.code == codes::STRUCTURE_UNKNOWN_KEY)
			.map(|d| d.source.as_str())
			.collect();
		assert_eq!(
			unknown,
			vec!["db.compatibility", "db.extensions", "db.types", "bucket.presign_nonce"]
		);
	}

	/// One table `reading` whose `id` field is `id`, as `INFO … STRUCTURE` returns it.
	fn id_fields(adapter: Adapter, id: Value) -> (Vec<RawField>, Vec<Diagnostic>) {
		let db = serde_json::json!({
			"tables": [{
				"name": "reading", "drop": false, "schemafull": true, "kind": { "kind": "NORMAL" },
				"permissions": { "select": true, "create": true, "update": true, "delete": true },
			}],
		});
		let table = serde_json::json!({ "fields": [id] });
		let tables = [("reading".to_string(), table)];
		let raw = read(
			adapter,
			&StructureInput {
				db: &db,
				tables: &tables,
				db_info: None,
				tables_info: &[],
			},
		);
		let fields = raw.tables.into_iter().next().expect("the table").fields;
		(fields, raw.diagnostics)
	}

	/// What 4.0.0 returns for an `id` field whose `TYPE` names the parts of the key
	/// (`TYPE [city: string, at: datetime]`): the kind without the names, and `components`.
	#[test]
	fn a_named_record_id_is_read_from_components_on_4_0_and_is_an_error_on_3_3() {
		let id = serde_json::json!({
			"components": [
				{ "kind": "string", "name": "city", "position": 0 },
				{ "kind": "datetime", "name": "at", "position": 1 },
			],
			"kind": "[string, datetime]",
			"name": "id",
			"permissions": { "create": true, "select": true, "update": true },
			"readonly": false,
			"table": "reading",
		});
		let (fields, diagnostics) = id_fields(Adapter::Structure40, id.clone());
		assert!(diagnostics.is_empty(), "{diagnostics:?}");
		assert_eq!(fields.len(), 1);
		assert_eq!(fields[0].kind.as_deref(), Some("[string, datetime]"));
		let component = |name: &str, kind: &str| RawKeyComponent {
			name: name.into(),
			kind: Some(kind.into()),
		};
		assert_eq!(
			fields[0].key_components,
			Some(vec![component("city", "string"), component("at", "datetime")])
		);

		// 3.3 has no such key: the adapter says so instead of dropping it.
		let (_, on_33) = id_fields(Adapter::Structure33, id);
		let unknown: Vec<&str> = on_33
			.iter()
			.filter(|d| d.code == codes::STRUCTURE_UNKNOWN_KEY)
			.map(|d| d.source.as_str())
			.collect();
		assert_eq!(unknown, vec!["field.components"]);

		// A field without the key has no components.
		let (fields, diagnostics) = id_fields(
			Adapter::Structure40,
			serde_json::json!({ "kind": "[string, datetime]", "name": "id" }),
		);
		assert!(diagnostics.is_empty(), "{diagnostics:?}");
		assert_eq!(fields[0].key_components, None);
	}

	/// A `components` list in another shape is an error, never a guess at the names.
	#[test]
	fn components_in_another_shape_are_errors() {
		for (components, sources) in [
			(serde_json::json!("city"), vec!["field.components: \"city\""]),
			(serde_json::json!([]), vec!["field.components: []"]),
			(serde_json::json!(["city"]), vec!["field.components[]: \"city\""]),
			(
				serde_json::json!([{ "kind": "string", "name": "city", "position": 1 }]),
				vec!["field.components[].position: 1"],
			),
			(
				serde_json::json!([{ "kind": "string", "position": 0 }]),
				vec!["field.components[].name: null"],
			),
			(
				serde_json::json!([{ "name": "city", "position": 0, "order": "asc" }]),
				vec!["field.components[].order"],
			),
		] {
			let (_, diagnostics) = id_fields(
				Adapter::Structure40,
				serde_json::json!({ "components": components, "kind": "[string]", "name": "id" }),
			);
			let found: Vec<&str> = diagnostics.iter().map(|d| d.source.as_str()).collect();
			assert_eq!(found, sources, "{components}");
			assert!(diagnostics.iter().all(|d| d.code == codes::STRUCTURE_UNKNOWN_KEY));
			assert!(diagnostics.iter().all(|d| d.severity == Severity::Error));
		}
	}
}
