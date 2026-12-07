-- Typegen golden corpus, module 32: record ids whose parts are named (SurrealDB 4.0).
-- 3.x rejects a name inside a tuple kind at parse time, so the module is gated.
--
-- `DEFINE FIELD id` may name the parts of a tuple key. `INFO … STRUCTURE` then writes the
-- kind without the names and lists them under `components`, and each name is a derived,
-- read-only field of the table's rows: `SELECT *` returns it, a write may not change it,
-- and it may not also be defined as a stored field.

-- Two parts.
DEFINE TABLE reading SCHEMAFULL;
DEFINE FIELD id ON reading TYPE [city: string, at: datetime];
DEFINE FIELD celsius ON reading TYPE float;

-- Three parts, of the other kinds.
DEFINE TABLE sample SCHEMAFULL;
DEFINE FIELD id ON sample TYPE [device: uuid, channel: int, at: datetime];
DEFINE FIELD level ON sample TYPE option<float>;

-- A relation table refuses named parts; its tuple key stays unnamed.
DEFINE TABLE drawn_from TYPE RELATION IN reading OUT sample SCHEMAFULL;
DEFINE FIELD id ON drawn_from TYPE [uuid, uuid];
