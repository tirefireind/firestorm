-- Checks that hold for any Firestorm database, whichever store owns it.
-- Read the schema cookie without walking any table or index.
-- name: schema-version?
SELECT schema_version FROM pragma_schema_version;

-- name: quick-check?
SELECT quick_check FROM pragma_quick_check;
