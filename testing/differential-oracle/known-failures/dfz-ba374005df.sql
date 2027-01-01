-- id: dfz-ba374005df
-- status: #4860
-- difference: rows differ (blob where the reference has text)
--   Row set mismatch:
--     SQL: SELECT X'' || X''
--   only in Turso: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [blob(x'')]
--   only in SQLite: 1 row occurrence(s) across 1 distinct row(s)
--     1 × [text("")]
SELECT X'' || X'';
