-- id: dfz-9f360db80c
-- status: #14693
-- difference: only the reference refuses the statement (? order by term out of range - should be between ? and ?)
--   SQLite refuses the statement and Turso runs it:
--     SQL: SELECT 0 ORDER BY 0 AND 0
--     Error: 1st ORDER BY term out of range - should be between 1 and 1
SELECT 0 ORDER BY 0 AND 0;
