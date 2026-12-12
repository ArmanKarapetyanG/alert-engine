-- json keeps a condition as the client wrote it; jsonb reordered its keys in GET /rules.
ALTER TABLE rules ALTER COLUMN condition TYPE JSON USING condition::json;
