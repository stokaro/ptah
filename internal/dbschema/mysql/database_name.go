package mysql

// scopedDatabase is the database a cleanup or a scope read names: the bound
// schema, or the session's DATABASE() when the bound value is empty.
const scopedDatabase = "COALESCE(NULLIF(?, ''), DATABASE())"
