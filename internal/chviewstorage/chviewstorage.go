// Package chviewstorage names what ClickHouse keeps the rows of a materialized
// view in: the query setting that makes the server write the UUID of a view's
// storage into the view's stored statement, and the table a refresh of the view
// writes for a moment ([ReplacePrefix]).
//
// The schema reader and the cleanup in internal/dbschema/clickhouse read view
// storage under it, and the dev replay's session check in
// internal/devclean/clickhousereplay proves, before a run creates anything,
// that the dev session may set it. The two read one clause: a session that
// refuses it leaves the cleanup unable to tell which table holds a view's
// rows, so the cleanup after the run refuses and leaves what the run created.
package chviewstorage

// UUIDSetting is the setting that makes the server write `TO INNER UUID
// '<uuid>'` into the stored statement of a materialized view that owns
// storage in a database that gives tables a UUID.
const UUIDSetting = "show_table_uuid_in_table_create_query_if_not_nil"

// Settings is the SETTINGS clause that ends a read of view storage. A session
// at readonly = 1 refuses it with code 164, and one whose settings profile
// constrains the setting with READONLY or CONST refuses it with code 452.
const Settings = "SETTINGS " + UUIDSetting + " = 1"
