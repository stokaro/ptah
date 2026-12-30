package builtindialects

// The parser and grant comparison must recognize the same compound names.
// A group covers its members at the same or a narrower scope.
var clickHousePrivileges = []struct{ name, parent string }{
	{"ACCESS MANAGEMENT", ""},
	{"ALTER ADD COLUMN", "ALTER COLUMN"},
	{"ALTER ADD CONSTRAINT", "ALTER CONSTRAINT"},
	{"ALTER ADD INDEX", "ALTER INDEX"},
	{"ALTER ADD PROJECTION", "ALTER PROJECTION"},
	{"ALTER CLEAR COLUMN", "ALTER COLUMN"},
	{"ALTER CLEAR INDEX", "ALTER INDEX"},
	{"ALTER CLEAR PROJECTION", "ALTER PROJECTION"},
	{"ALTER COLUMN", "ALTER TABLE"},
	{"ALTER COMMENT COLUMN", "ALTER COLUMN"},
	{"ALTER CONSTRAINT", "ALTER TABLE"},
	{"ALTER DELETE", "ALTER TABLE"},
	{"ALTER DROP COLUMN", "ALTER COLUMN"},
	{"ALTER DROP CONSTRAINT", "ALTER CONSTRAINT"},
	{"ALTER DROP INDEX", "ALTER INDEX"},
	{"ALTER DROP PROJECTION", "ALTER PROJECTION"},
	{"ALTER INDEX", "ALTER TABLE"},
	{"ALTER MATERIALIZE COLUMN", "ALTER COLUMN"},
	{"ALTER MATERIALIZE INDEX", "ALTER INDEX"},
	{"ALTER MATERIALIZE PROJECTION", "ALTER PROJECTION"},
	{"ALTER MODIFY COLUMN", "ALTER COLUMN"},
	{"ALTER PARTITION", "ALTER TABLE"},
	{"ALTER PROJECTION", "ALTER TABLE"},
	{"ALTER RENAME COLUMN", "ALTER COLUMN"},
	{"ALTER SETTINGS", "ALTER TABLE"},
	{"ALTER STATISTICS", "ALTER TABLE"},
	{"ALTER TABLE", "ALTER"},
	{"ALTER TTL", "ALTER TABLE"},
	{"ALTER UPDATE", "ALTER TABLE"},
	{"ALTER VIEW", "ALTER"},
	{"ALTER VIEW MODIFY QUERY", "ALTER VIEW"},
	{"ALTER VIEW REFRESH", "ALTER VIEW"},
	{"CREATE DATABASE", "CREATE"},
	{"CREATE DICTIONARY", "CREATE"},
	{"CREATE ROLE", "ACCESS MANAGEMENT"},
	{"CREATE TABLE", "CREATE"},
	{"CREATE VIEW", "CREATE"},
	{"DROP DATABASE", "DROP"},
	{"DROP DICTIONARY", "DROP"},
	{"DROP ROLE", "ACCESS MANAGEMENT"},
	{"DROP TABLE", "DROP"},
	{"DROP VIEW", "DROP"},
	{"SHOW ACCESS", "SHOW"},
	{"SHOW COLUMNS", "SHOW"},
	{"SHOW DATABASES", "SHOW"},
	{"SHOW DICTIONARIES", "SHOW"},
	{"SHOW FILESYSTEM CACHES", "SHOW"},
	{"SHOW ROW POLICIES", "SHOW ACCESS"},
	{"SHOW TABLES", "SHOW"},
	{"SYSTEM DISTRIBUTED SENDS", "SYSTEM SENDS"},
	{"SYSTEM FLUSH", "SYSTEM"},
	{"SYSTEM FLUSH DISTRIBUTED", "SYSTEM FLUSH"},
	{"SYSTEM FLUSH LOGS", "SYSTEM FLUSH"},
	{"SYSTEM REPLICATED SENDS", "SYSTEM SENDS"},
	{"SYSTEM SENDS", "SYSTEM"},
}

// ClickHousePrivilegeParent returns the group that includes a privilege,
// or the empty string at the root.
func ClickHousePrivilegeParent(name string) string {
	for _, privilege := range clickHousePrivileges {
		if privilege.name == name {
			return privilege.parent
		}
	}
	return ""
}

func clickHouseMultiWordPrivileges() []string {
	names := make([]string, len(clickHousePrivileges))
	for i, privilege := range clickHousePrivileges {
		names[i] = privilege.name
	}
	return names
}
