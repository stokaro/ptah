package sqlschema

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/identifier"
)

// triggerKind is the kind a trigger's name is recorded under.
const triggerKind = "trigger"

// triggerSchemaSpace holds the triggers of a schema, on a server that keeps
// trigger names unique per schema rather than per table
// ([descriptor.TriggerNames.Namespace]).
const triggerSchemaSpace = "trigger schema"

// trigger records the name of the trigger node creates in the namespace the
// server keeps it in, which the descriptor states
// ([descriptor.Identifiers.Triggers]): one namespace per schema on SQLite,
// MySQL, MariaDB and Oracle, and one per table on the PostgreSQL family.
// Measured with a trigger h on t and then a trigger h on u in one session:
// sqlite3 3.54.0 answers "trigger h already exists", MySQL 26.10 and MariaDB
// 12.3 Error 1359 and Oracle Free 23.26 ORA-04081, and PostgreSQL 18.7,
// CockroachDB v26.4.2 and YugabyteDB 2026.1.2 create both. Without the
// namespace the read held both triggers, and the plan failed on the second
// CREATE TRIGGER. SQL Server keeps triggers with its tables, views and
// routines, which [descriptor.Comparison.SharedObjectNamespace] states and a
// plan refuses, so its descriptor states no trigger namespace here.
//
// A guard decides by the table the trigger of the name is on. CREATE OR
// REPLACE replaces a trigger on its own table and is refused over one on
// another table: MariaDB 12.3 answers Error 1360 and Oracle ORA-04095. IF NOT
// EXISTS skips the statement over a trigger of the name, which sqlite3 3.54.0
// and MariaDB 12.3 do whichever table it is on, and MySQL 26.10 only on its
// own table ([descriptor.TriggerNames.GuardsOwnTable]), answering Error 4100
// over another.
func (s *storedNames) trigger(node *ast.CreateTriggerNode) error {
	// A status-only node sets the status of a trigger declared before it and
	// creates no name.
	if node.StatusOnly {
		return nil
	}
	facts := factsOf(s.sourcePlatform)
	table := s.relation(node.Table)
	var space, owner string
	switch facts.triggerNames.Namespace {
	case "schema":
		space, owner = triggerSchemaSpace, table.schema
	case "table":
		space, owner = triggerSpace, table.tableKey()
	default:
		return nil
	}
	rule := refuseExisting
	written := foldedIdentifierPart(s.sourcePlatform, strings.TrimSpace(node.Name))
	if previous, found := s.spaces[spaceKey(space, owner)][s.keyIn(space, written)]; found && previous.kind == triggerKind {
		ownTable := previous.table == table.tableKey()
		switch {
		case node.Replace && ownTable:
			rule = skipExisting
		case node.IfNotExists && (ownTable || !facts.triggerNames.GuardsOwnTable):
			rule = skipExisting
		}
	}
	existed, err := s.declareOwned(space, owner, triggerKind, node.Name, rule, ownership{table: table.tableKey()})
	if node.IfNotExists {
		return s.skipIfExisted(node, rule)(existed, err)
	}
	return err
}

// keyIn is the key a name written in space is held under: a trigger's by the
// server's comparison of trigger names where the descriptor states one
// ([descriptor.TriggerNames.Comparison]), as MySQL 26.10 compares a trigger H
// with a trigger h where it keeps a table T apart from a table t, and any
// other name by [storedNames.nameKey].
func (s *storedNames) keyIn(space, written string) string {
	comparison := factsOf(s.sourcePlatform).triggerNames.Comparison
	if comparison == "" || (space != triggerSchemaSpace && space != triggerSpace) {
		return s.nameKey(written)
	}
	return identifier.Comparison(comparison).IdentityKey(storedIdentifier(s.sourcePlatform, written))
}

// followsTriggers reports whether the source dialect's descriptor states
// where its server keeps trigger names ([descriptor.Identifiers.Triggers]).
func followsTriggers(sourcePlatform string) bool {
	facts := factsOf(sourcePlatform)
	return facts.triggerNames.Namespace != ""
}

// TriggerKey returns the key under which the server of dialect takes two
// triggers for one, for a trigger's name qualified by its table, as
// `<table>.<name>` or `<schema>.<table>.<name>`. The trigger's own name is
// keyed as the server compares trigger names
// ([descriptor.TriggerNames.Comparison]), and qualified by its table where the
// server keeps one namespace per table, by its table's schema where it keeps
// one per schema ([descriptor.TriggerNames.Namespace]). The read of a single
// document follows trigger names under the same key ([storedNames.trigger]).
//
// Measured with a trigger h on t and a trigger h on u: sqlite3 3.54.0, MySQL
// 26.10 and MariaDB 12.3 refuse the second, and PostgreSQL 18.7 creates both.
// MySQL refuses a trigger G beside a trigger g, and MariaDB under
// lower_case_table_names 0 creates both, as it creates a table T beside a
// table t. folding is how a connection read the server's comparison of table
// names, the zero value where none answered. A name of one part is the
// trigger's own name.
func TriggerKey(dialect string, folding catalog.NameFolding) func(string) string {
	names := newStoredNames(dialect, folding)
	table := NameKey(dialect, folding)
	perSchema := factsOf(dialect).triggerNames.Namespace == "schema"
	return func(name string) string {
		parts := splitSQLIdentifier(name)
		last := len(parts) - 1
		member := names.keyIn(triggerSpace, parts[last])
		owner := parts[:last]
		if perSchema && len(owner) > 0 {
			owner = owner[:len(owner)-1]
		}
		if len(owner) == 0 {
			return member
		}
		return table(strings.Join(owner, ".")) + "." + member
	}
}
