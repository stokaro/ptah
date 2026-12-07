package sqlschema

import (
	"strings"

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
// ([descriptor.Identifiers.Triggers]): the tables' namespace on SQL Server,
// one namespace per schema on SQLite, MySQL, MariaDB and Oracle, and one per
// table on the PostgreSQL family. Measured with a trigger h on t and then a
// trigger h on u in one session: sqlite3 3.54.0 answers "trigger h already
// exists", MySQL 26.10 and MariaDB 12.3 Error 1359, Oracle Free 23.26
// ORA-04081 and SQL Server 2025 Msg 2714, and PostgreSQL 18.7, CockroachDB
// v26.4.2 and YugabyteDB 2026.1.2 create both. Without the namespace the read
// held both triggers, and the plan failed on the second CREATE TRIGGER.
//
// A guard decides by the table the trigger of the name is on. CREATE OR
// REPLACE replaces a trigger on its own table and is refused over one on
// another table: MariaDB 12.3 answers Error 1360, Oracle ORA-04095, and SQL
// Server's CREATE OR ALTER Msg 2110. IF NOT EXISTS skips the statement over a
// trigger of the name, which sqlite3 3.54.0 and MariaDB 12.3 do whichever
// table it is on, and MySQL 26.10 only on its own table
// ([descriptor.TriggerNames.GuardsOwnTable]), answering Error 4100 over
// another.
func (s *storedNames) trigger(node *ast.CreateTriggerNode) error {
	facts := factsOf(s.sourcePlatform)
	table := s.relation(node.Table)
	var space, owner string
	switch {
	case facts.tableNamespace.Triggers:
		space, owner = relationSpace, table.schema
	case facts.triggerNames.Namespace == "schema":
		space, owner = triggerSchemaSpace, table.schema
	case facts.triggerNames.Namespace == "table":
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
	return facts.triggerNames.Namespace != "" || facts.tableNamespace.Triggers
}
