package mysql

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/tableref"
)

// refuseDropsUnderForeignKeysFromOutside refuses, on SQL Server, a plan that
// drops a table, or the primary key, unique constraint or unique index, that
// a foreign key in a schema the read left out references
// ([catalog.RemovalBlockerForeignKey]). The plan never sees that key, so it
// cannot drop it first and add it back, as it does for a key the read
// covers, and the server refuses the drop after the plan has started:
// measured on SQL Server 2025, a primary key of dbo.u that moves from id to k
// under the foreign key s2.fk_s2 fails with error 3725, and DROP TABLE dbo.u
// with error 3726 (stokaro/ptah#7409). The remedy reads that schema too.
//
// A key is matched by the name of the key or unique index the foreign key
// binds to ([catalog.RemovalBlocker.Key]), which SQL Server gives the index
// that backs a primary key or unique constraint too. Another key over the
// same columns may go.
func (p *Planner) refuseDropsUnderForeignKeysFromOutside(diff *difftypes.SchemaDiff) error {
	if diff == nil || p.targetDialect() != platform.SQLServer {
		return nil
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	blockerOf := func(table, key string) (catalog.RemovalBlocker, bool) {
		tableKey := semantics.QualifiedTableIdentityKey(table)
		indexKey := semantics.IndexIdentityKey(key)
		for _, blocker := range diff.CurrentRemovalBlockers {
			if blocker.Kind == catalog.RemovalBlockerForeignKey &&
				semantics.QualifiedTableIdentityKey(tableref.Canonical(blocker.Schema, blocker.Table)) == tableKey &&
				(key == "" || semantics.IndexIdentityKey(blocker.Key) == indexKey) {
				return blocker, true
			}
		}
		return catalog.RemovalBlocker{}, false
	}
	for _, table := range diff.TablesRemoved {
		if blocker, found := blockerOf(table.Name, ""); found {
			return foreignKeyFromOutsideError("table", table.Name, table.Name, blocker)
		}
	}
	for _, removed := range diff.ConstraintsRemoved {
		kind := strings.ToUpper(strings.TrimSpace(removed.Type))
		if kind != "PRIMARY KEY" && kind != "UNIQUE" {
			continue
		}
		if blocker, found := blockerOf(removed.TableName, removed.Name); found {
			return foreignKeyFromOutsideError(strings.ToLower(kind)+" constraint", removed.Name, removed.TableName, blocker)
		}
	}
	for _, removed := range diff.IndexesRemoved {
		if blocker, found := blockerOf(removed.TableName, removed.Name); found {
			return foreignKeyFromOutsideError("unique index", removed.Name, removed.TableName, blocker)
		}
	}
	return nil
}

// foreignKeyFromOutsideError names the object the plan drops, the foreign key
// that references it and the schema that key lives in, and the remedy.
func foreignKeyFromOutsideError(kind, name, table string, blocker catalog.RemovalBlocker) error {
	keySchema := blocker.Name
	if ref, ok := tableref.Parse(blocker.Name); ok {
		keySchema = ref.Schema
	}
	subject := fmt.Sprintf("%s %q of table %q", kind, name, table)
	if kind == "table" {
		subject = fmt.Sprintf("table %q", table)
	}
	return fmt.Errorf(
		"%w: the plan drops %s, which foreign key %q references from schema %q, a schema this run does not read; "+
			"SQL Server refuses that drop while the foreign key stands, and a plan that does not read the foreign key "+
			"cannot drop it first and add it back; add schema %q to the schemas the run reads with --schemas (--schema in ptah-compat)",
		ptaherr.ErrInvalidSchemaDiff, subject, blocker.Name, keySchema, keySchema,
	)
}
