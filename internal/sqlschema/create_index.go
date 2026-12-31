package sqlschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
)

// appendIndex records the index a CREATE INDEX declares, on the relation the
// statement names as the server resolves it: a table or a materialized view of
// the schema the name spells, the default one when the name is bare; see
// [indexHolder]. Measured on PostgreSQL 18.6, `CREATE INDEX mv_a ON mv (a)`
// beside a table s2.mv and a materialized view mv indexes the view.
//
// The index records the name the reader stores for that relation. Left as
// written, a bare name is matched by its name alone when the read is
// finalized, so it reaches a table of that name in any schema, and the index
// above lands on s2.mv.
//
// A name its schema does not hold is refused when another schema holds it,
// since that relation is the one the match by name would take. PostgreSQL
// 18.6 answers `relation "t" does not exist` to `CREATE INDEX t_a ON t (a)`
// beside only s2.t. A name no schema of the document holds is kept as
// written: the table may come from another source of the load.
//
// A name a plain view holds is refused unless the view carries the attribute
// the dialect's descriptor says lets its server index a view
// ([descriptor.Statements.ViewIndexAttribute]). Only SQL Server indexes one:
// measured on SQL Server 2025 (17.0.5065.9), `CREATE UNIQUE CLUSTERED INDEX i
// ON dbo.v (a)` indexes a view created WITH SCHEMABINDING and answers Msg 1939
// for one created without it. The other servers refuse the statement, measured with
// `CREATE INDEX i ON v (a)` after `CREATE VIEW v AS SELECT a FROM t`: SQLite
// 3.54 answers "views may not be indexed", PostgreSQL 18.7 "cannot create
// index on relation", MySQL 26.10 and MariaDB 12.3.4 ERROR 1347 "is not BASE
// TABLE", ClickHouse 26.11 "not supported by storage View", CockroachDB v26.4
// "is not a table or materialized view", and Oracle Free 23.26 ORA-01702. A
// dialect no descriptor describes takes the zero answer, the refusal, which
// cannot accept what its server refuses. Read as an index of the table the
// name does not hold, the file plans an index the server refuses at apply
// time, after it created the view.
func appendIndex(database *schemamodel.Database, document *Document, node *ast.IndexNode, sourcePlatform string) error {
	index := ToIndex(node, sourcePlatform)
	databases := declaringDatabases(database, document.base)
	var holder indexRelation
	found := false
	if table := document.exactTable(database, normalizeSQLTableReference("", index.TableName)); table != nil {
		holder, found = indexRelation{qualified: table.QualifiedName(), schema: table.Schema, table: table}, true
	} else {
		holder, found = indexHolder(databases, index, sourcePlatform)
	}
	if found {
		index.TableName = holder.qualified
		if holder.table != nil {
			statement := "CREATE UNIQUE INDEX " + node.Name + " ON " + node.Table
			columns := document.keyColumns(database, *holder.table)
			if err := resolveIndexColumns(statement, sourcePlatform, &index, columns); err != nil {
				return err
			}
		}
	} else if other, held := relationElsewhere(databases, index.TableName, sourcePlatform); held {
		return undeclared(fmt.Errorf("%w: CREATE INDEX %s ON %s names a relation its schema does not declare; %s is in another schema",
			ErrUnmodeledStatement, node.Name, node.Table, other))
	} else if err := refuseViewIndex(databases, node, index.TableName, sourcePlatform); err != nil {
		return err
	}
	if document.checkCrossFile && !factsOf(sourcePlatform).tableNamespace.Indexes && !cutsNames(sourcePlatform) &&
		index.Name != "" && document.base != nil {
		key := TableMemberKey(sourcePlatform, catalog.NameFoldingUnknown)
		name := key(schemaQualified(index.TableName, index.Name))
		for _, existing := range document.base.Indexes {
			if key(schemaQualified(existing.TableName, existing.Name)) != name {
				continue
			}
			if node.IfNotExists {
				return nil
			}
			return fmt.Errorf("%w: index %q on table %q already exists", ErrNameInUse, index.Name, index.TableName)
		}
	}
	if holder.table != nil {
		document.releaseKeyIndexes(databases, holder, index, sourcePlatform)
	}
	database.Indexes = append(database.Indexes, index)
	if node.Only {
		document.noteOnlyIndex(index, node, databases)
	}
	return nil
}

// refuseViewIndex refuses node, a CREATE INDEX on table, where a plain view
// declared in databases holds table, in the schema the name spells, the default
// one when the name is bare, by the rule [indexHolder] finds a materialized view
// by, and the view does not carry the attribute that lets the server index it.
func refuseViewIndex(databases []*schemamodel.Database, node *ast.IndexNode, table, sourcePlatform string) error {
	var views []*schemamodel.View
	var names []string
	for _, database := range databases {
		for i := range database.Views {
			views = append(views, &database.Views[i])
			names = append(names, unqualified(database.Views[i].Name, sourcePlatform))
		}
	}
	at := resolveDeclaredName(sourcePlatform, unqualified(normalizeSQLTableReference("", table), sourcePlatform), names)
	if at < 0 {
		return nil
	}
	attribute := factsOf(sourcePlatform).statements.ViewIndexAttribute
	switch {
	case attribute == "":
		return fmt.Errorf("CREATE INDEX %s ON %s: %s is a view, and the server indexes no view", node.Name, node.Table, node.Table)
	case !slices.ContainsFunc(views[at].Attributes, func(held string) bool { return strings.EqualFold(held, attribute) }):
		return fmt.Errorf("CREATE INDEX %s ON %s: %s is a view without %s, and the server indexes only a view with it",
			node.Name, node.Table, node.Table, attribute)
	default:
		return nil
	}
}
