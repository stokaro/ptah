package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/mysqlpartition"
	"ptah.run/internal/readscope"
)

// unmodeledPartitionKind is the kind a report names a table's partitioning by
// where the model does not hold its form.
const unmodeledPartitionKind = "table partitioning"

// partitionRow is one row of information_schema.PARTITIONS.
type partitionRow struct {
	table, name, method, expression, description string
	subpartition, comment                        string
}

// readPartitions reads each table's partitioning from
// information_schema.PARTITIONS and records it on the table as the MySQL
// owner's observation, so a comparison sees the partitions and SQL written
// from the read creates them. The schema's coverage claims every table's
// partitioning: a table without the observation is not partitioned.
//
// A form the model does not hold leaves its table without the observation
// and with a coverage claim that the form cannot be represented, so no
// comparison plans a change to it, and the table is named in the report a
// read of the target gives. A read of what this run created names nothing,
// since no source declares such a form. The catalog reports only some of
// those forms -- subpartitions, MariaDB's SYSTEM_TIME partitioning, a
// partition comment -- and reports others as a form the model holds: MariaDB
// gives the DEFAULT partition of a LIST table the bound 0, and no column
// holds KEY ALGORITHM or a partition's MAX_ROWS. So the SHOW CREATE TABLE of
// each partitioned table is read too, through [mysqlpartition.FromCreateTable],
// and a form it refuses is the reason the table names. That is the parser a
// declaration is read with, so the read refuses every form a declaration is
// refused for.
//
// SHOW CREATE TABLE names one table, so it is sent only for a table the run
// keeps ([readscope.Keeps]), as in [Reader.readIndexBlockSizes]; current is
// the database the selectors read an unqualified name in.
func (r *Reader) readPartitions(ctx context.Context, dialect, dbName, current string, schema *catalog.Database) ([]catalog.UnmodeledObject, error) {
	if !readscope.Needs(ctx, readscope.Tables) {
		return nil, nil
	}
	rows, err := r.db.QueryContext(ctx, `SELECT TABLE_NAME, PARTITION_NAME, COALESCE(PARTITION_METHOD, ''),
		COALESCE(PARTITION_EXPRESSION, ''), COALESCE(PARTITION_DESCRIPTION, ''), COALESCE(SUBPARTITION_NAME, ''),
		COALESCE(PARTITION_COMMENT, '')
		FROM information_schema.PARTITIONS
		WHERE `+mysqlname.SameDatabase("TABLE_SCHEMA", "?")+` AND PARTITION_NAME IS NOT NULL
		ORDER BY TABLE_NAME, PARTITION_ORDINAL_POSITION, SUBPARTITION_ORDINAL_POSITION`, mysqlname.BindList(dbName, 1)...)
	if err != nil {
		return nil, fmt.Errorf("failed to read partitions: %w", err)
	}
	byTable, order, err := scanPartitionRows(rows)
	if err != nil {
		return nil, err
	}
	identities := objectidentity.NewBuilder(identifier.ForDialect(dialect))
	printed, err := r.partitionsPrinted(ctx, dialect, dbName, current, schema, order)
	if err != nil {
		return nil, err
	}
	var subjects []schemaext.SubjectCoverage
	var unmodeled []catalog.UnmodeledObject
	for _, name := range order {
		position := tableNamed(schema.Tables, name)
		if position < 0 {
			continue
		}
		table := &schema.Tables[position]
		reason, refused := printed[name]
		var observed *mysqlschema.ObservedPartition
		if !refused {
			var form string
			if observed, form, err = partitioningOf(byTable[name]); err != nil {
				return nil, fmt.Errorf("table %s: %w", name, err)
			}
			reason, refused = form+": "+mysqlpartition.NotModeled, form != ""
		}
		if refused {
			subjects = append(subjects, schemaext.SubjectCoverage{Kind: mysqlschema.PartitionKind,
				Subject: identities.TableParts(table.Schema, table.Name), Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: reason}})
			if !readscope.IsAuthored(ctx) {
				unmodeled = append(unmodeled, catalog.UnmodeledObject{Kind: unmodeledPartitionKind, Name: name, Table: name,
					Reason: reason + ", so no comparison sees the partitions, and SQL written from this read creates the table without them"})
			}
			continue
		}
		if table.Facets, err = mysqlschema.WithObservedPartition(table.Facets, observed); err != nil {
			return nil, fmt.Errorf("table %s: %w", name, err)
		}
	}
	claim, err := mysqlschema.PartitionCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, subjects)
	if err != nil {
		return nil, err
	}
	if schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(claim); err != nil {
		return nil, err
	}
	return unmodeled, nil
}

// partitionsPrinted reads the SHOW CREATE TABLE of each table of names, the
// partitioned tables, that the run keeps, through
// [mysqlpartition.FromCreateTable], and returns the reason each table it
// refuses is named by: the form, or the clause it could not read. QueryRow
// completes before the next query, so a reader using one transaction does not
// hold an open result while asking for another.
func (r *Reader) partitionsPrinted(ctx context.Context, dialect, dbName, current string, schema *catalog.Database, names []string) (map[string]string, error) {
	scope := readscope.Read{Dialect: dialect, Current: current}
	var tables []catalog.Table
	for _, name := range names {
		if position := tableNamed(schema.Tables, name); position >= 0 {
			table := schema.Tables[position]
			tables = append(tables, table)
			scope.Objects = append(scope.Objects, readscope.Object{Kind: readscope.Tables, Schema: cmp.Or(table.Schema, dbName), Name: table.Name})
		}
	}
	kept := readscope.Keeps(ctx, scope)
	refused := make(map[string]string)
	for position, table := range tables {
		if !kept[position] {
			continue
		}
		var name, ddl string
		query := "SHOW CREATE TABLE `" + strings.ReplaceAll(dbName, "`", "``") + "`.`" + strings.ReplaceAll(table.Name, "`", "``") + "`"
		if err := r.db.QueryRowContext(ctx, query).Scan(&name, &ddl); err != nil {
			return nil, fmt.Errorf("table %q: %w", table.Name, err)
		}
		_, _, err := mysqlpartition.FromCreateTable(ddl)
		if err == nil {
			continue
		}
		reason := "the partitioning SHOW CREATE TABLE prints is not read: " + err.Error()
		if form, ok := mysqlpartition.RefusedForm(err); ok {
			reason = form + ": " + mysqlpartition.NotModeled
		}
		refused[table.Name] = reason
	}
	return refused, nil
}

// scanPartitionRows groups the rows by table, keeping the order the tables
// first appear in.
func scanPartitionRows(rows *sql.Rows) (map[string][]partitionRow, []string, error) {
	defer rows.Close()
	byTable := make(map[string][]partitionRow)
	var order []string
	for rows.Next() {
		var row partitionRow
		if err := rows.Scan(&row.table, &row.name, &row.method, &row.expression, &row.description, &row.subpartition, &row.comment); err != nil {
			return nil, nil, fmt.Errorf("failed to read partitions: %w", err)
		}
		if _, seen := byTable[row.table]; !seen {
			order = append(order, row.table)
		}
		byTable[row.table] = append(byTable[row.table], row)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("failed to read partitions: %w", err)
	}
	return byTable, order, nil
}

// tableNamed returns the position of the table named name, -1 for none.
func tableNamed(tables []catalog.Table, name string) int {
	for i, table := range tables {
		if table.Name == name {
			return i
		}
	}
	return -1
}

// partitioningOf builds the observation the rows of one table describe, or
// names the form the model does not hold.
func partitioningOf(rows []partitionRow) (*mysqlschema.ObservedPartition, string, error) {
	var p mysqlschema.Partitioning
	method := strings.ToUpper(strings.TrimSpace(rows[0].method))
	if linear, found := strings.CutPrefix(method, "LINEAR "); found {
		p.Linear, method = true, linear
	}
	columns := false
	if base, found := strings.CutSuffix(method, " COLUMNS"); found {
		method, columns = base, true
	}
	switch method {
	case mysqlschema.PartitionRange, mysqlschema.PartitionList, mysqlschema.PartitionHash:
	case mysqlschema.PartitionKey:
		columns = true
	default:
		return nil, "PARTITION BY " + method, nil
	}
	p.Method = method
	if columns {
		read, err := mysqlpartition.Columns(rows[0].expression)
		if err != nil {
			return nil, "", err
		}
		p.Columns = read
	} else {
		p.Expr = rows[0].expression
	}
	ranged := method == mysqlschema.PartitionRange || method == mysqlschema.PartitionList
	for _, row := range rows {
		switch {
		case row.subpartition != "":
			return nil, "SUBPARTITION BY", nil
		case row.comment != "":
			return nil, "partition option COMMENT on partition " + row.name, nil
		}
		definition := mysqlschema.PartitionDefinition{Name: row.name}
		if ranged {
			definition.Values = row.description
		}
		p.Partitions = append(p.Partitions, definition)
	}
	if !ranged {
		normalized := mysqlpartition.Comparable(p)
		if normalized.Count > 0 {
			p.Count, p.Partitions = normalized.Count, nil
		}
	}
	observed := mysqlschema.ObservedPartition(p)
	return &observed, "", nil
}
