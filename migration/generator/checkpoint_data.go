package generator

import (
	"cmp"
	"context"
	"fmt"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/dataext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/autoincrement"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/dataorder"
	"ptah.run/internal/readscope"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/datadiff"
)

// BootstrapDataMarker introduces the statements a checkpoint carries for a
// reference table.
//
// A checkpoint that bootstraps data says so in its own bytes: an operator
// reading the file, and a reader deciding whether a fresh database will hold
// the rows its later migrations read, both need to see it without running
// anything.
const BootstrapDataMarker = "-- ptah:checkpoint-data"

// renderBootstrapData renders the rows of the named reference tables as they
// stand in the shadow database after the replay.
//
// The rows come from the shadow database rather than from a schema declaration,
// and that is the whole point: the replay has taken the database to the
// checkpoint's own version, so the rows there are the rows this history
// produces at this version. A generator that read today's declarations would
// bootstrap a database that no migration after the checkpoint was written
// against.
//
// Statement order is deterministic. [dbschema.ReadTableRows] applies no ORDER
// BY, and a checkpoint whose bytes depend on what the database felt like
// returning is one whose checksum nobody can reproduce.
func renderBootstrapData(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	runtime dataext.Runtime,
	shadow *catalog.Database,
	schema *schemamodel.Database,
	tables []string,
) (string, error) {
	if len(tables) == 0 {
		return "", nil
	}
	services, err := runtime.DataServices(conn.Info().Dialect)
	if err != nil {
		return "", fmt.Errorf("checkpoint generation failed: select the data services: %w", err)
	}
	if described, _ := platform.Lookup(conn.Info().Dialect); described.ManagedData.TypedRows && services.Rows == nil {
		return "", fmt.Errorf("checkpoint generation failed: %s types its rows through its owner's row service, "+
			"and the runtime registered none", described.Name)
	}
	carried := make([]bootstrapTable, 0, len(tables))
	for _, name := range tables {
		tableSchema, table := splitTableName(name)
		shape, err := bootstrapColumns(conn.Info().Dialect, schema, conn.Info().Schema, tableSchema, table)
		if err != nil {
			return "", err
		}
		carried = append(carried, bootstrapTable{name: name, schema: tableSchema, table: table, shape: shape})
	}
	carried, err = orderBootstrapTables(shadow, conn.Info().Schema, carried)
	if err != nil {
		return "", err
	}
	shared, err := sharedSequenceSeeds(conn.Info().Dialect, shadow, conn.Info().Schema, carried)
	if err != nil {
		return "", err
	}
	var rendered strings.Builder
	for _, table := range carried {
		statements, err := renderBootstrapTable(ctx, conn, services, table)
		if err != nil {
			return "", err
		}
		rendered.WriteString(statements)
	}
	rendered.WriteString(shared)
	return rendered.String(), nil
}

// bootstrapTable is a table whose rows a checkpoint carries: its name as the
// caller wrote it, that name split, and what is read from it.
type bootstrapTable struct {
	name, schema, table string
	shape               bootstrapShape
	self, omitted       []catalog.Constraint
}

func renderBootstrapTable(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	services dataext.Services,
	carried bootstrapTable,
) (string, error) {
	name, tableSchema, table, shape := carried.name, carried.schema, carried.table, carried.shape
	dialect := conn.Info().Dialect
	columns, keys := shape.columns, shape.keys
	rows, err := dbschema.ReadKeyedTableRows(ctx, conn, tableSchema, table, columns, keys)
	if err != nil {
		return "", fmt.Errorf("checkpoint generation failed: read bootstrap rows for %s: %w", name, err)
	}
	columnTypes, rows, err := bootstrapColumnTypes(ctx, conn, services.Rows, tableSchema, table, rows)
	if err != nil {
		return "", fmt.Errorf("checkpoint generation failed: read bootstrap rows for %s: %w", name, err)
	}
	for _, fk := range carried.omitted {
		needed, err := dataorder.HasReference(rows, fk)
		if err != nil {
			return "", fmt.Errorf("checkpoint generation failed: check bootstrap rows for %s: %w", name, err)
		}
		if needed {
			parent := fk.QualifiedForeignTableName()
			if fk.ForeignSchema == conn.Info().Schema {
				parent = *fk.ForeignTable
			}
			return "", fmt.Errorf("checkpoint generation failed: bootstrap table %s needs parent rows for foreign key %s, add --data-table %s", name, fk.Name, parent)
		}
	}
	sortBootstrapRows(rows, columns)
	rows, err = dataorder.ReferencedRows(rows, carried.self)
	if err != nil {
		return "", fmt.Errorf("checkpoint generation failed: order bootstrap rows for %s: %w", name, err)
	}
	// The rows are read through the shadow's session and run later, by a
	// session nobody knows yet, so they are written for the default sql_mode;
	// see [backslashmode.ForLater].
	up, _, err := datadiff.RenderContext(ctx, &datadiff.DataDiff{
		Schema:      tableSchema,
		Table:       table,
		Keys:        keys,
		ColumnTypes: columnTypes,
		Inserts:     rows,
	}, conn.Info().Dialect, services, backslashmode.ForLater(conn.Info().Capabilities))
	if err != nil {
		return "", fmt.Errorf("checkpoint generation failed: render bootstrap rows for %s: %w", name, err)
	}
	header := fmt.Sprintf("%s %s rows=%d\n", BootstrapDataMarker, name, len(rows))
	if up == "" {
		return header, nil
	}
	return header + up + sequenceSeeds(dialect, tableSchema, table, shape.counters), nil
}

// sequenceSeeds renders the statements that move the sequences of counters,
// the table's columns whose values a sequence gives, past the values the
// checkpoint's rows carry (descriptor.ManagedData.SequenceSeed). The rows are
// inserted with their values, which leaves each sequence where it starts, and
// the next row that takes a value from it collides with one of them: measured
// on PostgreSQL 18, `INSERT INTO t1 (v) VALUES ('c')` after a checkpoint
// carried two rows of a serial column fails on the primary key, (id)=(1). An
// engine whose counter moves on an explicit value writes no statement. A
// sequence other carried columns draw from too is moved again, past the
// values of all of them, by [sharedSequenceSeeds].
func sequenceSeeds(dialect, tableSchema, table string, counters []sequenceCounter) string {
	described, _ := platform.Lookup(dialect)
	template := described.ManagedData.SequenceSeed
	if template == "" {
		return ""
	}
	qualified := sqlident.QualifiedIdent(dialect, tableSchema, table)
	var seeds strings.Builder
	for _, counter := range counters {
		aggregate, comparison := counter.direction()
		seeds.WriteString(strings.NewReplacer(
			descriptor.SeedTableText, strings.ReplaceAll(qualified, "'", "''"),
			descriptor.SeedTable, qualified,
			descriptor.SeedColumnText, strings.ReplaceAll(counter.column, "'", "''"),
			descriptor.SeedColumn, sqlident.Ident(dialect, counter.column),
			descriptor.SeedStart, strconv.FormatInt(counter.start, 10),
			descriptor.SeedAggregate, aggregate,
			descriptor.SeedComparison, comparison,
		).Replace(template))
		seeds.WriteString(";\n")
	}
	return seeds.String()
}

// sequenceCounter is a column whose values a sequence gives, the first value
// the sequence gives, and whether it counts down.
type sequenceCounter struct {
	column     string
	start      int64
	descending bool
}

// direction is the aggregate that reads the value of sc's sequence
// furthest along, and the comparison that holds between that value and the
// first one once the sequence has passed it (descriptor.SeedAggregate,
// descriptor.SeedComparison).
func (sc sequenceCounter) direction() (aggregate, comparison string) {
	if sc.descending {
		return "min", "<="
	}
	return "max", ">="
}

// counterOf answers the sequence counter field is: a serial type, or a column
// that reads back auto-increment or as an identity. An identity whose
// increment is negative counts down from its start, so its seed reads the
// smallest value rather than the largest. ok is false for a column no
// sequence gives values to.
func counterOf(field schemamodel.Field) (counter sequenceCounter, ok bool, err error) {
	if !autoincrement.Declared(field) && !autoincrement.SerialType(field.Type) {
		return sequenceCounter{}, false, nil
	}
	descending := strings.HasPrefix(strings.TrimSpace(field.IdentityIncrement), "-")
	start := int64(1)
	if written := strings.TrimSpace(field.IdentityStart); written != "" {
		parsed, err := strconv.ParseInt(written, 10, 64)
		if err != nil {
			return sequenceCounter{}, false, fmt.Errorf("identity of column %s starts at %q, which is not an integer", field.Name, written)
		}
		start = parsed
	}
	return sequenceCounter{column: field.Name, start: start, descending: descending}, true, nil
}

// bootstrapColumnTypes answers, on an engine whose descriptor asks for typed
// rows (descriptor.ManagedData.TypedRows), or on an engine with no descriptor
// whose provider types rows (dataext.Rows), the type of each column of the
// table as the shadow database holds it, and the rows in the form the owner's
// row service gives them; every other engine renders a value from its Go value
// alone, and gets rows back as they are. renderBootstrapData has refused a
// described engine that asks for typed rows when its runtime registered no
// row service, so typer is set there.
//
// YQL types every literal, so on YDB a statement that inserts a row writes each
// value in its column's YDB type, and the replayed table is where that type is:
// it is the table the checkpoint's version produces. The typed form is what the
// driver's local time, a Decimal's digits and a UUID's case read as one value
// in, so two runs over one history write the same bytes.
func bootstrapColumnTypes(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	typer dataext.Rows,
	tableSchema, table string,
	rows []map[string]any,
) (map[string]string, []map[string]any, error) {
	described, found := platform.Lookup(conn.Info().Dialect)
	if found && !described.ManagedData.TypedRows || !found && typer == nil {
		return nil, rows, nil
	}
	live, err := dbschema.ReadSchemaWithSchemasContext(readscope.Authored(ctx), conn, []string{tableSchema})
	if err != nil {
		return nil, nil, fmt.Errorf("read the column types: %w", err)
	}
	index := slices.IndexFunc(live.Tables, func(candidate catalog.Table) bool {
		return candidate.Schema == tableSchema && candidate.Name == table
	})
	if index < 0 {
		return nil, nil, fmt.Errorf("the shadow database has no table %s to read the column types of",
			path.Join(tableSchema, table))
	}
	// The rows are the shadow's own, so they are the live side, and the live
	// table names every column: nothing is declared that the table lacks.
	typed, err := typer.TypeRows(ctx, dataext.RowsRequest{
		Capabilities: conn.Info().Capabilities, Schema: tableSchema, Table: table, LiveTable: &live.Tables[index], Live: rows,
	})
	if err != nil {
		return nil, nil, err
	}
	return typed.ColumnTypes, typed.Live, nil
}

// bootstrapShape is what a table's bootstrap reads and writes.
type bootstrapShape struct {
	// columns are every column the table has, and keys its primary key, each
	// sorted.
	columns, keys []string
	// counters are the columns whose values a sequence gives, in the order
	// of columns.
	counters []sequenceCounter
}

func bootstrapSource(schema *schemamodel.Database, defaultSchema, tableSchema, table string) (*schemamodel.Table, error) {
	qualified := catalog.QualifyTableName(tableSchema, table)
	if schema == nil {
		return nil, fmt.Errorf("checkpoint generation failed: no shadow schema to read %s from", qualified)
	}
	elsewhere := false
	for i := range schema.Tables {
		candidate := &schema.Tables[i]
		if candidate.Name != table {
			continue
		}
		if sameSchema(candidate.Schema, tableSchema, defaultSchema) {
			return candidate, nil
		}
		elsewhere = true
	}
	if elsewhere && tableSchema == "" {
		return nil, fmt.Errorf("checkpoint generation failed: bootstrap table %s does not exist in the default schema, specify schema.table", qualified)
	}
	return nil, fmt.Errorf("checkpoint generation failed: bootstrap table %s does not exist at this version", qualified)
}

// bootstrapColumns names what is read, what identifies a row, and which
// sequences the rows have to move.
//
// The columns are every column the table has at the checkpoint's version, and
// the keys are its primary key. A table with no primary key is refused rather
// than keyed on every column: a reference table whose rows have no identity is
// one this mechanism cannot promise to reproduce. A table with a column that
// refuses an explicit value on dialect, such as an identity generated ALWAYS
// on PostgreSQL, is refused too: its rows are inserted with their values, and
// measured on PostgreSQL 18 the server refuses each one with `cannot insert a
// non-DEFAULT value into column "id"` (SQLSTATE 428C9) when a fresh database
// applies the checkpoint.
//
// defaultSchema is the schema unqualified names resolve to on the shadow
// connection ([catalog.ServerInfo.Schema]). The read records no schema for a
// table there, so tableSchema matches such a table when it names
// defaultSchema: `public.regions` and `regions` are the same table.
func bootstrapColumns(
	dialect string,
	schema *schemamodel.Database,
	defaultSchema, tableSchema, table string,
) (bootstrapShape, error) {
	qualified := catalog.QualifyTableName(tableSchema, table)
	source, err := bootstrapSource(schema, defaultSchema, tableSchema, table)
	if err != nil {
		return bootstrapShape{}, err
	}
	// The table declaration carries composite keys and named SQL Server keys.
	tableKey := source.PrimaryKey
	described, _ := platform.Lookup(dialect)
	var columns, keys, refused []string
	var counters []sequenceCounter
	// Fields carry the struct they were declared on rather than the table name,
	// which is how a schema read back from a database links them.
	for _, field := range schema.Fields {
		if field.StructName != source.StructName {
			continue
		}
		if field.GeneratedExpression != "" {
			if field.Primary || slices.Contains(tableKey, field.Name) {
				return bootstrapShape{}, fmt.Errorf("checkpoint generation failed: bootstrap table %s uses generated column %s in its primary key", qualified, field.Name)
			}
			continue
		}
		columns = append(columns, field.Name)
		if field.Primary {
			keys = append(keys, field.Name)
		}
		if autoincrement.RefusesExplicitValue(described.ManagedData.IdentityRefusesInsert, field.AutoInc, field.IdentityGeneration) {
			refused = append(refused, field.Name)
		}
		counter, ok, err := counterOf(field)
		if err != nil {
			return bootstrapShape{}, fmt.Errorf("checkpoint generation failed: bootstrap table %s: %w", qualified, err)
		}
		if ok {
			counters = append(counters, counter)
		}
	}
	if len(columns) == 0 {
		return bootstrapShape{}, fmt.Errorf(
			"checkpoint generation failed: bootstrap table %s has no columns at this version",
			qualified,
		)
	}
	keys = append(keys, tableKey...)
	if len(keys) == 0 {
		return bootstrapShape{}, fmt.Errorf(
			"checkpoint generation failed: bootstrap table %s has no primary key, so its rows have no identity to reproduce",
			qualified,
		)
	}
	if len(refused) > 0 {
		slices.Sort(refused)
		return bootstrapShape{}, fmt.Errorf(
			"checkpoint generation failed: bootstrap table %s has column(s) %s, which refuse the explicit value each "+
				"row carries on %s, so a database the checkpoint creates could not take its rows",
			qualified, strings.Join(refused, ", "), described.Name,
		)
	}
	slices.Sort(columns)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	slices.SortFunc(counters, func(a, b sequenceCounter) int { return strings.Compare(a.column, b.column) })
	return bootstrapShape{columns: columns, keys: keys, counters: counters}, nil
}

// sortBootstrapRows puts the rows in one order every run reproduces, by
// comparing their values column by column in sorted column order.
func sortBootstrapRows(rows []map[string]any, columns []string) {
	sort.SliceStable(rows, func(i, j int) bool {
		for _, column := range columns {
			left := fmt.Sprintf("%v", rows[i][column])
			right := fmt.Sprintf("%v", rows[j][column])
			if left != right {
				return left < right
			}
		}
		return false
	})
}

// sameSchema reports whether recorded, the schema a read recorded for a table,
// is the schema named, where a blank recorded schema is defaultSchema.
func sameSchema(recorded, named, defaultSchema string) bool {
	return cmp.Or(recorded, defaultSchema) == cmp.Or(named, defaultSchema)
}

// splitTableName reads a "schema.table" or "table" spelling. Only the first dot
// separates, so a table name is never split into a schema it does not have.
func splitTableName(name string) (schema, table string) {
	trimmed := strings.TrimSpace(name)
	if before, after, found := strings.Cut(trimmed, "."); found {
		return before, after
	}
	return "", trimmed
}

// A REFERENCES clause without a column list targets the primary key.
// Resolve it before rendering so both the schema and the row order use
// the declared key order. The keys in bootstrapShape are sorted by name.
func resolveCheckpointReferences(shadow *catalog.Database, defaultSchema string) *catalog.Database {
	type identity struct{ schema, table string }
	primary := make(map[identity][]string)
	for _, key := range shadow.Constraints {
		if key.Type == "PRIMARY KEY" {
			primary[identity{cmp.Or(key.Schema, defaultSchema), key.TableName}] = key.ColumnNamesOrDefault()
		}
	}
	result := shadow
	for i, fk := range shadow.Constraints {
		if fk.ForeignTable == nil || len(fk.ForeignColumnsOrDefault()) != 0 {
			continue
		}
		columns := primary[identity{cmp.Or(fk.ForeignSchema, defaultSchema), *fk.ForeignTable}]
		if len(columns) == 0 || len(columns) != len(fk.ColumnNamesOrDefault()) {
			continue
		}
		if result == shadow {
			copyOfShadow := *shadow
			copyOfShadow.Constraints = slices.Clone(shadow.Constraints)
			result = &copyOfShadow
		}
		result.Constraints[i].ForeignColumns = slices.Clone(columns)
		result.Constraints[i].ForeignColumn = &result.Constraints[i].ForeignColumns[0]
	}
	return result
}

// orderBootstrapTables uses the live constraints, including composite keys.
// A dependency on the same table is a row ordering problem instead.
func orderBootstrapTables(shadow *catalog.Database, defaultSchema string, tables []bootstrapTable) ([]bootstrapTable, error) {
	type identity struct{ schema, name string }
	index := make(map[identity]int, len(tables))
	for i, t := range tables {
		id := identity{cmp.Or(t.schema, defaultSchema), t.table}
		if _, ok := index[id]; ok {
			return nil, fmt.Errorf("checkpoint generation failed: duplicate bootstrap table %s", t.name)
		}
		index[id] = i
	}
	parents := make([][]int, len(tables))
	for _, fk := range shadow.Constraints {
		if fk.ForeignTable == nil || fk.NotEnforced || fk.Disabled {
			continue
		}
		child, ok := index[identity{cmp.Or(fk.Schema, defaultSchema), fk.TableName}]
		if !ok {
			continue
		}
		parent, ok := index[identity{cmp.Or(fk.ForeignSchema, defaultSchema), *fk.ForeignTable}]
		if !ok {
			tables[child].omitted = append(tables[child].omitted, fk)
			continue
		}
		if child == parent {
			tables[child].self = append(tables[child].self, fk)
			continue
		}
		parents[child] = append(parents[child], parent)
	}
	ordered, cycle := dataorder.ParentsFirst(tables, parents)
	if cycle >= 0 {
		return nil, fmt.Errorf("checkpoint generation failed: bootstrap table %s is in a foreign key cycle", tables[cycle].name)
	}
	return ordered, nil
}
