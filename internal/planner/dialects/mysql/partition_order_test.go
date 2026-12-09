package mysql_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsource"
	"ptah.run/engine/builtin"
	"ptah.run/internal/mysqlpartition"
	"ptah.run/internal/planner/dialects/mysql"
	"ptah.run/migration/schemadiff"
)

// partitionedSide is one side of a table sales whose partitioning a plan
// changes: its columns, all of type int and NOT NULL unless named in
// nullable, its primary key and unique keys, and its partitioning clause,
// empty for none.
type partitionedSide struct {
	columns, nullable, primary []string
	unique                     map[string][]string
	partitioning               string
}

// planPartitionedTable plans the table sales declared as desired against the
// one the database holds as current, as the comparison and the owners plan
// it, and renders the plan.
func planPartitionedTable(c *qt.C, dialect string, desired, current partitionedSide) string {
	c.Helper()
	runtime := must.Must(builtin.New())
	declaredTable := schemamodel.Table{StructName: "S", Name: "sales"}
	if desired.partitioning != "" {
		declared := mysqlschema.DesiredPartition(must.Must(mysqlpartition.Parse(desired.partitioning)))
		declaredTable.Facets = must.Must(mysqlschema.WithDesiredPartition(schemaext.Facets{}, &declared))
	}
	declared := &schemamodel.Database{Tables: []schemamodel.Table{declaredTable}, FeatureCoverage: must.Must(mysqlsource.PartitionCoverage())}
	for _, column := range desired.columns {
		declared.Fields = append(declared.Fields, schemamodel.Field{StructName: "S", Name: column, Type: "INT",
			Nullable: slices.Contains(desired.nullable, column)})
	}
	declared.Constraints = append(declared.Constraints, schemamodel.Constraint{StructName: "S", Table: "sales", Name: "PRIMARY",
		Type: "PRIMARY KEY", Columns: desired.primary})
	for name, columns := range desired.unique {
		declared.Indexes = append(declared.Indexes, schemamodel.Index{StructName: "S", Name: name, TableName: "sales", Fields: columns, Unique: true})
	}

	observedTable := catalog.Table{Name: "sales", Schema: "app"}
	for position, column := range current.columns {
		nullable := map[bool]string{false: "NO", true: "YES"}[slices.Contains(current.nullable, column)]
		observedTable.Columns = append(observedTable.Columns, catalog.Column{Name: column, DataType: "int", ColumnType: "int",
			IsNullable: nullable, IsPrimaryKey: slices.Contains(current.primary, column), OrdinalPosition: position + 1})
	}
	if current.partitioning != "" {
		observed := mysqlschema.ObservedPartition(must.Must(mysqlpartition.Parse(current.partitioning)))
		observedTable.Facets = must.Must(mysqlschema.WithObservedPartition(schemaext.Facets{}, &observed))
	}
	observed := &catalog.Database{Tables: []catalog.Table{observedTable},
		Constraints: []catalog.Constraint{{Name: "PRIMARY", TableName: "sales", Schema: "app", Type: "PRIMARY KEY",
			ColumnName: current.primary[0], ColumnNames: current.primary}},
		Indexes:         []catalog.Index{{Name: "PRIMARY", TableName: "sales", Schema: "app", Columns: current.primary, IsPrimary: true, IsUnique: true}},
		FeatureCoverage: must.Must(mysqlschema.PartitionCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	for name, columns := range current.unique {
		observed.Indexes = append(observed.Indexes, catalog.Index{Name: name, TableName: "sales", Schema: "app", Columns: columns, IsUnique: true})
	}

	semantics := identifier.ForDialect(dialect)
	semantics.DefaultSchema = "app"
	caps := capability.ForDialect(dialect)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), declared, observed,
		catalog.ServerInfo{Dialect: dialect, Schema: "app", IdentifierSemantics: semantics, Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)
	nodes, err := mysql.NewForDialect(dialect, caps).GenerateMigrationAST(c.Context(), runtime, diff)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQLWithCapabilities(dialect, caps, nodes...)
	c.Assert(err, qt.IsNil)
	return sql
}

// TestPlanner_PartitioningBesideOtherTableChanges plans a partitioning change
// of a table the plan also changes in other ways. Removing the partitioning
// runs before the key and column changes the partitioning it removes would
// refuse, partitioning the table runs after the columns and keys it needs,
// and a change of the partitioning key does both. A change that keeps the key
// runs after the other changes, and a change of the key alone is one
// statement.
func TestPlanner_PartitioningBesideOtherTableChanges(t *testing.T) {
	id, idCreated := []string{"id"}, []string{"id", "created"}
	tests := []struct {
		name             string
		desired, current partitionedSide
		want             string
	}{
		{
			name:    "a column added beside a new count of partitions",
			current: partitionedSide{columns: id, primary: id, partitioning: "HASH (id) PARTITIONS 2"},
			desired: partitionedSide{columns: []string{"id", "note"}, nullable: []string{"note"}, primary: id, partitioning: "HASH (id) PARTITIONS 3"},
			want: "-- Modify table: sales\nALTER TABLE `sales` ADD COLUMN `note` INT;\n\n" +
				"ALTER TABLE `sales` PARTITION BY HASH (id) PARTITIONS 3;\n\n",
		},
		{
			name:    "a table partitioned by a column the plan adds to it and its primary key",
			current: partitionedSide{columns: id, primary: id},
			desired: partitionedSide{columns: idCreated, primary: idCreated,
				partitioning: "RANGE (created) (PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN MAXVALUE)"},
			want: "-- Modify table: sales\nALTER TABLE `sales` ADD COLUMN `created` INT NOT NULL;\n\n" +
				"ALTER TABLE `sales` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `created`);\n\n" +
				"ALTER TABLE `sales` PARTITION BY RANGE (created) (PARTITION `p0` VALUES LESS THAN (2020), PARTITION `p1` VALUES LESS THAN MAXVALUE);\n\n",
		},
		{
			name: "the partitioning removed with the primary key column it uses",
			current: partitionedSide{columns: idCreated, primary: idCreated,
				partitioning: "RANGE (created) (PARTITION p0 VALUES LESS THAN (2020), PARTITION p1 VALUES LESS THAN MAXVALUE)"},
			desired: partitionedSide{columns: idCreated, primary: id},
			want: "ALTER TABLE `sales` REMOVE PARTITIONING;\n\n" +
				"-- Modify table: sales\nALTER TABLE `sales` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`);\n\n",
		},
		{
			name: "the partitioning removed with the column it uses",
			current: partitionedSide{columns: []string{"id", "created", "region"}, primary: []string{"id", "region"},
				partitioning: "HASH (region) PARTITIONS 2"},
			desired: partitionedSide{columns: idCreated, primary: id},
			want: "ALTER TABLE `sales` REMOVE PARTITIONING;\n\n" +
				"-- Modify table: sales\nALTER TABLE `sales` DROP COLUMN `region`;\n\n" +
				"-- WARNING: Dropping column sales.region - This will delete data!\n" +
				"ALTER TABLE `sales` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`);\n\n",
		},
		{
			name:    "the partitioning removed where a unique key without its column is added",
			current: partitionedSide{columns: []string{"id", "email"}, primary: id, partitioning: "HASH (id) PARTITIONS 2"},
			desired: partitionedSide{columns: []string{"id", "email"}, primary: id, unique: map[string][]string{"ux_email": {"email"}}},
			want: "ALTER TABLE `sales` REMOVE PARTITIONING;\n\n" +
				"-- Modify table: sales\nCREATE UNIQUE INDEX `ux_email` ON `sales` (`email`);\n",
		},
		{
			name: "the partitioning key moved to another column of a new primary key",
			current: partitionedSide{columns: []string{"id", "created", "region"}, primary: idCreated,
				partitioning: "HASH (created) PARTITIONS 2"},
			desired: partitionedSide{columns: []string{"id", "created", "region"}, primary: []string{"id", "region"},
				partitioning: "HASH (region) PARTITIONS 2"},
			want: "ALTER TABLE `sales` REMOVE PARTITIONING;\n\n" +
				"-- Modify table: sales\nALTER TABLE `sales` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `region`);\n\n" +
				"ALTER TABLE `sales` PARTITION BY HASH (region) PARTITIONS 2;\n\n",
		},
		{
			name:    "the partitioning method changed alone",
			current: partitionedSide{columns: id, primary: id, partitioning: "HASH (id) PARTITIONS 2"},
			desired: partitionedSide{columns: id, primary: id, partitioning: "KEY (id) PARTITIONS 2"},
			want:    "-- Modify table: sales\nALTER TABLE `sales` PARTITION BY KEY (`id`) PARTITIONS 2;\n\n",
		},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				c.Assert(planPartitionedTable(c, dialect, test.desired, test.current), qt.Equals, test.want)
			})
		}
	}
}
