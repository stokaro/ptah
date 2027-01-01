package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/planner/dialects/mysql"
	"ptah.run/migration/schemadiff"
)

// mysqlSettingsDesired declares a column whose character set and ON UPDATE
// clause the MySQL owner holds, with the declared type given.
func mysqlSettingsDesired(columnType string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Doc", Name: "docs"}},
		Fields: []schemamodel.Field{
			{StructName: "Doc", Name: "id", Type: "INT", Primary: true},
			{StructName: "Doc", Name: "stamp", Type: columnType, Nullable: true,
				Facets: must.Must(mysqlschema.WithColumnSettings(schemaext.Facets{},
					mysqlschema.ColumnSettings{Charset: "latin1", OnUpdate: "CURRENT_TIMESTAMP"}))},
		},
	}
}

// mysqlSettingsCurrent is the table a MySQL read returns, its column holding
// another character set and no ON UPDATE clause.
func mysqlSettingsCurrent() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{{Name: "docs", Columns: []catalog.Column{
		{Name: "id", DataType: "int", ColumnType: "int", IsNullable: "NO", IsPrimaryKey: true, OrdinalPosition: 1},
		{Name: "stamp", DataType: "varchar(40)", ColumnType: "varchar(40)", IsNullable: "YES", OrdinalPosition: 2,
			Facets: must.Must(mysqlschema.WithObservedColumnSettings(schemaext.Facets{}, mysqlschema.ColumnSettings{Charset: "utf8mb4"}))},
	}}}}
}

func TestCompare_MySQLAutomaticUpdate(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(t.Context(), mysqlSettingsDesired("VARCHAR(40)"), mysqlSettingsCurrent(), dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsTrue)
			nodes, err := mysql.New().GenerateMigrationAST(t.Context(), builtintest.Runtime(), diff)
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL(dialect, nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "MODIFY COLUMN `stamp` VARCHAR(40) CHARACTER SET latin1 ON UPDATE CURRENT_TIMESTAMP")
		})
	}
}

// A column that changes for another reason is rewritten with the declared
// settings, as the MODIFY COLUMN that carries its new type.
func TestCompare_MySQLColumnSettingsRideAModifiedColumn(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()

	diff, err := schemadiff.CompareWithDialect(t.Context(), mysqlSettingsDesired("VARCHAR(80)"), mysqlSettingsCurrent(), "mysql", runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsTrue)
	nodes, err := mysql.New().GenerateMigrationAST(t.Context(), runtime, diff)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("mysql", nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "MODIFY COLUMN `stamp` VARCHAR(80) CHARACTER SET latin1 ON UPDATE CURRENT_TIMESTAMP")
}

// On another target the settings bound to the MySQL family take no part.
func TestCompare_MySQLColumnSettingsStayOutOfAnotherTarget(t *testing.T) {
	c := qt.New(t)
	current := mysqlSettingsCurrent()
	current.Tables[0].Columns[1].Facets = schemaext.Facets{}

	diff, err := schemadiff.CompareWithDialect(t.Context(), mysqlSettingsDesired("VARCHAR(40)"), current, "postgres", builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
}

func TestCompare_MySQLUpdatePrecision(t *testing.T) {
	for _, tc := range []struct {
		name, declared, held string
		changed              bool
	}{
		{"remove", "", "current_timestamp()", true},
		{"change precision", "current_timestamp(6)", "CURRENT_TIMESTAMP(3)", true},
		{"equivalent", "NOW(6)", "current_timestamp(6)", false},
		{"zero", "CURRENT_TIMESTAMP", "current_timestamp(0)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			want, have := mysqlSettingsDesired("DATETIME(6)"), mysqlSettingsCurrent()
			want.Fields[1].Facets = must.Must(mysqlschema.WithColumnSettings(schemaext.Facets{}, mysqlschema.ColumnSettings{OnUpdate: tc.declared}))
			col := &have.Tables[0].Columns[1]
			col.DataType, col.ColumnType = "datetime", "datetime(6)"
			col.Facets = must.Must(mysqlschema.WithObservedColumnSettings(schemaext.Facets{}, mysqlschema.ColumnSettings{OnUpdate: tc.held}))
			diff, err := schemadiff.CompareWithDialect(t.Context(), want, have, "mysql", builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.Equals, tc.changed)
		})
	}
}

func TestMySQLDeclaredStorageEngine(t *testing.T) {
	c := qt.New(t)
	desired := readDeclaration(c, "CREATE TABLE t (id int) ENGINE=InnoDB;", "mysql")
	current := readDeclaration(c, "CREATE TABLE t (id int) ENGINE=MyISAM;", "mysql")
	_, err := schemadiff.CompareSchemas(t.Context(), &desired, &current, "mysql", builtintest.Runtime())
	c.Assert(err, qt.ErrorMatches, "(?s).*ENGINE=InnoDB.*")
}

func TestMySQLChangedFulltextParser(t *testing.T) {
	for _, test := range []struct {
		name, declared, held string
		count                int
	}{
		{"add", " WITH PARSER ngram", "", 1},
		{"remove", "", " WITH PARSER ngram", 1},
		{"keep", " WITH PARSER ngram", " WITH PARSER ngram", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const create = "CREATE TABLE t (id int, s TEXT, FULLTEXT KEY ft(s)"
			desired := readDeclaration(c, create+test.declared+");", "mysql")
			current := readDeclaration(c, create+test.held+");", "mysql")
			diff, err := schemadiff.CompareSchemas(t.Context(), &desired, &current, "mysql", builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.IndexesAdded, qt.HasLen, test.count)
			c.Assert(diff.IndexesRemoved, qt.HasLen, test.count)
		})
	}
}

func TestMySQLRenderDatabasePrivileges(t *testing.T) {
	for _, test := range []struct{ name, pattern, expected string }{
		{"default", "", "`my\\_app\\%`.*"},
		{"partial revokes or existing pattern", "my_app%", "`my_app%`.*"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := difftypes.GrantRef{Role: "app", ObjectType: "SCHEMA", ObjectName: "my_app%", DatabasePattern: test.pattern, Privilege: "SELECT"}
			revoke := scope
			revoke.Privilege = "INSERT"
			runtime := builtintest.Runtime()
			nodes, err := mysql.New().GenerateMigrationAST(t.Context(), runtime, &difftypes.SchemaDiff{GrantsAdded: []difftypes.GrantRef{scope}, GrantsRemoved: []difftypes.GrantRef{revoke}})
			c.Assert(err, qt.IsNil)
			sql, err := builtin.RenderSQL("mysql", nodes...)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "GRANT SELECT ON "+test.expected+" TO")
			c.Assert(sql, qt.Contains, "REVOKE INSERT ON "+test.expected+" FROM")
		})
	}
}

func TestCompare_MySQLStoredColumnTypes(t *testing.T) {
	tests := []struct {
		declared, stored, collate string
		changed                   bool
	}{
		{declared: "DEC(8,3)", stored: "decimal(8,3)"},
		{declared: "DEC(8,2)", stored: "decimal(8,3)", changed: true},
		{declared: "FIXED(8,3)", stored: "decimal(8,3)"},
		{declared: "INT1", stored: "tinyint"},
		{declared: "INT1", stored: "tinyint(4)"},
		{declared: "INT3", stored: "mediumint(9)"},
		{declared: "INT3", stored: "int(11)", changed: true},
		{declared: "INT3", stored: "mediumint"},
		{declared: "MIDDLEINT", stored: "mediumint"},
		{declared: "MIDDLEINT", stored: "int", changed: true},
		{declared: "LONG", stored: "mediumtext"},
		{declared: "GEOMETRYCOLLECTION", stored: "geomcollection"},
		{declared: "CHAR(10) CHARACTER SET binary", stored: "binary(10)"},
		{declared: "VARCHAR(10) CHARACTER SET binary", stored: "varbinary(10)"},
		{declared: "VARCHAR(11) CHARACTER SET binary", stored: "varbinary(10)", changed: true},
		{declared: "TEXT CHARACTER SET binary", stored: "blob"},
		{declared: "NATIONAL VARCHAR(20)", stored: "varchar(20)", collate: "utf8mb3_general_ci"},
		{declared: "NATIONAL CHAR(20)", stored: "char(20)", collate: "utf8mb3_general_ci"},
		{declared: "NCHAR(20)", stored: "char(20)", collate: "utf8mb3_general_ci"},
		{declared: "NVARCHAR(20)", stored: "varchar(20)", collate: "utf8mb3_general_ci"},
		{declared: "NATIONAL VARCHAR(20)", stored: "varchar(20)", collate: "latin1_swedish_ci", changed: true},
	}
	for _, test := range tests {
		t.Run(test.declared+" against "+test.stored+" "+test.collate, func(t *testing.T) {
			c := qt.New(t)
			desired := mysqlSettingsDesired(test.declared)
			desired.Fields[1].Facets = schemaext.Facets{}
			current := mysqlSettingsCurrent()
			current.CharsetDefaultCollations = map[string]string{"utf8mb3": "utf8mb3_general_ci", "binary": "binary"}
			col := &current.Tables[0].Columns[1]
			col.Facets = schemaext.Facets{}
			col.ColumnType, col.DataType, col.Collate = test.stored, test.stored, test.collate
			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, "mysql", builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.Equals, test.changed)
		})
	}
}
