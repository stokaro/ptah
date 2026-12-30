package schemacensus

import (
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlschema"
)

func databaseUserFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.Roles = []schemamodel.Role{{StructName: "App", Name: "app", DatabaseUser: true, Inherit: true, LoginName: "app_login", Dialects: []string{"sqlserver"}}}
	return db
}

func aliasTypeFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.DefinedTypes = []schemaext.SQLServerType{{Schema: "app", Name: "email", Base: "nvarchar(320)", Nullable: true}}
	return db
}

func tableTypeFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.DefinedTypes = []schemaext.SQLServerType{{
		Schema: "app", Name: "batch", Columns: []schemaext.TypeColumn{{Name: "id", Type: "int"}, {Name: "title", Type: "nvarchar(80)", Nullable: true}},
		PrimaryKey: []string{"id"}, MemoryOptimized: true,
	}}
	return db
}

func fullTextPrimaryFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t", Schema: "app"}, schemamodel.Field{StructName: "T", Name: "title", Type: "nvarchar(80)"})
	db.FullTextCatalogs = []schemaext.FullTextCatalog{{Name: "search", Default: true}}
	db.FullTextIndexes = []schemaext.FullTextIndex{{Schema: "app", Table: "t", Columns: []string{"title"}, Catalog: "search", Primary: true}}
	return db
}

func fullTextFixture() schemamodel.Database {
	db := fullTextPrimaryFixture()
	db.Indexes = []schemamodel.Index{{StructName: "T", TableName: "app.t", Name: "t_unique", Fields: []string{"id"}, Unique: true}}
	db.FullTextIndexes[0].Primary = false
	db.FullTextIndexes[0].Key = "t_unique"
	return db
}

func graphFixture() schemamodel.Database {
	return oneTable("T", schemamodel.Table{Name: "t", Mode: &schemaext.TableMode{Graph: "NODE"}})
}

func memoryFixture() schemamodel.Database {
	return oneTable("T", schemamodel.Table{Name: "t", Mode: &schemaext.TableMode{MemoryOptimized: true}})
}

func systemPeriodFixture() schemamodel.Database {
	return oneTable("T", schemamodel.Table{Name: "t", Mode: &schemaext.TableMode{Period: &schemaext.SystemPeriod{
		Start: "valid_from", End: "valid_until", HiddenStart: true, HiddenEnd: true, Versioned: true,
		HistorySchema: "archive", HistoryTable: "history", Retention: 3, Unit: "MONTH",
	}}}, schemamodel.Field{StructName: "T", Name: "valid_from", Type: "datetime2"}, schemamodel.Field{StructName: "T", Name: "valid_until", Type: "datetime2"})
}

// securityPolicyFixture declares a SQL Server security policy with every value
// away from its default, so removing any of them changes what is rendered: a
// disabled policy without schema binding, left out of replication, with a
// filter and a block predicate for one operation, on a table the declaration
// wrote without a schema, so the statement reads the schema of the table and
// the policy when it runs.
func securityPolicyFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	tenant, table := mssqlschema.ObjectName{Schema: "rls", Name: "fn_tenant"}, mssqlschema.ObjectName{Schema: "dbo", Name: "t"}
	db.FeatureObjects = must.Must(schemaext.NewObjects(must.Must(mssqlschema.DesiredSecurityPolicyObject(
		mssqlschema.SecurityPolicyRef("rls", "tenancy"), mssqlschema.DesiredSecurityPolicy{
			Predicates: []mssqlschema.Predicate{
				{Type: mssqlschema.Filter, Function: tenant, Arguments: []string{"id"}, Table: table},
				{Type: mssqlschema.Block, Function: tenant, Arguments: []string{"id"}, Table: table, Operation: mssqlschema.AfterInsert},
			},
			Enabled: new(false), SchemaBinding: new(false), NotForReplication: true, StructName: "SP",
			ResolveTableSchema: true, ResolveSchema: true,
		}))))
	db.FeatureCoverage = must.Must(mssqlschema.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}

// routineOptionsFixture declares a SQL Server function that states every
// option of the routine options facet, so removing one changes what is
// rendered: EXECUTE AS OWNER in place of EXECUTE AS N'auditor', and a WITH list
// without the option. RECOMPILE is a procedure's option, which the server
// refuses on a function; the census only renders.
func routineOptionsFixture() schemamodel.Database {
	db := oneTable("T", schemamodel.Table{Name: "t"})
	db.Functions = []schemamodel.Function{{
		StructName: "F", Name: "dbo.audit_it", Returns: "int", Language: "sql", Security: "DEFINER",
		Body: "BEGIN RETURN 1; END",
		Facets: must.Must(mssqlschema.WithRoutineOptions(schemaext.Facets{}, mssqlschema.RoutineOptions{
			Principal: "auditor", SchemaBinding: true, Recompile: true, ReturnsNullOnNullInput: true,
		})),
	}}
	db.FeatureCoverage = must.Must(mssqlschema.RoutineOptionsCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return db
}
