package atlashcl_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgpolicy"
	"ptah.run/internal/atlashcl"
)

func renderStatements(c *qt.C, db *schemamodel.Database, dialect string) []string {
	c.Helper()
	statements, err := builtin.GetOrderedCreateStatements(db, dialect)
	c.Assert(err, qt.IsNil)
	return statements
}

func TestParseTablesColumnsPrimaryKeyAndIndexes(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  column "id" {
    type = int
  }
  column "email" {
    null = false
    type = varchar(255)
  }
  primary_key {
    columns = [column.id]
  }
  index "idx_users_email" {
    unique = true
    columns = [column.email]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "main"}})
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Name, qt.Equals, "users")
	c.Assert(db.Tables[0].Schema, qt.Equals, "main")
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Assert(db.Fields[0].Name, qt.Equals, "id")
	c.Assert(db.Fields[0].Primary, qt.IsTrue)
	c.Assert(db.Fields[0].Nullable, qt.IsFalse)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"email"})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "postgres"), "\n"))
	c.Assert(sql, qt.Contains, `CREATE TABLE main.users`)
	c.Assert(sql, qt.Contains, `id int PRIMARY KEY`)
	c.Assert(sql, qt.Contains, `CREATE UNIQUE INDEX`)
}

func TestParseAtlasPostgreSQLTwoLabelTableBlock(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "public" {}

table "public" "users" {
  column "id" {
    null = false
    type = int
  }
  column "email" {
    null = false
    type = varchar(255)
  }
  primary_key {
    columns = [column.id]
  }
  index "idx_users_email" {
    columns = [column.email]
  }
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Schema, qt.Equals, "public")
	c.Assert(db.Tables[0].Name, qt.Equals, "users")
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].StructName, qt.Equals, "public.users")
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"email"})
}

func TestParseAtlasPostgreSQLTwoLabelTableRejectsConflictingSchemaAttr(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
schema "public" {}
schema "audit" {}

table "public" "users" {
  schema = schema.audit
  column "id" {
    type = int
  }
}
`), "schema.hcl")

	c.Assert(err, qt.ErrorMatches, `.*table "users" schema label conflicts with schema attribute "audit".*`)
}

func TestParseAtlasPostgreSQLSchemaQualifiedForeignKeyRefs(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "auth" {}
schema "billing" {}

table "auth" "users" {
  schema = schema.auth
  column "id" {
    null = false
    type = serial
  }
  primary_key {
    columns = [column.id]
  }
}

table "invoices" {
  schema = schema.billing
  column "id" {
    null = false
    type = serial
  }
  column "user_id" {
    null = false
    type = integer
  }
  primary_key {
    columns = [column.id]
  }
  foreign_key "fk_invoices_auth_user" {
    columns     = [column.user_id]
    ref_columns = [table.auth.users.column.id]
    on_delete   = CASCADE
  }
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	authUsers := tableByName(db.Tables, "users")
	billingInvoices := tableByName(db.Tables, "invoices")
	c.Assert(authUsers.StructName, qt.Equals, "auth.users")
	c.Assert(billingInvoices.StructName, qt.Equals, "billing.invoices")
	userID := fieldByName(db.Fields, "billing.invoices", "user_id")
	c.Assert(userID.Foreign, qt.Equals, "auth.users(id)")
	c.Assert(userID.ForeignKeyName, qt.Equals, "fk_invoices_auth_user")
	c.Assert(userID.OnDelete, qt.Equals, "CASCADE")
	c.Assert(db.Dependencies["billing.invoices"], qt.DeepEquals, []string{"auth.users"})
}

func TestParseTablePartition(t *testing.T) {
	c := qt.New(t)

	db, err := parseWithOwners(t.Context(), []byte(`
schema "main" {}

table "metrics" {
  schema = schema.main
  column "x" {
    null = false
    type = integer
  }
  column "y" {
    null = false
    type = integer
  }
  partition {
    type = RANGE
    by {
      column = column.x
    }
    by {
      expr = "floor(y)"
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	partition, _, err := schemaext.FacetAs[*pgtable.DesiredPartition](db.Tables[0].Facets, pgtable.PartitionKind)
	c.Assert(err, qt.IsNil)
	c.Assert(partition, qt.DeepEquals, &pgtable.DesiredPartition{
		Type: "RANGE",
		Parts: []pgtable.PartitionPart{
			{Name: "x"},
			{Expr: "floor(y)"},
		},
	})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "postgres"), "\n"))
	c.Assert(sql, qt.Contains, `PARTITION BY RANGE (x, (floor(y)))`)
}

func TestParseTablePartitionRequiresColumnOrBy(t *testing.T) {
	c := qt.New(t)

	_, err := parseWithOwners(t.Context(), []byte(`
table "metrics" {
  column "x" {
    type = integer
  }
  partition {
    type    = RANGE
    columns = []
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*partition requires at least one key.*`)
}

func TestParsePostgreSQLEnumBlock(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

enum "status" {
  schema = schema.main
  values = ["active", "inactive"]
}

table "users" {
  schema = schema.main
  column "status" {
    type    = enum.status
    default = "active"
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	// The block's `schema` attribute is carried rather than discarded. An enum
	// is a type, and a type declared in `main` is not the same type as one
	// declared anywhere else, so the DDL below names the schema on both the
	// CREATE TYPE and the column that is declared against it
	// (stokaro/ptah#1276).
	c.Assert(db.Enums, qt.DeepEquals, []schemamodel.Enum{
		{Name: "status", Schema: "main", Values: []string{"active", "inactive"}},
	})
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].Type, qt.Equals, "status")
	c.Assert(db.Fields[0].Default, qt.Equals, "active")
	c.Assert(db.Fields[0].DefaultSet, qt.IsTrue)

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "postgres"), "\n"))
	c.Assert(sql, qt.Contains, "CREATE TYPE main.status AS ENUM ('active', 'inactive');")
	c.Assert(sql, qt.Contains, "status main.status NOT NULL DEFAULT 'active'")
}

func TestParseEnumRequiresStringValues(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
enum "status" {
  values = ["active", 1]
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*values must be a list of strings.*`)
}

func TestParsePrimaryKeyParts(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "tokens" {
  schema = schema.main
  column "id" {
    type = tinytext
  }
  column "tenant_id" {
    type = tinytext
  }
  primary_key {
    on {
      column = column.id
      prefix = 7
    }
    on {
      desc   = true
      column = column.tenant_id
      prefix = 1
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].PrimaryKey, qt.DeepEquals, []string{"id", "tenant_id"})
	c.Assert(db.Tables[0].PrimaryKeyParts, qt.DeepEquals, []schemamodel.PrimaryKeyPart{
		{Name: "id", Prefix: "7"},
		{Name: "tenant_id", Prefix: "1", Desc: true},
	})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mysql"), "\n"))
	c.Assert(sql, qt.Contains, "PRIMARY KEY (id (7), tenant_id (1) DESC)")
	c.Assert(sql, qt.Not(qt.Contains), "id tinytext PRIMARY KEY")
}

func TestParsePrimaryKeyInclude(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  column "id" {
    type = int
  }
  column "covering" {
    type = int
  }
  primary_key {
    columns = [column.id]
    include = [column.covering]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].PrimaryKey, qt.DeepEquals, []string{"id"})
	c.Assert(db.Tables[0].PrimaryKeyParts, qt.DeepEquals, []schemamodel.PrimaryKeyPart{{Name: "id"}})
	c.Assert(db.Tables[0].PrimaryKeyInclude, qt.DeepEquals, []string{"covering"})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "postgres"), "\n"))
	c.Assert(sql, qt.Contains, "PRIMARY KEY (id) INCLUDE (covering)")
	c.Assert(sql, qt.Not(qt.Contains), "id int PRIMARY KEY")
}

// TestParsePrimaryKeyType reads the primary_key `type` the pinned community
// binary writes for a MariaDB key built USING HASH.
func TestParsePrimaryKeyType(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  column "id" {
    type = varchar(128)
  }
  primary_key {
    columns = [column.id]
    type    = HASH
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].PrimaryKey, qt.DeepEquals, []string{"id"})
	c.Assert(db.Tables[0].PrimaryKeyMethod, qt.Equals, "HASH")

	// The key keeps its method, which MariaDB builds: dropped, the document
	// applied a BTREE key that compared as the HASH it declared
	// (stokaro/ptah#3853).
	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mariadb"), "\n"))
	c.Assert(sql, qt.Contains, "PRIMARY KEY (id) USING HASH")
}

func TestParsePrimaryKeyTypeRejectsUnknownValue(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  column "id" {
    type = varchar(128)
  }
  primary_key {
    columns = [column.id]
    type    = GIANT
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*unsupported primary_key type "GIANT".*`)
}

func TestParseSQLiteTableOptions(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "events" {
  schema = schema.main
  strict = true
  without_rowid = true
  column "id" {
    null = false
    type = integer
  }
  primary_key {
    columns = [column.id]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Overrides["sqlite"], qt.DeepEquals, map[string]string{"strict": "true", "without_rowid": "true"},
		qt.Commentf("the options are the SQLite owner's platform properties"))
}

func TestParseMySQLTableAutoIncrement(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  auto_increment = 1000
  column "id" {
    null = false
    type = bigint
    auto_increment = true
  }
  primary_key {
    columns = [column.id]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Overrides["mysql"]["auto_increment"], qt.Equals, "1000")
	c.Assert(db.Tables[0].Overrides["mariadb"]["auto_increment"], qt.Equals, "1000")

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mysql"), "\n"))
	c.Assert(sql, qt.Contains, "AUTO_INCREMENT=1000")
}

func TestParseMySQLTableCharsetCollate(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  charset = "utf8mb4"
  collate = "utf8mb4_bin"
  column "name" {
    null = false
    type = varchar(255)
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Overrides["mysql"]["charset"], qt.Equals, "utf8mb4")
	c.Assert(db.Tables[0].Collate, qt.Equals, "utf8mb4_bin")

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mysql"), "\n"))
	c.Assert(sql, qt.Contains, "CHARSET=utf8mb4")
	c.Assert(sql, qt.Contains, "COLLATE=utf8mb4_bin")
}

func TestParseMySQLColumnCharsetCollate(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "name" {
    null = false
    type = varchar(255)
    charset = "hebrew"
    collate = "hebrew_general_ci"
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].Overrides, qt.DeepEquals, map[string]map[string]string{"mysql": {"charset": "hebrew"}, "mariadb": {"charset": "hebrew"}})
	c.Assert(db.Fields[0].Collate, qt.Equals, "hebrew_general_ci")

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mysql"), "\n"))
	c.Assert(sql, qt.Contains, "name varchar(255) CHARACTER SET hebrew COLLATE hebrew_general_ci NOT NULL")
}

func TestParseSQLiteTableOptionsRejectNonBool(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "events" {
  strict = "true"
  column "id" {
    type = integer
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*table attribute "strict" must be a bool.*`)
}

func TestParseIndexParts(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "rank" {
    type = int
  }
  column "score" {
    type = int
  }
  index "rank_score_idx" {
    on {
      column = column.rank
      ops    = bpchar_ops
      prefix = 7
    }
    on {
      column = column.score
      ops    = sql("tsvector_ops(siglen=8)")
      desc = true
    }
  }
  index "full_name" {
    on {
      expr = "first_name || ' ' || last_name"
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 2)
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"rank", "score"})
	c.Assert(db.Indexes[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{
		{Name: "rank", Operator: "bpchar_ops", Prefix: "7"},
		{Name: "score", Operator: "tsvector_ops(siglen=8)", Desc: true},
	})
	c.Assert(db.Indexes[1].Fields, qt.DeepEquals, []string{"first_name || ' ' || last_name"})
	c.Assert(db.Indexes[1].Parts, qt.DeepEquals, []schemamodel.IndexPart{
		{Expr: "first_name || ' ' || last_name"},
	})
}

func TestParseIndexInclude(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "name" {
    type = text
  }
  column "active" {
    type = bool
  }
  index "idx_users_name" {
    columns = [column.name]
    include = [column.active]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"name"})
	c.Assert(db.Indexes[0].IncludeColumns, qt.DeepEquals, []string{"active"})
}

func TestParsePostgreSQLIndexStorageParams(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "c" {
    type = int
  }
  index "idx_users_c" {
    type = BRIN
    columns = [column.c]
    page_per_range = 2
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Type, qt.Equals, "BRIN")
	c.Assert(db.Indexes[0].StorageParams, qt.DeepEquals, map[string]string{"pages_per_range": "2"})
}

func TestParsePostgreSQLIndexStorageParamsRejectsDuplicateAliases(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "c" {
    type = int
  }
  index "idx_users_c" {
    type = BRIN
    columns = [column.c]
    page_per_range = 2
    pages_per_range = 3
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*index cannot set both page_per_range and pages_per_range`)
}

func TestParsePostgreSQLNullsDistinctIndexAndUnique(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "c" {
    type = int
  }
  index "nulls_not_distinct" {
    unique = true
    columns = [column.c]
    nulls_distinct = false
  }
  unique "nulls_not_distinct2" {
    columns = [column.c]
    include = [column.covering]
    nulls_distinct = false
  }
  column "covering" {
    type = int
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Unique, qt.IsTrue)
	c.Assert(db.Indexes[0].NullsDistinct, qt.IsNotNil)
	c.Assert(*db.Indexes[0].NullsDistinct, qt.IsFalse)
	c.Assert(db.Constraints, qt.HasLen, 1)
	c.Assert(db.Constraints[0].Type, qt.Equals, "UNIQUE")
	c.Assert(db.Constraints[0].Columns, qt.DeepEquals, []string{"c"})
	c.Assert(db.Constraints[0].IncludeColumns, qt.DeepEquals, []string{"covering"})
	c.Assert(db.Constraints[0].NullsDistinct, qt.IsNotNil)
	c.Assert(*db.Constraints[0].NullsDistinct, qt.IsFalse)

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "postgres"), "\n"))
	c.Assert(sql, qt.Contains, "CREATE UNIQUE INDEX IF NOT EXISTS nulls_not_distinct ON users (c) NULLS NOT DISTINCT")
	c.Assert(sql, qt.Contains, "CONSTRAINT nulls_not_distinct2 UNIQUE NULLS NOT DISTINCT (c) INCLUDE (covering)")
}

func TestParsePostgreSQLIndexNullsDistinctRequiresUnique(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "c" {
    type = int
  }
  index "idx_users_c" {
    columns = [column.c]
    nulls_distinct = false
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*index nulls_distinct requires unique = true`)
}

func TestParseFulltextIndexParser(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "bio" {
    type = text
  }
  index "idx_users_bio" {
    type = FULLTEXT
    parser = ngram
    columns = [column.bio]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"bio"})
	c.Assert(db.Indexes[0].Type, qt.Equals, "FULLTEXT")
	c.Assert(db.Indexes[0].Overrides["mysql"]["parser"], qt.Equals, "ngram")
	c.Assert(db.Indexes[0].Overrides["mariadb"]["parser"], qt.Equals, "ngram")
}

func TestParseRejectsIndexParserWithoutFulltext(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "bio" {
    type = text
  }
  index "idx_users_bio" {
    parser = ngram
    columns = [column.bio]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*index parser requires FULLTEXT type.*`)
}

func TestParseRejectsIndexColumnsAndOnBlocks(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "email" {
    type = varchar(255)
  }
  index "idx_users_email" {
    columns = [column.email]
    on {
      column = column.email
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*index cannot mix columns attribute with on blocks.*`)
}

func TestParseSchemaComment(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "public" {
  comment = "This is a test schema"
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.DeepEquals, []schemamodel.Schema{{
		Name:    "public",
		Comment: "This is a test schema",
	}})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "postgres"), "\n"))
	c.Assert(sql, qt.Contains, `CREATE SCHEMA IF NOT EXISTS public;`)
	c.Assert(sql, qt.Contains, `COMMENT ON SCHEMA public IS 'This is a test schema';`)
}

func TestParseSchemaCharsetAndCollate(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "app" {
  charset = "utf8mb4"
  collate = "utf8mb4_0900_ai_ci"
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Schemas, qt.DeepEquals, []schemamodel.Schema{{
		Name:    "app",
		Charset: "utf8mb4",
		Collate: "utf8mb4_0900_ai_ci",
	}})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mysql"), "\n"))
	c.Assert(sql, qt.Contains, `CREATE SCHEMA IF NOT EXISTS app DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;`)
}

func TestParseCompositePrimaryKeyAndForeignKey(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {}

table "users" {
  schema = schema.main
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.id]
  }
}

table "posts" {
  schema = schema.main
  column "tenant_id" {
    type = int
  }
  column "id" {
    type = int
  }
  column "owner_id" {
    type = int
    null = true
  }
  primary_key {
    columns = [column.tenant_id, column.id]
  }
  foreign_key "owner_id" {
    columns = [table.posts.column.owner_id]
    ref_columns = [table.users.column.id]
    on_delete = SET_NULL
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 2)
	posts := tableByName(db.Tables, "posts")
	c.Assert(posts.PrimaryKey, qt.DeepEquals, []string{"tenant_id", "id"})
	ownerID := fieldByName(db.Fields, "main.posts", "owner_id")
	c.Assert(ownerID.Foreign, qt.Equals, "main.users(id)")
	c.Assert(ownerID.ForeignKeyName, qt.Equals, "owner_id")
	c.Assert(db.Dependencies["main.posts"], qt.DeepEquals, []string{"main.users"})
}

func TestParseCompositeForeignKey(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "accounts" {
  column "tenant_id" {
    type = int
  }
  column "id" {
    type = int
  }
  primary_key {
    columns = [column.tenant_id, column.id]
  }
}

table "posts" {
  column "tenant_id" {
    type = int
  }
  column "owner_id" {
    type = int
  }
  foreign_key "owner_ref" {
    columns = [column.tenant_id, column.owner_id]
    ref_columns = [table.accounts.column.tenant_id, table.accounts.column.id]
    on_delete = CASCADE
    on_update = NO_ACTION
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)

	constraint := constraintByName(db.Constraints, "owner_ref")
	c.Assert(constraint.Type, qt.Equals, "FOREIGN KEY")
	c.Assert(constraint.Table, qt.Equals, "posts")
	c.Assert(constraint.Columns, qt.DeepEquals, []string{"tenant_id", "owner_id"})
	c.Assert(constraint.ForeignTable, qt.Equals, "accounts")
	c.Assert(constraint.ForeignColumn, qt.Equals, "tenant_id")
	c.Assert(constraint.ForeignColumns, qt.DeepEquals, []string{"tenant_id", "id"})
	c.Assert(constraint.OnDelete, qt.Equals, "CASCADE")
	c.Assert(constraint.OnUpdate, qt.Equals, "NO_ACTION")
	c.Assert(db.Dependencies["posts"], qt.DeepEquals, []string{"accounts"})

	sql := legacyRenderedSQL(strings.Join(renderStatements(c, db, "mysql"), "\n"))
	c.Assert(sql, qt.Contains, `CONSTRAINT owner_ref FOREIGN KEY (tenant_id, owner_id) REFERENCES accounts(tenant_id, id) ON DELETE CASCADE ON UPDATE NO ACTION`)
}

func TestParseDefaultsAndChecks(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "accounts" {
  column "id" {
    type = bigint
    auto_increment = true
  }
  column "created_at" {
    type = timestamp
    default = sql("CURRENT_TIMESTAMP")
  }
  column "status" {
    type = varchar(20)
    default = "active"
  }
  primary_key {
    columns = [column.id]
  }
  check "status_valid" {
    expr = "status IN ('active', 'disabled')"
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields[0].AutoInc, qt.IsTrue)
	c.Assert(db.Fields[1].DefaultExpr, qt.Equals, "CURRENT_TIMESTAMP")
	c.Assert(db.Fields[2].Default, qt.Equals, "active")
	c.Assert(db.Fields[2].DefaultSet, qt.IsTrue)
	c.Assert(db.Constraints, qt.HasLen, 1)
	c.Assert(db.Constraints[0].Name, qt.Equals, "status_valid")
	c.Assert(db.Constraints[0].NameDerived, qt.IsFalse)
	c.Assert(db.Constraints[0].CheckExpression, qt.Equals, "status IN ('active', 'disabled')")
	c.Assert(db.Constraints[0].NameDerived, qt.IsFalse)
}

func TestParseColumnUnsignedAttribute(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "invoices" {
  column "subtotal" {
    type     = decimal(12,2)
    unsigned = true
  }
  column "tax_rate" {
    type     = decimal(5,4)
    unsigned = false
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Assert(db.Fields[0].Type, qt.Equals, "decimal(12,2) unsigned")
	c.Assert(db.Fields[1].Type, qt.Equals, "decimal(5,4)")
}

// TestParseUnlabeledCheckBlock names a check block with no label after its
// table and marks the name derived, since the block names no CHECK. Taken as
// written, the name renames a CHECK SQL Server named to it, and a description
// of such a database, which writes the CHECK with no label, plans sp_rename
// against the database it came from.
func TestParseUnlabeledCheckBlock(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "accounts" {
  column "status" {
    type = text
  }
  check {
    expr = "status IN ('active', 'disabled')"
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Constraints, qt.HasLen, 1)
	c.Assert(db.Constraints[0].Name, qt.Equals, "accounts_check")
	c.Assert(db.Constraints[0].NameDerived, qt.IsTrue)
	c.Assert(db.Constraints[0].Table, qt.Equals, "accounts")
	c.Assert(db.Constraints[0].CheckExpression, qt.Equals, "status IN ('active', 'disabled')")
}

func TestParseMultipleUnlabeledCheckBlocks(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "accounts" {
  column "status" {
    type = text
  }
  check {
    expr = "status <> ''"
  }
  check {
    expr = "length(status) < 64"
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Constraints, qt.HasLen, 2)
	c.Assert(db.Constraints[0].Name, qt.Equals, "accounts_check")
	c.Assert(db.Constraints[0].CheckExpression, qt.Equals, "status <> ''")
	c.Assert(db.Constraints[1].Name, qt.Equals, "accounts_check_2")
	c.Assert(db.Constraints[1].NameDerived, qt.IsTrue)
	c.Assert(db.Constraints[1].CheckExpression, qt.Equals, "length(status) < 64")
}

// TestParseUnlabeledCheckBlockBesideANamedOne numbers the name of an
// unlabeled check block past every name the schema of its table declares.
// Schema inspect describes a SQL Server table holding a CHECK named t_check
// and one the server named as a labeled and an unlabeled block, and named
// after its table alone the second repeats the first, so the document could
// not be read back (stokaro/ptah#7385). SQL Server keeps constraint names per
// schema, so a name another table declares is passed over too.
func TestParseUnlabeledCheckBlockBesideANamedOne(t *testing.T) {
	tests := []struct {
		name   string
		source string
		want   []string
	}{
		{
			name: "a name the table declares",
			source: `schema "dbo" {}
table "t" {
  schema = schema.dbo
  column "n" { type = int }
  column "m" { type = int }
  check { expr = "([n]>(0))" }
  check "t_check" { expr = "([m]>(0))" }
}
`,
			want: []string{"dbo.t t_check_2 derived: ([n]>(0))", "dbo.t t_check: ([m]>(0))"},
		},
		{
			name: "a name the table declares in another case",
			source: `schema "dbo" {}
table "t" {
  schema = schema.dbo
  column "n" { type = int }
  check "T_CHECK" { expr = "([n]<(9))" }
  check { expr = "([n]>(0))" }
  check { expr = "([n]<>(5))" }
}
`,
			want: []string{"dbo.t T_CHECK: ([n]<(9))", "dbo.t t_check_2 derived: ([n]>(0))", "dbo.t t_check_3 derived: ([n]<>(5))"},
		},
		{
			name: "a name another table of the schema declares",
			source: `schema "dbo" {}
table "u" {
  schema = schema.dbo
  column "m" { type = int }
  check "t_check" { expr = "([m]>(0))" }
}
table "t" {
  schema = schema.dbo
  column "n" { type = int }
  check { expr = "([n]>(0))" }
}
`,
			want: []string{"dbo.u t_check: ([m]>(0))", "dbo.t t_check_2 derived: ([n]>(0))"},
		},
		{
			name: "a name a table of another schema declares",
			source: `schema "dbo" {}
schema "app" {}
table "u" {
  schema = schema.app
  column "m" { type = int }
  check "t_check" { expr = "([m]>(0))" }
}
table "t" {
  schema = schema.dbo
  column "n" { type = int }
  check { expr = "([n]>(0))" }
}
`,
			want: []string{"app.u t_check: ([m]>(0))", "dbo.t t_check derived: ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(t.Context(), []byte(test.source), "schema.hcl")

			c.Assert(err, qt.IsNil)
			var got []string
			for _, constraint := range db.Constraints {
				derived := map[bool]string{true: " derived"}[constraint.NameDerived]
				got = append(got, constraint.Table+" "+constraint.Name+derived+": "+constraint.CheckExpression)
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestParseEmptyLiteralDefault(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "name" {
    type = varchar(255)
    default = ""
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].Default, qt.Equals, "")
	c.Assert(db.Fields[0].DefaultSet, qt.IsTrue)
	c.Assert(db.Fields[0].DefaultExpr, qt.Equals, "")
}

func TestParseBracketQuotedColumnReferences(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "email,normalized" {
    type = text
  }
  index "idx_users_email_normalized" {
    columns = [column["email,normalized"]]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Indexes, qt.HasLen, 1)
	c.Assert(db.Indexes[0].Fields, qt.DeepEquals, []string{"email,normalized"})
}

func TestParseGeneratedColumns(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "slug" {
    type = text
    as = "lower(name)"
  }
  column "name_key" {
    type = text
    as {
      expr = "lower(name)"
      type = STORED
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 2)
	c.Assert(db.Fields[0].GeneratedExpression, qt.Equals, "lower(name)")
	c.Assert(db.Fields[0].GeneratedKind, qt.Equals, "")
	c.Assert(db.Fields[1].GeneratedExpression, qt.Equals, "lower(name)")
	c.Assert(db.Fields[1].GeneratedKind, qt.Equals, "STORED")
}

func TestParseIdentityColumn(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "id" {
    type = int
    null = false
    identity {
      generated = ALWAYS
      start = 10
      increment = 5
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].AutoInc, qt.IsTrue)
	c.Assert(db.Fields[0].IdentityGeneration, qt.Equals, "ALWAYS")
	c.Assert(db.Fields[0].IdentityStart, qt.Equals, "10")
	c.Assert(db.Fields[0].IdentityIncrement, qt.Equals, "5")
}

func TestParseIdentityColumnDefaultsGeneration(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "id" {
    type = int
    identity {
      start = 100
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].AutoInc, qt.IsTrue)
	c.Assert(db.Fields[0].IdentityGeneration, qt.Equals, "BY_DEFAULT")
	c.Assert(db.Fields[0].IdentityStart, qt.Equals, "100")
}

func TestParseIdentityColumnRejectsUnsupportedAttrs(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "id" {
    type = int
    identity {
      generated = ALWAYS
      cache = 10
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*unsupported column identity attribute "cache".*`)
}

func TestParseIdentityColumnRejectsInvalidGeneration(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "id" {
    type = int
    identity {
      generated = SOMETIMES
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*unsupported identity generated value "SOMETIMES".*`)
}

func TestParseColumnOnUpdateExpression(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "updated_at" {
    null      = false
    type      = timestamp(6)
    default   = sql("CURRENT_TIMESTAMP(6)")
    on_update = sql("CURRENT_TIMESTAMP(6)")
  }
}
`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 1)
	c.Assert(db.Fields[0].DefaultExpr, qt.Equals, "CURRENT_TIMESTAMP(6)")
	c.Assert(db.Fields[0].Overrides, qt.DeepEquals, map[string]map[string]string{
		"mysql": {"on_update": "CURRENT_TIMESTAMP(6)"}, "mariadb": {"on_update": "CURRENT_TIMESTAMP(6)"}})
}

func TestParseRejectsInvalidGeneratedColumnForms(t *testing.T) {
	tests := []struct {
		name  string
		hcl   string
		match string
	}{
		{
			name: "as attribute and block",
			hcl: `
table "users" {
  column "slug" {
    type = text
    as = "lower(name)"
    as {
      expr = "lower(name)"
    }
  }
}
`,
			match: `.*column cannot mix as attribute with as block.*`,
		},
		{
			name: "as block without expr",
			hcl: `
table "users" {
  column "slug" {
    type = text
    as {
      type = STORED
    }
  }
}
`,
			match: `.*column as block requires expr.*`,
		},
		{
			name: "unsupported as block attribute",
			hcl: `
table "users" {
  column "slug" {
    type = text
    as {
      expr = "lower(name)"
      unknown = true
    }
  }
}
`,
			match: `.*unsupported column as attribute "unknown".*`,
		},
		{
			name: "unsupported column block",
			hcl: `
table "users" {
  column "slug" {
    type = text
    generated {
      expr = "lower(name)"
    }
  }
}
`,
			match: `.*unsupported column block "generated".*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := atlashcl.Parse(t.Context(), []byte(test.hcl), "schema.hcl")
			c.Assert(err, qt.ErrorMatches, test.match)
		})
	}
}

func TestParseRejectsUnsupportedSchemaAttributes(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
schema "main" {
  owner = "app"
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*unsupported schema attribute "owner".*`)
}

func TestParseRejectsIndexExprPrefix(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "email" {
    type = varchar(255)
  }
  index "idx_users_email" {
    on {
      expr = "lower(email)"
      prefix = 32
    }
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*index on prefix requires column.*`)
}

func TestParseRejectsInvalidIndexParts(t *testing.T) {
	tests := []struct {
		name  string
		part  string
		match string
	}{
		{
			name: "missing column and expr",
			part: `
    on {
      desc = true
    }`,
			match: `.*index on block requires column or expr.*`,
		},
		{
			name: "column and expr together",
			part: `
    on {
      column = column.email
      expr = "lower(email)"
    }`,
			match: `.*index on block cannot set both column and expr.*`,
		},
		{
			name: "non-bool desc",
			part: `
    on {
      column = column.email
      desc = "true"
    }`,
			match: `.*index on attribute "desc" must be a bool.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "email" {
    type = varchar(255)
  }
  index "idx_users_email" {`+test.part+`
  }
}
`), "schema.hcl")
			c.Assert(err, qt.ErrorMatches, test.match)
		})
	}
}

func TestParseRejectsForeignKeyWithUnknownLocalColumn(t *testing.T) {
	c := qt.New(t)

	_, err := atlashcl.Parse(t.Context(), []byte(`
table "users" {
  column "id" {
    type = int
  }
}

table "posts" {
  column "id" {
    type = int
  }
  foreign_key "owner_id" {
    columns = [column.owner_id]
    ref_columns = [table.users.column.id]
  }
}
`), "schema.hcl")
	c.Assert(err, qt.ErrorMatches, `.*foreign_key "owner_id" references unknown local column "owner_id".*`)
}

func TestParsePostgreSQLSchemaObjects(t *testing.T) {
	c := qt.New(t)

	db, err := parseWithOwners(t.Context(), []byte(`
schema "public" {}

extension "pg_trgm" {
  version = "1.6"
  comment = "trigram search"
}

role "app_user" {
  login   = true
  inherit = true
  comment = "application role"
}

table "users" {
  schema = schema.public

  column "id" {
    type = int
  }

  row_security {
    enabled = true
  }
}

function "get_tenant" {
  schema     = schema.public
  lang       = SQL
  arg "tenant_id" {
    type = text
  }
  return     = text
  security   = DEFINER
  volatility = STABLE
  as         = "SELECT $1"
  comment    = "tenant helper"
}

view "active_users" {
  schema       = schema.public
  as           = "SELECT id FROM users"
  check_option = LOCAL
  comment      = "active users"
}

materialized "user_stats" {
  schema  = schema.public
  as      = "SELECT count(*) FROM users"
  comment = "user stats"
}

trigger "users_set_updated_at" {
  on = table.users
  before {
    update = true
  }
  for     = ROW
  as      = "NEW.updated_at = now(); RETURN NEW;"
  comment = "timestamp trigger"
}

policy "users_tenant_policy" {
  on      = table.users
  for     = ALL
  to      = [role.app_user, CURRENT_USER, "adhoc_role"]
  using   = "true"
  check   = "true"
  comment = "tenant policy"
}

permission {
  to         = role.app_user
  for        = table.users
  privileges = [SELECT, INSERT]
  grantable  = true
  comment    = "table grant"
}

permission {
  to         = PUBLIC
  for        = schema.public
  privileges = [USAGE]
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(ownedExtensions(c, db), qt.HasLen, 1)
	c.Assert(ownedExtensions(c, db)[0].Version, qt.Equals, "1.6")
	c.Assert(db.Roles, qt.HasLen, 1)
	c.Assert(db.Roles[0].Login, qt.IsTrue)
	c.Assert(db.Functions, qt.HasLen, 1)
	c.Assert(db.Functions[0].Name, qt.Equals, "public.get_tenant")
	c.Assert(db.Functions[0].Parameters, qt.Equals, "tenant_id text")
	c.Assert(db.Functions[0].Security, qt.Equals, "DEFINER")
	c.Assert(db.Views, qt.HasLen, 1)
	c.Assert(db.Views[0].Name, qt.Equals, "public.active_users")
	c.Assert(db.Views[0].WithCheck, qt.IsTrue)
	c.Assert(db.MaterializedViews, qt.HasLen, 1)
	c.Assert(db.MaterializedViews[0].Name, qt.Equals, "public.user_stats")
	c.Assert(db.Triggers, qt.HasLen, 1)
	c.Assert(db.Triggers[0].Event, qt.Equals, "UPDATE")
	c.Assert(slices.Collect(maps.Keys(ownerSwitches(c, db))), qt.DeepEquals, []string{"public.users"})
	// A role reference and a string are names, kept exactly; a bare keyword is
	// the keyword.
	c.Assert(ownerPolicies(c, db)["public.users.users_tenant_policy"].Roles, qt.DeepEquals, []pgpolicy.RoleSelector{
		{Name: "app_user"}, {Keyword: pgpolicy.CurrentUser}, {Name: "adhoc_role"},
	})
	c.Assert(db.Grants, qt.HasLen, 2)
	tableGrant := grantByTable(db.Grants, "users")
	c.Assert(tableGrant.Privileges, qt.DeepEquals, []string{"SELECT", "INSERT"})
	c.Assert(tableGrant.WithOption, qt.IsTrue)
	schemaGrant := grantBySchema(db.Grants, "public")
	c.Assert(schemaGrant.Role, qt.Equals, "PUBLIC")
}

func TestParseExtensionSchema(t *testing.T) {
	c := qt.New(t)

	db, err := parseWithOwners(t.Context(), []byte(`
schema "extensions" {}
extension "pg_trgm" {
  schema = schema.extensions
}
`), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(ownedExtensions(c, db), qt.DeepEquals, []declaredExtension{{Name: "pg_trgm", Schema: "extensions"}})
}

func TestParseExtensionSchemaPlacementForms(t *testing.T) {
	tests := []struct {
		name       string
		prefix     string
		expression string
		want       string
	}{
		{name: "string literal", expression: `"Extension Store"`, want: "Extension Store"},
		{
			name: "evaluated string literal",
			prefix: `
variable "target" {
  type    = string
  default = "extensions"
}
`,
			expression: `"${var.target}"`,
			want:       "extensions",
		},
		{name: "exact traversal", expression: `schema.extensions`, want: "extensions"},
		{name: "indexed exact traversal", expression: `schema["Extension Store"]`, want: "Extension Store"},
		{name: "whitespace-only string literal", expression: `" "`, want: " "},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := parseWithOwners(t.Context(), fmt.Appendf(nil, `%s
extension "pg_trgm" {
  schema = %s
}
`, test.prefix, test.expression), "schema.hcl")

			c.Assert(err, qt.IsNil)
			c.Assert(ownedExtensions(c, db), qt.DeepEquals, []declaredExtension{{Name: "pg_trgm", Schema: test.want}})
		})
	}
}

func TestParseExtensionRejectsNonSchemaPlacementExpressions(t *testing.T) {
	tests := []struct {
		name   string
		prefix string
		expr   string
	}{
		{name: "table traversal", expr: `table.users`},
		{
			name: "variable traversal",
			prefix: `
variable "target" {
  type    = string
  default = "extensions"
}
`,
			expr: `var.target`,
		},
		{name: "over-qualified schema traversal", expr: `schema.extensions.extra`},
		{name: "raw SQL call", expr: `sql("extensions")`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := parseWithOwners(t.Context(), fmt.Appendf(nil, `%s
extension "pg_trgm" {
  schema = %s
}
`, test.prefix, test.expr), "schema.hcl")

			c.Assert(err, qt.ErrorMatches, `.*extension attribute "schema" must be a string template or exact schema reference.*`)
		})
	}
}

func TestParseRejectsIncompleteSchemaObjects(t *testing.T) {
	tests := []struct {
		name  string
		input string
		match string
	}{
		{
			name: "function missing body",
			input: `
function "missing_body" {
  lang = SQL
}`,
			match: `.*function "missing_body" requires as.*`,
		},
		{
			name: "permission on a function without its argument types",
			input: `
permission {
  to         = role.app_user
  for        = function.get_tenant
  privileges = [EXECUTE]
}`,
			match: `.*permission on function get_tenant needs args, its argument types: a routine's identity includes them.*`,
		},
		{
			name: "permission missing privileges",
			input: `
permission {
  to  = role.app_user
  for = table.users
}`,
			match: `.*permission requires privileges.*`,
		},
		{
			name: "permission non-bool grantable",
			input: `
permission {
  to         = role.app_user
  for        = table.users
  privileges = [SELECT]
  grantable  = "true"
}`,
			match: `.*permission attribute "grantable" must be a bool.*`,
		},
		{
			name: "role non-bool superuser",
			input: `
role "app_user" {
  superuser = "true"
}`,
			match: `.*role attribute "superuser" must be a bool.*`,
		},
		{
			name: "row_security non-bool enabled",
			input: `
table "users" {
  column "id" {
    type = int
  }
  row_security {
    enabled = "true"
  }
}`,
			match: `.*row_security attribute "enabled" must be a bool.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := parseWithOwners(t.Context(), []byte(test.input), "schema.hcl")
			c.Assert(err, qt.ErrorMatches, test.match)
		})
	}
}

func tableByName(tables []schemamodel.Table, name string) schemamodel.Table {
	for _, table := range tables {
		if table.Name == name {
			return table
		}
	}
	return schemamodel.Table{}
}

func fieldByName(fields []schemamodel.Field, structName, name string) schemamodel.Field {
	for _, field := range fields {
		if field.StructName == structName && field.Name == name {
			return field
		}
	}
	return schemamodel.Field{}
}

func constraintByName(constraints []schemamodel.Constraint, name string) schemamodel.Constraint {
	for _, constraint := range constraints {
		if constraint.Name == name {
			return constraint
		}
	}
	return schemamodel.Constraint{}
}

func grantByTable(grants []schemamodel.Grant, table string) schemamodel.Grant {
	for _, grant := range grants {
		if grant.OnTable == table || strings.HasSuffix(grant.OnTable, "."+table) {
			return grant
		}
	}
	return schemamodel.Grant{}
}

func grantBySchema(grants []schemamodel.Grant, schema string) schemamodel.Grant {
	for _, grant := range grants {
		if grant.OnSchema == schema {
			return grant
		}
	}
	return schemamodel.Grant{}
}
