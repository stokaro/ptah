package identifier_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
)

// oracleKeywords is the Oracle descriptor's Quoting.Keywords in the form
// Semantics.Keywords holds: upper case and sorted.
func oracleKeywords() []string {
	described, _ := platform.Lookup("oracle")
	keywords := make([]string, 0, len(described.Quoting.Keywords))
	for _, keyword := range described.Quoting.Keywords {
		keywords = append(keywords, strings.ToUpper(keyword))
	}
	slices.Sort(keywords)
	return keywords
}

func TestForDialect(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		want    identifier.Semantics
	}{
		{
			name:    "postgres",
			dialect: "postgres",
			want: identifier.Semantics{
				DefaultSchema:  "public",
				IndexNamespace: identifier.IndexNamespaceSchema,
				IndexNames:     identifier.ComparisonExact,
				TableNames:     identifier.ComparisonExact,
				ColumnNames:    identifier.ComparisonExact,
			},
		},
		{
			name:    "cockroachdb resolves in public and scopes index names to a table",
			dialect: "cockroachdb",
			want: identifier.Semantics{
				DefaultSchema:  "public",
				IndexNamespace: identifier.IndexNamespaceTable,
				IndexNames:     identifier.ComparisonExact,
				TableNames:     identifier.ComparisonExact,
				ColumnNames:    identifier.ComparisonExact,
			},
		},
		{
			name:    "sqlite",
			dialect: "sqlite",
			want: identifier.Semantics{
				DefaultSchema:  "main",
				IndexNamespace: identifier.IndexNamespaceSchema,
				IndexNames:     identifier.ComparisonASCIIInsensitive,
				TableNames:     identifier.ComparisonASCIIInsensitive,
				ColumnNames:    identifier.ComparisonASCIIInsensitive,
			},
		},
		{
			name:    "yugabytedb through an alias",
			dialect: "ysql",
			want: identifier.Semantics{
				DefaultSchema:  "public",
				IndexNamespace: identifier.IndexNamespaceSchema,
				IndexNames:     identifier.ComparisonExact,
				TableNames:     identifier.ComparisonExact,
				ColumnNames:    identifier.ComparisonExact,
			},
		},
		{
			name:    "mysql folds ASCII and leaves the rest unknown",
			dialect: "mysql",
			want: identifier.Semantics{
				ConstraintNamesPerType: true,
				IndexNamespace:         identifier.IndexNamespaceTable,
				IndexNames:             identifier.ComparisonASCIIFoldedNonASCIIUnknown,
				TableNames:             identifier.ComparisonExact,
				ColumnNames:            identifier.ComparisonASCIIFoldedNonASCIIUnknown,
			},
		},
		{
			name:    "mariadb through an alias",
			dialect: "maria",
			want: identifier.Semantics{
				ConstraintNamesPerType: true,
				IndexNamespace:         identifier.IndexNamespaceTable,
				IndexNames:             identifier.ComparisonASCIIFoldedNonASCIIUnknown,
				TableNames:             identifier.ComparisonExact,
				ColumnNames:            identifier.ComparisonASCIIFoldedNonASCIIUnknown,
			},
		},
		{
			name:    "oracle folds and scopes index names to the schema",
			dialect: "oracle",
			want: identifier.Semantics{
				IndexNamespace: identifier.IndexNamespaceSchema,
				IndexNames:     identifier.ComparisonASCIIInsensitive,
				TableNames:     identifier.ComparisonASCIIInsensitive,
				ColumnNames:    identifier.ComparisonASCIIInsensitive,
				UnquotedFold:   identifier.FoldUpper,
				BareChars:      "$#",
				LetterFirst:    true,
				Keywords:       oracleKeywords(),
			},
		},
		{
			name:    "clickhouse has the conservative rules",
			dialect: "clickhouse",
			want: identifier.Semantics{
				IndexNamespace: identifier.IndexNamespaceTable,
				IndexNames:     identifier.ComparisonExact,
				TableNames:     identifier.ComparisonExact,
				ColumnNames:    identifier.ComparisonExact,
			},
		},
		{
			name:    "an unknown dialect has the conservative rules",
			dialect: "duckdb",
			want: identifier.Semantics{
				IndexNamespace: identifier.IndexNamespaceTable,
				IndexNames:     identifier.ComparisonExact,
				TableNames:     identifier.ComparisonExact,
				ColumnNames:    identifier.ComparisonExact,
			},
		},
		{
			name:    "sqlserver is conservative offline",
			dialect: "sqlserver",
			want: identifier.Semantics{
				DefaultSchema:         "dbo",
				IndexNamespace:        identifier.IndexNamespaceTable,
				IndexNames:            identifier.ComparisonCatalogUnknown,
				TableNames:            identifier.ComparisonCatalogUnknown,
				ColumnNames:           identifier.ComparisonCatalogUnknown,
				TrailingSpacesIgnored: true,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := identifier.ForDialect(test.dialect)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestForDialect_ABareTableIsTheDefaultSchemasTable pins that a table named
// without a schema and the same table named in the default schema are one
// table offline, on every PostgreSQL-family dialect whose server resolves a
// bare name in `public` (stokaro/ptah#4065).
func TestForDialect_ABareTableIsTheDefaultSchemasTable(t *testing.T) {
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			semantics := identifier.ForDialect(dialect)

			c.Assert(semantics.QualifiedTableIdentityKey("t"), qt.Equals, semantics.QualifiedTableIdentityKey("public.t"))
			c.Assert(semantics.QualifiedTableIdentityKey("t"), qt.Not(qt.Equals), semantics.QualifiedTableIdentityKey("app.t"))
		})
	}
}

func TestForSQLServerCatalog(t *testing.T) {
	t.Run("catalog comparison requires resolved keys", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("Turkish_100_CI_AS")
		c.Assert(got.IndexNames, qt.Equals, identifier.ComparisonCatalogResolved)
		c.Assert(got.TableNames, qt.Equals, identifier.ComparisonCatalogResolved)
		c.Assert(got.ColumnNames, qt.Equals, identifier.ComparisonCatalogResolved)
		c.Assert(got.CatalogCollation, qt.Equals, "Turkish_100_CI_AS")
	})

	t.Run("server-resolved equivalence overrides Go casing", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("Turkish_100_CI_AS").
			WithResolvedNames([]identifier.ResolvedName{
				{Name: "I", Key: "I"},
				{Name: "i", Key: "i"},
				{Name: "ı", Key: "I"},
			})
		c.Assert(got.IndexIdentityKey("I"), qt.Equals, got.IndexIdentityKey("ı"))
		c.Assert(got.IndexIdentityKey("I"), qt.Not(qt.Equals), got.IndexIdentityKey("i"))
	})

	t.Run("resolved names are sorted deterministically", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
			WithResolvedNames([]identifier.ResolvedName{
				{Name: "users", Key: "users"},
				{Name: "dbo", Key: "dbo"},
			})
		c.Assert(got.ResolvedNames, qt.DeepEquals, []identifier.ResolvedName{
			{Name: "dbo", Key: "dbo"},
			{Name: "users", Key: "users"},
		})
	})
}

func TestSemanticsNormalize(t *testing.T) {
	t.Run("partial public value falls back conservatively", func(t *testing.T) {
		c := qt.New(t)
		got := (identifier.Semantics{
			CatalogCollation: "SQL_Latin1_General_CP1_CI_AS",
		}).Normalize("sqlserver")
		want := identifier.ForDialect("sqlserver")
		c.Assert(got, qt.DeepEquals, want)
	})

	t.Run("invalid enum falls back conservatively", func(t *testing.T) {
		c := qt.New(t)
		got := (identifier.Semantics{
			DefaultSchema:  "dbo",
			IndexNamespace: identifier.IndexNamespaceTable,
			IndexNames:     identifier.Comparison("invalid"),
			TableNames:     identifier.ComparisonExact,
			ColumnNames:    identifier.ComparisonExact,
		}).Normalize("sqlserver")
		want := identifier.ForDialect("sqlserver")
		c.Assert(got, qt.DeepEquals, want)
	})

	t.Run("complete catalog value is retained", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
			WithResolvedNames([]identifier.ResolvedName{
				{Name: "dbo", Key: "dbo"},
			})
		c.Assert(got.Normalize("sqlserver"), qt.DeepEquals, got)
		c.Assert(got.CatalogCollation, qt.Equals, "SQL_Latin1_General_CP1_CI_AS")
	})

	t.Run("unresolved catalog template falls back conservatively", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
			Normalize("sqlserver")
		c.Assert(got, qt.DeepEquals, identifier.ForDialect("sqlserver"))
	})

	t.Run("missing equivalence key falls back conservatively", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
			WithResolvedNames([]identifier.ResolvedName{
				{Name: "users", Key: "missing"},
			}).
			Normalize("sqlserver")
		c.Assert(got, qt.DeepEquals, identifier.ForDialect("sqlserver"))
	})

	t.Run("noncanonical equivalence key falls back conservatively", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
			WithResolvedNames([]identifier.ResolvedName{
				{Name: "Users", Key: "users"},
				{Name: "users", Key: "users"},
			}).
			Normalize("sqlserver")
		c.Assert(got, qt.DeepEquals, identifier.ForDialect("sqlserver"))
	})

	t.Run("resolved names on static semantics fall back conservatively", func(t *testing.T) {
		c := qt.New(t)
		got := identifier.ForDialect("postgres").
			WithResolvedNames([]identifier.ResolvedName{
				{Name: "users", Key: "users"},
			}).
			Normalize("postgres")
		c.Assert(got, qt.DeepEquals, identifier.ForDialect("postgres"))
	})
}

func TestSemanticsCatalogCoverage(t *testing.T) {
	c := qt.New(t)
	semantics := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
		WithResolvedNames([]identifier.ResolvedName{
			{Name: "dbo", Key: "dbo"},
			{Name: "users", Key: "users"},
		})

	c.Assert(semantics.Resolves("users"), qt.IsTrue)
	c.Assert(semantics.Resolves("orders"), qt.IsFalse)
	c.Assert(semantics.ResolvesQualifiedTable("dbo.users"), qt.IsTrue)
	c.Assert(semantics.ResolvesQualifiedTable("users"), qt.IsTrue)
	c.Assert(semantics.ResolvesQualifiedTable("dbo.orders"), qt.IsFalse)
	c.Assert(identifier.ForDialect("postgres").Resolves("anything"), qt.IsTrue)
}

func TestSemanticsEqual_IgnoresDiagnosticCatalogLabel(t *testing.T) {
	c := qt.New(t)
	left := identifier.ForSQLServerCatalog("Latin1_General_100_CI_AS").
		WithResolvedNames([]identifier.ResolvedName{
			{Name: "dbo", Key: "dbo"},
		})
	right := identifier.ForSQLServerCatalog("SQL_Latin1_General_CP1_CI_AS").
		WithResolvedNames([]identifier.ResolvedName{
			{Name: "dbo", Key: "dbo"},
		})

	c.Assert(left.Equal(right), qt.IsTrue)
}

func TestComparisonKeys(t *testing.T) {
	tests := []struct {
		name         string
		comparison   identifier.Comparison
		value        string
		wantIdentity string
		wantConflict string
	}{
		{
			name:         "exact",
			comparison:   identifier.ComparisonExact,
			value:        "IDX_Email",
			wantIdentity: "IDX_Email",
			wantConflict: "IDX_Email",
		},
		{
			name:         "ASCII insensitive",
			comparison:   identifier.ComparisonASCIIInsensitive,
			value:        "IDX_Émail",
			wantIdentity: "idx_Émail",
			wantConflict: "idx_Émail",
		},
		{
			name:         "Unicode insensitive",
			comparison:   identifier.ComparisonUnicodeInsensitive,
			value:        "IDX_Émail",
			wantIdentity: "idx_émail",
			wantConflict: "idx_émail",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.comparison.IdentityKey(test.value), qt.Equals, test.wantIdentity)
			c.Assert(test.comparison.ConflictKey(test.value), qt.Equals, test.wantConflict)
		})
	}

	t.Run("unknown catalog preserves identity and conflicts conservatively", func(t *testing.T) {
		c := qt.New(t)
		comparison := identifier.ComparisonCatalogUnknown
		c.Assert(comparison.IdentityKey("IDX_Email"), qt.Equals, "IDX_Email")
		c.Assert(
			comparison.ConflictKey("resume"),
			qt.Equals,
			comparison.ConflictKey("r\u00e9sum\u00e9"),
		)
		c.Assert(
			comparison.ConflictKey("\u304b"),
			qt.Equals,
			comparison.ConflictKey("\u30ab"),
		)
	})
}

func TestFoldLower_OnlyASCII(t *testing.T) {
	c := qt.New(t)
	c.Assert(identifier.FoldLower.Apply("OtherÄ_1\xff"), qt.Equals, "otherÄ_1\xff")
}
