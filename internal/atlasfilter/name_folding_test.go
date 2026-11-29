package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/mysqlname"
)

// A MySQL or MariaDB server started with lower_case_table_names 1 or 2 reads
// M_SALES and m_sales as one database, and T and t as one table. On such a
// server a selector meets a name without regard to letter case, as --schemas
// does; elsewhere it meets the name as written (stokaro/ptah#6854).

// foldingServer is a whole-server read holding m_sales.t, m_sales.w, m_other.t
// and m_s.t, as a server that folds names stores them.
func foldingServer() *catalog.Database {
	return &catalog.Database{
		Schemas: []catalog.Schema{{Name: "m_sales"}, {Name: "m_other"}, {Name: "m_s"}},
		Tables: []catalog.Table{
			{Schema: "m_sales", Name: "t"}, {Schema: "m_sales", Name: "w"}, {Schema: "m_other", Name: "t"}, {Schema: "m_s", Name: "t"},
		},
	}
}

// qualifiedReadNames lists the tables a filtered read keeps, qualified.
func qualifiedReadNames(database *catalog.Database) []string {
	names := make([]string, 0, len(database.Tables))
	for _, table := range database.Tables {
		names = append(names, table.Schema+"."+table.Name)
	}
	return names
}

// wholeServerScope is the scope of a whole-server run on a server whose
// folding is folding, with exclude as its only selector.
func wholeServerScope(folding catalog.NameFolding, exclude string) atlasfilter.Scope {
	return atlasfilter.Scope{
		Selections: ownerSelections(), Exclude: []string{exclude}, RealmRelativePatterns: true, Dialect: "mysql", NameFolding: folding,
	}
}

func TestScope_ExcludeOnAServerThatFoldsNames_HappyPath(t *testing.T) {
	tests := []struct {
		name, exclude string
		want          []string
	}{
		{name: "the database in upper case", exclude: "M_SALES.t", want: []string{"m_sales.w", "m_other.t", "m_s.t"}},
		{name: "the table in upper case", exclude: "m_sales.T", want: []string{"m_sales.w", "m_other.t", "m_s.t"}},
		{name: "a glob in upper case", exclude: "M_*.T", want: []string{"m_sales.w"}},
		{name: "a character class in upper case", exclude: "M_[O]THER", want: []string{"m_sales.t", "m_sales.w", "m_s.t"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			scoped, report, err := atlasfilter.ScopeDatabaseReport(foldingServer(), wholeServerScope(catalog.NameFoldingFolds, test.exclude))

			c.Assert(err, qt.IsNil)
			c.Assert(qualifiedReadNames(scoped), qt.ContentEquals, test.want)
			c.Assert(report.Unmatched, qt.HasLen, 0)
		})
	}
}

// TestScope_ExcludeOnAServerThatFoldsNames_FailurePath keeps what the fold
// does not join: a server that keeps names apart by case, one no connection
// read, and the long s, which lower-cases to itself and is not s.
func TestScope_ExcludeOnAServerThatFoldsNames_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		folding catalog.NameFolding
		exclude string
	}{
		{name: "a server that keeps names apart", folding: catalog.NameFoldingExact, exclude: "M_SALES.t"},
		{name: "a server no connection read", folding: catalog.NameFoldingUnknown, exclude: "m_sales.T"},
		{name: "the long s", folding: catalog.NameFoldingFolds, exclude: "M_ſ.t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			scoped, report, err := atlasfilter.ScopeDatabaseReport(foldingServer(), wholeServerScope(test.folding, test.exclude))

			c.Assert(err, qt.IsNil)
			c.Assert(qualifiedReadNames(scoped), qt.ContentEquals, []string{"m_sales.t", "m_sales.w", "m_other.t", "m_s.t"})
			c.Assert(report.Unmatched, qt.DeepEquals, []string{test.exclude})
		})
	}
}

// TestScope_ExcludeOnAServerThatFoldsNames_GeneratedSide leaves the same
// table out of a desired schema that spells it in another case than the
// selector.
func TestScope_ExcludeOnAServerThatFoldsNames_GeneratedSide(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Tables: []schemamodel.Table{
		{StructName: "t", Name: "T", Schema: "M_Sales"}, {StructName: "w", Name: "w", Schema: "M_Sales"},
	}}

	scoped, report, err := atlasfilter.ExcludeGeneratedScopeReport(desired, wholeServerScope(catalog.NameFoldingFolds, "m_sales.t"))

	c.Assert(err, qt.IsNil)
	c.Assert(keptGeneratedNames(scoped), qt.DeepEquals, []string{"w"})
	c.Assert(report.Unmatched, qt.HasLen, 0)
}

// TestScope_IncludeOnAServerThatFoldsNames selects a table spelled in
// another case than the server stores it in, through a URL that names the
// database.
func TestScope_IncludeOnAServerThatFoldsNames(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{Tables: []catalog.Table{{Schema: "m_sales", Name: "t"}, {Schema: "m_sales", Name: "w"}}}
	scope := atlasfilter.Scope{
		Selections: ownerSelections(), Include: []string{"T"}, DefaultSchema: "m_sales", Dialect: "mysql", NameFolding: catalog.NameFoldingFolds,
	}

	scoped, err := atlasfilter.ScopeDatabase(read, scope)

	c.Assert(err, qt.IsNil)
	c.Assert(readTableNames(scoped), qt.DeepEquals, []string{"t"})
}

// TestExclusion_OnAServerThatFoldsNames takes the folding from the
// connection's naming, as a migration comparison does.
func TestExclusion_OnAServerThatFoldsNames(t *testing.T) {
	c := qt.New(t)
	exclusion, err := atlasfilter.NewExclusion(builtintest.Runtime(), []string{"M_SALES.T"})
	c.Assert(err, qt.IsNil)
	naming := atlasfilter.ConnectionNaming(catalog.ServerInfo{
		Dialect: "mysql", URL: "mysql://localhost:3306/", NameFolding: catalog.NameFoldingFolds,
	})

	observed, report, observedErr := exclusion.Observed(foldingServer(), naming)

	c.Assert(observedErr, qt.IsNil)
	c.Assert(qualifiedReadNames(observed), qt.ContentEquals, []string{"m_sales.w", "m_other.t", "m_s.t"})
	c.Assert(report.Unmatched, qt.HasLen, 0)
}

// TestScopeResources_OnAServerThatFoldsNames meets the table a cleanup
// selects or excludes in another case than the server stores it in.
func TestScopeResources_OnAServerThatFoldsNames(t *testing.T) {
	tests := []struct {
		name             string
		include, exclude []string
		want             []bool
	}{
		{name: "exclude", exclude: []string{"T"}, want: []bool{false, true}},
		{name: "include", include: []string{"T"}, want: []bool{true, false}},
	}
	resources := []atlasfilter.Resource{
		{Types: []string{"table"}, Schema: "m_sales", Name: "t"}, {Types: []string{"table"}, Schema: "m_sales", Name: "w"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scope := atlasfilter.Scope{
				Selections: ownerSelections(), Include: test.include, Exclude: test.exclude, DefaultSchema: "m_sales",
				NameFolding: catalog.NameFoldingFolds,
			}

			selected, err := atlasfilter.ScopeResources(resources, scope)

			c.Assert(err, qt.IsNil)
			c.Assert(selected, qt.DeepEquals, test.want)
		})
	}
}

// sharpSServer is a read of m_sales holding ß, ẞ and w, as a server that
// folds names stores them: its case table keeps the capital sharp s as it is
// (measured on MySQL 8.4.13 and 26.10.0 and MariaDB 11.8.9 and 12.3.3).
func sharpSServer() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{
		{Schema: "m_sales", Name: "ß"}, {Schema: "m_sales", Name: "ẞ"}, {Schema: "m_sales", Name: "w"},
	}}
}

// sharpSScope is the scope of a run on the URL's database m_sales of a server
// that folds names.
func sharpSScope(include, exclude []string) atlasfilter.Scope {
	return atlasfilter.Scope{
		Selections: ownerSelections(), Include: include, Exclude: exclude, DefaultSchema: "m_sales", Dialect: "mysql",
		NameFolding: catalog.NameFoldingFolds,
	}
}

// TestScope_OnAServerThatFoldsNames_ServersCaseTable meets a name as the
// server lowers it, and not as Go's case table does: Go lowers ẞ to ß, and a
// selector lowered that way meets both tables, so `--include ß` would keep ẞ
// in scope and the plan would drop it.
func TestScope_OnAServerThatFoldsNames_ServersCaseTable(t *testing.T) {
	tests := []struct {
		name             string
		include, exclude []string
		want             []string
	}{
		{name: "include the sharp s", include: []string{"ß"}, want: []string{"ß"}},
		{name: "include the capital sharp s", include: []string{"ẞ"}, want: []string{"ẞ"}},
		{name: "exclude the sharp s", exclude: []string{"ß"}, want: []string{"ẞ", "w"}},
		{name: "include W", include: []string{"W"}, want: []string{"w"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			scoped, err := atlasfilter.ScopeDatabase(sharpSServer(), sharpSScope(test.include, test.exclude))

			c.Assert(err, qt.IsNil)
			c.Assert(readTableNames(scoped), qt.DeepEquals, test.want)
		})
	}
}

// TestScopeResources_OnAServerThatFoldsNames_ServersCaseTable is the same
// rule in a cleanup: `schema clean --include ß` drops ß and keeps ẞ.
func TestScopeResources_OnAServerThatFoldsNames_ServersCaseTable(t *testing.T) {
	c := qt.New(t)
	resources := []atlasfilter.Resource{
		{Types: []string{"table"}, Name: "ß"}, {Types: []string{"table"}, Name: "ẞ"}, {Types: []string{"table"}, Name: "w"},
	}

	selected, err := atlasfilter.ScopeResources(resources, sharpSScope([]string{"ß"}, nil))

	c.Assert(err, qt.IsNil)
	c.Assert(selected, qt.DeepEquals, []bool{true, false, false})
}

// namesakeServer is a read of m_sales holding T, t and w. A server whose case
// table Ptah models holds no such pair while it folds names; one that holds it
// lowers names by another table, as MariaDB does with tables created before a
// restart with another lower_case_table_names.
func namesakeServer() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{
		{Schema: "m_sales", Name: "T"}, {Schema: "m_sales", Name: "t"}, {Schema: "m_sales", Name: "w"},
	}}
}

// namesakeResources are the tables of [namesakeServer] as cleanup resources.
func namesakeResources() []atlasfilter.Resource {
	return []atlasfilter.Resource{
		{Types: []string{"table"}, Name: "T"}, {Types: []string{"table"}, Name: "t"}, {Types: []string{"table"}, Name: "w"},
	}
}

// TestScope_FoldedNamesakes_FailurePath refuses a folded include selector
// that meets two names the server holds apart: both existing proves the
// server does not read them as one, and matched to both, a selection keeps a
// table the selector does not name.
func TestScope_FoldedNamesakes_FailurePath(t *testing.T) {
	want := &mysqlname.FoldedNamesakeError{Selector: "t", Names: []string{"m_sales.T", "m_sales.t"}}
	message := `selector "t" meets "m_sales.T" and "m_sales.t", which the server holds as separate names although ` +
		`it folds names and reads them all as "m_sales.t": a server started with lower_case_table_names 1 or 2 holds ` +
		`such names only when the setting was raised after they were created, and a statement that names any of them ` +
		`reaches "m_sales.t", so the run is refused; drop or rename all but one of them under the setting they ` +
		`were created with, or select neither with --schemas or --include`

	t.Run("include", func(t *testing.T) {
		c := qt.New(t)

		scoped, err := atlasfilter.ScopeDatabase(namesakeServer(), sharpSScope([]string{"t"}, nil))

		var refused *mysqlname.FoldedNamesakeError
		c.Assert(err, qt.ErrorAs, &refused)
		c.Assert(refused, qt.DeepEquals, want)
		c.Assert(err, qt.ErrorMatches, message)
		c.Assert(scoped, qt.IsNil)
	})
	t.Run("cleanup", func(t *testing.T) {
		c := qt.New(t)

		selected, err := atlasfilter.ScopeResources(namesakeResources(), sharpSScope([]string{"t"}, nil))

		var refused *mysqlname.FoldedNamesakeError
		c.Assert(err, qt.ErrorAs, &refused)
		c.Assert(refused, qt.DeepEquals, want)
		c.Assert(selected, qt.IsNil)
	})
}

// TestScope_FoldedNamesakes_HappyPath applies a selector that meets neither
// name of the pair, an exclude selector that meets both and leaves both out,
// and any selector on a server that keeps names apart.
func TestScope_FoldedNamesakes_HappyPath(t *testing.T) {
	t.Run("an exclude that meets both", func(t *testing.T) {
		c := qt.New(t)

		scoped, _, err := atlasfilter.ScopeDatabaseReport(namesakeServer(), sharpSScope(nil, []string{"t"}))

		c.Assert(err, qt.IsNil)
		c.Assert(readTableNames(scoped), qt.DeepEquals, []string{"w"})
	})
	t.Run("a cleanup exclude that meets both", func(t *testing.T) {
		c := qt.New(t)

		selected, err := atlasfilter.ScopeResources(namesakeResources(), sharpSScope(nil, []string{"t"}))

		c.Assert(err, qt.IsNil)
		c.Assert(selected, qt.DeepEquals, []bool{false, false, true})
	})
	t.Run("a selector that meets neither", func(t *testing.T) {
		c := qt.New(t)

		scoped, err := atlasfilter.ScopeDatabase(namesakeServer(), sharpSScope(nil, []string{"W"}))

		c.Assert(err, qt.IsNil)
		c.Assert(readTableNames(scoped), qt.DeepEquals, []string{"T", "t"})
	})
	t.Run("a server that keeps names apart", func(t *testing.T) {
		c := qt.New(t)
		scope := sharpSScope(nil, []string{"t"})
		scope.NameFolding = catalog.NameFoldingExact

		scoped, err := atlasfilter.ScopeDatabase(namesakeServer(), scope)

		c.Assert(err, qt.IsNil)
		c.Assert(readTableNames(scoped), qt.DeepEquals, []string{"T", "w"})
	})
}
