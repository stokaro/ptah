package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgtype"
)

// recordedFunction, recordedType and recordedSequence name an object of
// public on one side of a dependency the database records.
func recordedFunction(name, arguments string) catalog.DependencyObject {
	return catalog.DependencyObject{Kind: catalog.DependencyFunction, Schema: "public", Name: name, Arguments: arguments}
}

func recordedType(name string) catalog.DependencyObject {
	return catalog.DependencyObject{Kind: catalog.DependencyType, Schema: "public", Name: name}
}

func recordedSequence(name string) catalog.DependencyObject {
	return catalog.DependencyObject{Kind: catalog.DependencySequence, Schema: "public", Name: name}
}

// recordedExpressionNeeds is a PostgreSQL read of public with what the
// database records that u needs, as pg_depend gives it: idxfn(i integer),
// which an expression index calls, polfn, which a policy calls, predfn,
// which a partial-index predicate calls, the sequence useq, which a default
// draws from, the domains d2 and d3 and the composite type pair, which
// columns have. In turn d2 needs its base domain d1, d3 needs domchk, which
// its check calls, and pair needs the enum mood, which an attribute has.
// Beside them are the overload idxfn(i bigint), the function dflt, which a
// default spells in its text though the database records no dependency on
// it, and the domain other_dom: no object kept needs any of them.
func recordedExpressionNeeds() *catalog.Database {
	return &catalog.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "public", "d1"), Value: &pgtype.ObservedDomain{BaseType: "integer"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "public", "d2"), Value: &pgtype.ObservedDomain{BaseType: "d1"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "public", "d3"), Value: &pgtype.ObservedDomain{BaseType: "integer", Check: "domchk(VALUE)"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "public", "other_dom"), Value: &pgtype.ObservedDomain{BaseType: "integer"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "public", "pair"), Value: &pgtype.ObservedComposite{
				Attributes: []pgtype.Attribute{{Name: "a", Type: "integer"}, {Name: "m", Type: "mood"}},
			}},
		)),
		FeatureCoverage: must.Must(pgtype.CompleteCoverage(schemaext.Observed)),
		Tables: []catalog.Table{
			{Schema: "public", Name: "u", Columns: []catalog.Column{
				{Name: "id", DataType: "integer"}, {Name: "c", DataType: "integer"},
				{Name: "d2", DataType: "integer", UDTName: "int4", DomainName: "d2", DomainSchema: "public", FormattedType: "d2"},
				{Name: "d3", DataType: "integer", UDTName: "int4", DomainName: "d3", DomainSchema: "public", FormattedType: "d3"},
				{Name: "p", DataType: "USER-DEFINED", UDTName: "pair", UDTSchema: "public"},
				{Name: "s", DataType: "bigint", ColumnDefault: new("nextval('public.useq'::regclass)")},
				{Name: "f", DataType: "integer", ColumnDefault: new("public.dflt()")},
			}},
			{Schema: "public", Name: "v", Columns: intColumns("id")},
		},
		Indexes: []catalog.Index{
			{Schema: "public", TableName: "u", Name: "u_idx", Definition: "CREATE INDEX u_idx ON public.u USING btree (public.idxfn(c))"},
			{Schema: "public", TableName: "u", Name: "u_pidx", Columns: []string{"c"},
				Definition: "CREATE INDEX u_pidx ON public.u USING btree (c) WHERE public.predfn(c)", Condition: "public.predfn(c)"},
		},
		Sequences: []catalog.Sequence{{Schema: "public", Name: "useq", DataType: "bigint"}},
		Enums:     []catalog.Enum{{Name: "mood", Values: []string{"a"}}},
		Functions: []catalog.Function{
			{Schema: "public", Name: "idxfn", Parameters: "i integer", Returns: "integer", Language: "sql", Body: "SELECT i", IdentityArguments: new("i integer")},
			{Schema: "public", Name: "idxfn", Parameters: "i bigint", Returns: "bigint", Language: "sql", Body: "SELECT i", IdentityArguments: new("i bigint")},
			{Schema: "public", Name: "polfn", Returns: "boolean", Language: "sql", Body: "SELECT true", IdentityArguments: new("")},
			{Schema: "public", Name: "predfn", Parameters: "i integer", Returns: "boolean", Language: "sql", Body: "SELECT i > 0", IdentityArguments: new("i integer")},
			{Schema: "public", Name: "domchk", Parameters: "i integer", Returns: "boolean", Language: "sql", Body: "SELECT i > 0", IdentityArguments: new("i integer")},
			{Schema: "public", Name: "dflt", Returns: "integer", Language: "sql", Body: "SELECT 1", IdentityArguments: new("")},
		},
		Dependencies: map[catalog.DependencyObject][]catalog.DependencyObject{
			{Kind: catalog.DependencyTable, Schema: "public", Name: "u"}: {
				recordedFunction("idxfn", "i integer"), recordedFunction("polfn", ""), recordedFunction("predfn", "i integer"),
				recordedSequence("useq"), recordedType("d2"), recordedType("d3"), recordedType("pair"),
			},
			recordedType("d2"):   {recordedType("d1")},
			recordedType("d3"):   {recordedFunction("domchk", "i integer")},
			recordedType("pair"): {recordedType("mood")},
		},
	}
}

// TestCompareWithDatabaseInfo_KeepsWhatTheDatabaseRecordsABlockedTableNeeds
// keeps each object the database records u needs, and each object those need
// in turn, and keeps a function by the overload the record names. PostgreSQL
// refuses each of those drops while u stands. The text of u's expressions is
// not read once the database answered, so dflt, which a default spells and
// nothing depends on, is dropped with the overload idxfn(i bigint) and the
// domain nothing needs.
func TestCompareWithDatabaseInfo_KeepsWhatTheDatabaseRecordsABlockedTableNeeds(t *testing.T) {
	c := qt.New(t)
	desired := onlyV("public")
	desired.FeatureCoverage = must.Must(pgtype.CompleteCoverage(schemaext.Desired))

	diff := compareBlockingU(c, platform.Postgres, "public", desired, recordedExpressionNeeds())

	blocker := catalog.SelectionBlocker{Object: "column public.u.c", Cause: catalog.SelectionExcluded, Pattern: "u"}
	c.Assert(diff.RemovalsBlocked, qt.DeepEquals, []difftypes.BlockedRemoval{
		{Kind: difftypes.BlockedTable, Name: "public.u", BlockedBy: blocker},
		{Kind: difftypes.BlockedDomain, Name: "public.d1", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedDomain, Name: "public.d2", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedDomain, Name: "public.d3", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedFunction, Name: "public.domchk", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedFunction, Name: "public.idxfn", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedFunction, Name: "public.polfn", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedFunction, Name: "public.predfn", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedSequence, Name: "public.useq", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedType, Name: "mood", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedType, Name: "public.pair", BlockedBy: blocker, NeededBy: "public.u"},
	})
	c.Assert(diff.FunctionsRemoved.Names(), qt.DeepEquals, []string{"public.dflt", "public.idxfn"})
	c.Assert(diff.SequencesRemoved, qt.HasLen, 0)
	c.Assert(diff.EnumsRemoved, qt.HasLen, 0)
	c.Assert(featureChangeNames(diff), qt.DeepEquals, []string{"other_dom"})
}

// TestCompareWithDatabaseInfo_ComparesWhatTheDesiredSchemaNamesForARecord
// leaves the function and the types the desired schema declares in the
// comparison, though the database records u needs them: taken out, each
// would read as missing and the plan would create it again. What only they
// need is not kept either.
func TestCompareWithDatabaseInfo_ComparesWhatTheDesiredSchemaNamesForARecord(t *testing.T) {
	c := qt.New(t)
	desired := onlyV("public")
	desired.FeatureObjects = must.Must(schemaext.NewObjects(
		schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "public", "d3"), Value: &pgtype.DesiredDomain{BaseType: "INTEGER", Checks: []pgtype.DomainCheck{{Expression: "domchk(VALUE)"}}}},
		schemaext.Object{Ref: pgtype.Ref(pgtype.CompositeKind, "public", "pair"), Value: &pgtype.DesiredComposite{
			Attributes: []pgtype.Attribute{{Name: "a", Type: "integer"}, {Name: "m", Type: "mood"}},
		}},
	))
	desired.FeatureCoverage = must.Must(pgtype.CompleteCoverage(schemaext.Desired))
	desired.Enums = []schemamodel.Enum{{Name: "mood", Values: []string{"a"}}}
	desired.Functions = []schemamodel.Function{
		{Name: "public.polfn", Returns: "boolean", Language: "sql", Body: "SELECT true"},
		{Name: "public.domchk", Parameters: "i integer", Returns: "boolean", Language: "sql", Body: "SELECT i > 0"},
	}

	diff := compareBlockingU(c, platform.Postgres, "public", desired, recordedExpressionNeeds())

	names := make([]string, 0, len(diff.RemovalsBlocked))
	for _, removal := range diff.RemovalsBlocked {
		names = append(names, removal.Name)
	}
	c.Assert(names, qt.DeepEquals, []string{"public.u", "public.d1", "public.d2", "public.idxfn", "public.predfn", "public.useq"})
	c.Assert(diff.FunctionsAdded, qt.HasLen, 0)
	c.Assert(diff.EnumsAdded, qt.HasLen, 0)
}

// expressionsOnlyNeeds is a PostgreSQL read of public that recorded no
// dependencies, as a CockroachDB read records none: u has an expression
// index calling idxfn, a partial index whose predicate calls predfn, and a
// policy calling polfn. Beside them is other_fn, which nothing calls.
func expressionsOnlyNeeds() *catalog.Database {
	read := recordedExpressionNeeds()
	read.Dependencies = nil
	read.FeatureObjects = must.Must(schemaext.NewObjects(schemaext.Object{
		Ref:   pgpolicy.PolicyRef("public", "u", "u_pol"),
		Value: &pgpolicy.ObservedPolicy{Command: pgpolicy.CommandAll, Roles: []pgpolicy.RoleSelector{{Keyword: pgpolicy.Public}}, Using: new("public.polfn()")},
	}))
	read.FeatureCoverage = must.Must(pgpolicy.CompleteCoverage(schemaext.Observed))
	read.Tables[0].Columns = intColumns("id", "c")
	read.Functions = []catalog.Function{
		{Schema: "public", Name: "idxfn", Parameters: "i integer", Returns: "integer", Language: "sql", Body: "SELECT i", IdentityArguments: new("i integer")},
		{Schema: "public", Name: "idxfn", Parameters: "i bigint", Returns: "bigint", Language: "sql", Body: "SELECT i", IdentityArguments: new("i bigint")},
		{Schema: "public", Name: "polfn", Returns: "boolean", Language: "sql", Body: "SELECT true", IdentityArguments: new("")},
		{Schema: "public", Name: "predfn", Parameters: "i integer", Returns: "boolean", Language: "sql", Body: "SELECT i > 0", IdentityArguments: new("i integer")},
		{Schema: "public", Name: "other_fn", Returns: "integer", Language: "sql", Body: "SELECT 1", IdentityArguments: new("")},
	}
	read.Sequences, read.Enums = nil, nil
	return read
}

// TestCompareWithDatabaseInfo_KeepsWhatTheExpressionsOfABlockedTableCall
// keeps, on a read that recorded no dependencies, every overload of each
// function an index or a policy of u calls by name, and still drops the
// function nothing calls.
func TestCompareWithDatabaseInfo_KeepsWhatTheExpressionsOfABlockedTableCall(t *testing.T) {
	c := qt.New(t)
	desired := onlyV("public")
	desired.FeatureCoverage = must.Must(pgpolicy.CompleteCoverage(schemaext.Desired))

	diff := compareBlockingU(c, platform.Postgres, "public", desired, expressionsOnlyNeeds())

	blocker := catalog.SelectionBlocker{Object: "column public.u.c", Cause: catalog.SelectionExcluded, Pattern: "u"}
	c.Assert(diff.RemovalsBlocked, qt.DeepEquals, []difftypes.BlockedRemoval{
		{Kind: difftypes.BlockedTable, Name: "public.u", BlockedBy: blocker},
		{Kind: difftypes.BlockedFunction, Name: "public.idxfn", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedFunction, Name: "public.polfn", BlockedBy: blocker, NeededBy: "public.u"},
		{Kind: difftypes.BlockedFunction, Name: "public.predfn", BlockedBy: blocker, NeededBy: "public.u"},
	})
	c.Assert(diff.FunctionsRemoved.Names(), qt.DeepEquals, []string{"public.other_fn"})
}
