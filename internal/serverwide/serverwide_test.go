package serverwide_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/readscope"
	"ptah.run/internal/serverwide"
)

// server is a read of a server that holds the profiles and collections names,
// with complete knowledge of both kinds.
func server(names ...string) *catalog.Database {
	var objects []schemaext.Object
	for _, name := range names {
		objects = append(objects,
			must.Must(chprofile.ObservedObject(name, &chprofile.Observed{})),
			must.Must(chcollection.ObservedObject(name, &chcollection.Observed{Items: []chcollection.Held{{Key: "host"}}})))
	}
	complete := schemaext.Knowledge{State: schemaext.Complete}
	known := must.Must(chprofile.Coverage(schemaext.Observed, complete, nil))
	return &catalog.Database{
		Tables:          []catalog.Table{{Name: "t"}},
		FeatureObjects:  must.Must(schemaext.NewObjects(objects...)),
		FeatureCoverage: must.Must(known.Combine(must.Must(chcollection.Coverage(schemaext.Observed, complete, nil)))),
	}
}

func kinds() []schemaext.ServerObjectKind { return builtintest.Runtime().Codecs().ServerObjectKinds() }

func refs(database *catalog.Database) []string {
	names := make([]string, 0)
	for _, ref := range database.FeatureObjects.Refs() {
		names = append(names, ref.String())
	}
	return names
}

func TestRun_KeepsTheObjectsItWrites(t *testing.T) {
	tests := []struct {
		name       string
		statements []string
		want       []string
	}{
		{"a table alone", []string{"ALTER TABLE a ADD COLUMN b String"}, make([]string, 0)},
		{"a profile", []string{"CREATE TABLE b (id UInt8);\nalter settings\n profile a SETTINGS max_threads = 1;"}, []string{"ptah.run/chprofile/profile a"}},
		{"a quoted collection", []string{"DROP NAMED COLLECTION IF EXISTS `a b`"}, []string{"ptah.run/chcollection/collection a b"}},
		{"a name as a string", []string{"DROP SETTINGS PROFILE 'b'"}, []string{"ptah.run/chprofile/profile b"}},
		{"a comment about one", []string{"-- CREATE SETTINGS PROFILE a\nDROP TABLE a"}, make([]string, 0)},
		{"the name in another statement", []string{"CREATE NAMED COLLECTION b AS host = 'h'; DROP TABLE a"}, []string{"ptah.run/chcollection/collection b"}},
		{"a quoted name without a space before it", []string{"CREATE NAMED COLLECTION`a b`AS host = 'h'"}, []string{"ptah.run/chcollection/collection a b"}},
		{"a name with a semicolon", []string{"DROP TABLE t; CREATE NAMED COLLECTION `a;b` AS host = 'x;y'"}, []string{"ptah.run/chcollection/collection a;b"}},
		{"a name with escapes", []string{"CREATE NAMED COLLECTION `a\\t\\`b'` AS host = 'h'"}, []string{"ptah.run/chcollection/collection a\t`b'"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := server("a", "b", "a b", "a;b", "a\t`b'")
			run := serverwide.Of("clickhouse", test.statements)

			written, err := run.WithWrittenObjects(held, kinds())
			ctx := run.ReadContext(t.Context(), kinds())
			read := held.FeatureObjects.Select(func(ref objectidentity.ID) bool { return !readscope.LeaveOut(ctx, ref) })

			c.Assert(err, qt.IsNil)
			c.Assert(refs(written), qt.DeepEquals, test.want)
			c.Assert(refs(&catalog.Database{FeatureObjects: read}), qt.DeepEquals, test.want)
			c.Assert(written.Tables, qt.HasLen, 1)
			c.Assert(held.FeatureObjects.Len(), qt.Equals, 10)
		})
	}
}

// A plan that writes one profile depends on what the read knows of profiles, and
// on nothing it knows of collections.
func TestRun_KeepsWhatTheReadKnowsOfTheKindsItWrites(t *testing.T) {
	c := qt.New(t)
	held := server("a")
	held.NotDescribed = coverage.Set{}.With(coverage.Refused(chprofile.NotDescribed), coverage.Refused(chcollection.NotDescribed))

	written := serverwide.Of("clickhouse", []string{"CREATE SETTINGS PROFILE b"}).WithWrittenKinds(held, kinds())

	c.Assert(refs(written), qt.DeepEquals, []string{"ptah.run/chprofile/profile a"})
	c.Assert(written.FeatureCoverage.Lookup(chprofile.Kind, chprofile.Ref("x")).State, qt.Equals, schemaext.Complete)
	c.Assert(written.FeatureCoverage.Lookup(chcollection.Kind, chcollection.Ref("x")).State, qt.Not(qt.Equals), schemaext.Complete)
	c.Assert(written.NotDescribed.Objects, qt.HasLen, 1)
	c.Assert(written.NotDescribed.Objects[0].Kind, qt.Equals, chprofile.NotDescribed)
}

// A declared object needs no statement where the dev server holds it already.
func TestRun_KeepsTheObjectsItsSchemaDeclares(t *testing.T) {
	c := qt.New(t)
	declared := must.Must(schemaext.NewObjects(must.Must(chprofile.DesiredObject("a", &chprofile.Desired{}))))

	run, err := serverwide.Run{}.Declaring(declared)

	c.Assert(err, qt.IsNil)
	ctx := run.ReadContext(t.Context(), kinds())
	c.Assert(readscope.LeaveOut(ctx, chprofile.Ref("a")), qt.IsFalse)
	c.Assert(readscope.LeaveOut(ctx, chprofile.Ref("b")), qt.IsTrue)
	c.Assert(readscope.LeaveOut(ctx, chcollection.Ref("a")), qt.IsTrue)
}

// The state after a rehearsal is the rehearsed object and the ones of the
// target the plan leaves as they are, whatever the dev server holds under those
// names and may list.
func TestRun_TakesTheUnwrittenObjectsFromTheTarget(t *testing.T) {
	c := qt.New(t)
	rehearsed := server("a", "dev")
	rehearsed.FeatureCoverage = must.Must(chprofile.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))

	state, err := serverwide.Of("clickhouse", []string{"ALTER SETTINGS PROFILE a SETTINGS max_threads = 1"}).
		WithUnwritten(rehearsed, server("a", "target"), kinds())

	c.Assert(err, qt.IsNil)
	c.Assert(refs(state), qt.DeepEquals, []string{"ptah.run/chcollection/collection a", "ptah.run/chcollection/collection target",
		"ptah.run/chprofile/profile a", "ptah.run/chprofile/profile target"})
	c.Assert(state.FeatureCoverage.Lookup(chcollection.Kind, chcollection.Ref("x")).State, qt.Equals, schemaext.Complete)
}

// A database no run is known to have written is read whole.
func TestRun_ZeroValueLeavesTheReadAsItIs(t *testing.T) {
	c := qt.New(t)

	ctx := serverwide.Run{}.ReadContext(t.Context(), kinds())

	c.Assert(ctx, qt.Equals, t.Context())
	c.Assert(readscope.LeaveOut(ctx, chprofile.Ref("a")), qt.IsFalse)
}

// A role the read describes for the sake of a profile the run does not write is
// left out with the profile, unless something else the run needs names it.
func TestRun_LeavesOutARoleOnlyAnUnwrittenObjectNames(t *testing.T) {
	c := qt.New(t)
	profile := func(name string, roles ...string) schemaext.Object {
		return must.Must(chprofile.ObservedObject(name, &chprofile.Observed{Definition: chprofile.Definition{To: chschema.RoleSelection{Names: roles}}}))
	}
	held := &catalog.Database{
		Roles:           []catalog.Role{{Name: "alone"}, {Name: "granted"}, {Name: "shared"}, {Name: "planned"}, {Name: "member"}, {Name: "unnamed"}},
		Grants:          []catalog.Grant{{Role: "granted", Privilege: "SELECT"}},
		FeatureObjects:  must.Must(schemaext.NewObjects(profile("kept", "alone", "granted", "shared", "planned", "member"), profile("written", "shared"))),
		RoleMemberships: []catalog.RoleMembership{{Role: "granted", Member: "member"}},
	}

	written, err := serverwide.Of("clickhouse", []string{"ALTER SETTINGS PROFILE written SETTINGS NONE", "GRANT SELECT ON t TO planned"}).WithWrittenObjects(held, kinds())

	c.Assert(err, qt.IsNil)
	names := make([]string, 0)
	for _, role := range written.Roles {
		names = append(names, role.Name)
	}
	c.Assert(names, qt.DeepEquals, []string{"granted", "shared", "planned", "member", "unnamed"})
	c.Assert(held.Roles, qt.HasLen, 6)
}

// A kind the account may not list stops a run that writes an object of it, and
// no other run.
func TestRun_RefusesAKindItWritesAndMayNotRead(t *testing.T) {
	read := &catalog.Database{FeatureCoverage: must.Must(chprofile.Coverage(schemaext.Observed,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the account may not read system.settings_profiles"}, nil))}
	declaring := must.Must(serverwide.Run{}.Declaring(must.Must(schemaext.NewObjects(must.Must(chprofile.DesiredObject("a", &chprofile.Desired{}))))))
	for name, run := range map[string]serverwide.Run{"written": serverwide.Of("clickhouse", []string{"DROP SETTINGS PROFILE a"}), "declared": declaring} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)

			err := run.RefuseUnread(read, kinds())

			c.Assert(err, qt.ErrorIs, serverwide.ErrUnread)
			c.Assert(err, qt.ErrorMatches, ".*the run writes a profile, and the account may not read system.settings_profiles")
		})
	}
	t.Run("neither", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(serverwide.Of("clickhouse", []string{"CREATE NAMED COLLECTION a AS b = 1"}).RefuseUnread(read, kinds()), qt.IsNil)
		c.Assert(serverwide.Of("clickhouse", []string{"DROP SETTINGS PROFILE a"}).RefuseUnread(server("a"), kinds()), qt.IsNil)
	})
}
