package storedschema_test

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	"github.com/klauspost/compress/zstd"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/internal/storedschema"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

func registry(c *qt.C) schemaext.Registry {
	c.Helper()
	runtime, err := builtin.Bundled()
	c.Assert(err, qt.IsNil)
	return runtime.Codecs()
}

func server(url, schema string) catalog.ServerInfo {
	return catalog.ServerInfo{
		Dialect: platform.Postgres, Version: "17.2", URL: url, RedactedURL: url, Schema: schema,
		Capabilities:        capability.Of(map[capability.Capability]bool{capability.Sequences: true}),
		IdentifierSemantics: identifier.ForDialect(platform.Postgres),
	}
}

func history(bodies ...string) migrator.AppliedHistory {
	var applied migrator.AppliedHistory
	for i, body := range bodies {
		applied.Migrations = append(applied.Migrations, &migrator.Migration{Version: int64(i + 1), UpSQL: body})
	}
	return applied
}

// described has a value in fields the catalog leaves out of its JSON, and the
// states of a list that JSON with omitempty reads back as one.
func described() *catalog.Database {
	return &catalog.Database{
		Schemas: []catalog.Schema{{Name: "public"}},
		Tables:  []catalog.Table{{Name: "users", Columns: []catalog.Column{{Name: "id", DataType: "bigint"}}}},
		Views:   make([]catalog.View, 0),
		Enums:   nil,
		Dependencies: map[catalog.DependencyObject][]catalog.DependencyObject{
			{Kind: "view", Name: "open"}: {{Kind: "function", Name: "is_open", Arguments: "bigint"}},
			{Kind: "view", Name: "all"}:  nil,
		},
		ObjectOwnersOutOfScope:  []catalog.ObjectOwner{{Name: "users", Owner: "app"}},
		EveryAccountHoldsUnread: new(catalog.EveryAccountUnread),
		ConnectedRole:           "app",
		PublicIsRole:            true,
	}
}

func file(c *qt.C, requested []string, states map[string]*catalog.Database, steps ...migrator.AppliedHistory) []byte {
	c.Helper()
	writer, err := storedschema.NewWriter(registry(c), requested)
	c.Assert(err, qt.IsNil)
	for _, step := range steps {
		state := states[must.Must(step.Fingerprint())]
		c.Assert(writer.Add(c.Context(), step, shadow.ReplayedSchema{Server: server("postgres://u:hunter2@shadow/dev", "public"), Schema: state}), qt.IsNil)
	}
	content, err := writer.Finish()
	c.Assert(err, qt.IsNil)
	return content
}

// fileOf returns a file with the schema of step, read on from.
func fileOf(c *qt.C, from catalog.ServerInfo, step migrator.AppliedHistory) []byte {
	c.Helper()
	writer, err := storedschema.NewWriter(registry(c), nil)
	c.Assert(err, qt.IsNil)
	c.Assert(writer.Add(c.Context(), step, shadow.ReplayedSchema{Server: from, Schema: described()}), qt.IsNil)
	content, err := writer.Finish()
	c.Assert(err, qt.IsNil)
	return content
}

// relabeled returns content with one text of its first record replaced, as a
// file that another Ptah wrote has it.
func relabeled(c *qt.C, content []byte, from, to string) []byte {
	c.Helper()
	reader := must.Must(zstd.NewReader(nil))
	defer reader.Close()
	plain := must.Must(reader.DecodeAll(content, nil))
	origin, schemas, found := bytes.Cut(plain, []byte("\n"))
	c.Assert(found, qt.IsTrue)
	c.Assert(strings.Count(string(origin), from), qt.Equals, 1, qt.Commentf("%s", origin))
	origin = bytes.Replace(origin, []byte(from), []byte(to), 1)
	writer := must.Must(zstd.NewWriter(nil))
	defer func() { c.Assert(writer.Close(), qt.IsNil) }()
	return writer.EncodeAll(slices.Concat(origin, []byte("\n"), schemas), nil)
}

func TestFind_HappyPath(t *testing.T) {
	c := qt.New(t)
	first, second := history("CREATE TABLE a (id INT)"), history("CREATE TABLE a (id INT)", "CREATE TABLE b (id INT)")
	content := file(c, nil, map[string]*catalog.Database{
		must.Must(first.Fingerprint()): described(), must.Must(second.Fingerprint()): {ConnectedRole: "second"},
	}, first, second)

	stored, err := storedschema.Find(c.Context(), content, registry(c), first, server("postgres://app@prod/app", "public"), nil)

	c.Assert(err, qt.IsNil)
	c.Assert(stored.Fingerprint, qt.Equals, must.Must(first.Fingerprint()))
	c.Assert(stored.Schema.Schema, qt.DeepEquals, described())
	c.Assert(stored.Schema.Server.Dialect, qt.Equals, platform.Postgres)
	// The address of the shadow database and its password are not stored.
	c.Assert(stored.Schema.Server.URL+stored.Schema.Server.RedactedURL, qt.Equals, "")
}

func TestFind_TheSameProvider_HappyPath(t *testing.T) {
	c := qt.New(t)
	applied := history("CREATE TABLE a (id INT)")
	target := server("postgres://app@prod/app", "public")
	target.Provider = catalog.ProviderIdentity{ID: "stokaro/ydb", Version: "0.12.0", ArtifactSHA256: strings.Repeat("ab", 32)}

	stored, err := storedschema.Find(c.Context(), fileOf(c, target, applied), registry(c), applied, target, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(stored.Schema.Schema, qt.DeepEquals, described())
}

func TestFind_Mismatch(t *testing.T) {
	c := qt.New(t)
	applied := history("CREATE TABLE a (id INT)")
	states := map[string]*catalog.Database{must.Must(applied.Fingerprint()): described()}
	content, scoped := file(c, nil, states, applied), file(c, []string{"b", "a"}, states, applied)
	prod := server("postgres://app@prod/app", "public")
	other := prod
	other.Capabilities = capability.Of(map[capability.Capability]bool{capability.Sequences: false})
	cockroach := prod
	cockroach.Dialect = platform.CockroachDB
	provided := prod
	provided.Provider = catalog.ProviderIdentity{ID: "stokaro/ydb", Version: "0.12.0", ArtifactSHA256: strings.Repeat("ab", 32)}
	upgraded := provided
	upgraded.Provider.Version = "0.11.0"
	rebuilt := provided
	rebuilt.Provider.ArtifactSHA256 = strings.Repeat("cd", 32)
	throughProvider := fileOf(c, upgraded, applied)
	tests := []struct {
		name      string
		content   []byte
		history   migrator.AppliedHistory
		target    catalog.ServerInfo
		requested []string
		want      string
	}{
		{name: "another body of a migration", content: content, history: history("CREATE TABLE a (id BIGINT)"), target: prod, want: "the migration directory stores no schema for the migrations this database applied"},
		{name: "one migration more", content: content, history: history("CREATE TABLE a (id INT)", "SELECT 1"), target: prod, want: "the migration directory stores no schema .*"},
		{name: "another build of Ptah", content: relabeled(c, content, `"build":"`, `"build":"other `), history: applied, target: prod, want: `its stored schemas were written by Ptah other .*, and this is Ptah .*`},
		{name: "another format", content: relabeled(c, content, `"format":1`, `"format":2`), history: applied, target: prod, want: "its stored schemas have format 2, and this build reads format 1"},
		{name: "nothing applied", content: content, target: prod, want: "the migration directory stores no schema .*"},
		{name: "other capabilities", content: content, history: applied, target: other, want: "its stored schemas are from another server: the capabilities of version 17.2 .*"},
		{name: "another engine", content: content, history: applied, target: cockroach, want: "its stored schemas are from another server: it is postgres 17.2 and the target is cockroachdb"},
		{name: "another version of the provider", content: throughProvider, history: applied, target: provided, want: `its stored schemas were read through provider stokaro/ydb 0\.11\.0 \(sha256 abababababab\), and this check uses provider stokaro/ydb 0\.12\.0 \(.*\)`},
		{name: "another build of the provider", content: fileOf(c, provided, applied), history: applied, target: rebuilt, want: `.*0\.12\.0 \(sha256 abababababab\), and this check uses provider stokaro/ydb 0\.12\.0 \(sha256 cdcdcdcdcdcd\)`},
		{name: "no provider", content: throughProvider, history: applied, target: prod, want: ".*, and this check uses no provider"},
		{name: "one schema of the database", content: content, history: applied, target: server("postgres://app@prod/app?search_path=sales", "sales"), want: "its stored schemas cover every schema, and this check compares the schema sales"},
		{name: "named schemas", content: content, history: applied, target: prod, requested: []string{"a"}, want: "its stored schemas cover every schema, and this check compares the schemas a"},
		{name: "fewer named schemas", content: scoped, history: applied, target: prod, requested: []string{"a"}, want: "its stored schemas cover the schemas a, b, and this check compares the schemas a"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			stored, err := storedschema.Find(c.Context(), test.content, registry(c), test.history, test.target, test.requested)
			c.Assert(stored, qt.IsNil)
			c.Assert(err, qt.ErrorAs, new(*storedschema.MismatchError))
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// A file that cannot be read is no mismatch, so the check fails instead of
// asking for a replay.
func TestFind_FailurePath(t *testing.T) {
	c := qt.New(t)
	applied := history("CREATE TABLE a (id INT)")
	content := file(c, nil, map[string]*catalog.Database{must.Must(applied.Fingerprint()): described()}, applied)
	for name, damaged := range map[string][]byte{"cut": content[:len(content)/2], "empty": {}, "other": []byte("no archive")} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			_, err := storedschema.Find(c.Context(), damaged, registry(c), applied, server("postgres://app@prod/app", "public"), nil)
			c.Assert(err, qt.ErrorMatches, "read the stored schemas: .*")
			c.Assert(err, qt.Not(qt.ErrorAs), new(*storedschema.MismatchError))
		})
	}
}

func TestWriterAdd_RefusesAServerWhoseCatalogComparesNames(t *testing.T) {
	c := qt.New(t)
	writer, err := storedschema.NewWriter(registry(c), nil)
	c.Assert(err, qt.IsNil)
	produced := shadow.ReplayedSchema{Server: catalog.ServerInfo{Dialect: platform.SQLServer}, Schema: new(catalog.Database)}

	c.Assert(writer.Add(context.Background(), history("SELECT 1"), produced), qt.ErrorMatches, "schemas cannot be stored for sqlserver: .*")
}
