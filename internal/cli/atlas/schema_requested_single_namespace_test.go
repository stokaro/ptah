package atlas_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
)

// The verbs that take --schema and an HCL desired state, each run over the
// document [writeMainSchemaDocument] writes and a SQLite dev database.
var (
	singleNamespaceDiff = []string{
		"schema", "diff", "--from", "file://schema.hcl", "--to", "file://schema.hcl", "--dev-url", "sqlite://file?mode=memory",
	}
	singleNamespaceApply = []string{
		"schema", "apply", "-u", "sqlite://target.db", "--to", "file://schema.hcl", "--dev-url", "sqlite://file?mode=memory", "--dry-run",
	}
	singleNamespaceMigrateDiff = []string{
		"migrate", "diff", "--dir", "file://migrations", "--to", "file://schema.hcl", "--dev-url", "sqlite://file?mode=memory",
	}
)

// TestAtlasSingleNamespaceSelection_FailurePath refuses --schema other over a
// SQLite document that declares `main`. Strict mode refuses on every verb, as the
// community binary v1.4.0 does, measured with exit 1 and the sentence asserted
// here. The default tree refuses on schema inspect, which describes the
// document by reading it back from the dev database: SQLite has one namespace,
// and that read describes `main` whatever --schema names, so accepting the
// document would ignore the selection.
func TestAtlasSingleNamespaceSelection_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		policy atlascompatpolicy.Policy
		args   []string
		want   string
	}{
		{
			name:   "schema inspect, default tree",
			policy: atlascompatpolicy.Full(),
			args:   mainDocumentInspect,
			want:   `schema "main" from paths ["schema.hcl"] is not requested (all schemas in HCL must be requested)`,
		},
		{
			name:   "schema inspect, strict tree",
			policy: atlascompatpolicy.StrictCE(),
			args:   mainDocumentInspect,
			want:   `schema "main" from paths ["schema.hcl"] is not requested (all schemas in HCL must be requested)`,
		},
		{
			name:   "schema diff, strict tree",
			policy: atlascompatpolicy.StrictCE(),
			args:   singleNamespaceDiff,
			want:   `load --from schema: schema "main" from paths ["schema.hcl"] is not requested (all schemas in HCL must be requested)`,
		},
		{
			name:   "schema apply, strict tree",
			policy: atlascompatpolicy.StrictCE(),
			args:   singleNamespaceApply,
			want:   `load --to schema: schema "main" from paths ["schema.hcl"] is not requested (all schemas in HCL must be requested)`,
		},
		{
			name:   "migrate diff, strict tree",
			policy: atlascompatpolicy.StrictCE(),
			args:   singleNamespaceMigrateDiff,
			want:   `load --to schema: schema "main" from paths ["schema.hcl"] is not requested (all schemas in HCL must be requested)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			writeMainSchemaDocument(c, root)
			c.Assert(os.Mkdir(filepath.Join(root, "migrations"), 0o750), qt.IsNil)

			out, err := runSchemaValueCommandWithPolicy(c, root, test.policy, slices.Concat(test.args, []string{"--schema", "other"}))

			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(out, qt.Equals, "")
			entries, readErr := os.ReadDir(filepath.Join(root, "migrations"))
			c.Assert(readErr, qt.IsNil)
			c.Assert(entries, qt.HasLen, 0)
		})
	}
}

// TestAtlasSingleNamespaceSelection_HappyPath is the control. On the default
// tree, schema inspect takes a selection that names `main`, alone or beside a
// schema the document does not declare, as the community binary takes both.
func TestAtlasSingleNamespaceSelection_HappyPath(t *testing.T) {
	for _, value := range []string{"main", "main,other"} {
		t.Run(value, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			writeMainSchemaDocument(c, root)

			out, err := runSchemaValueCommandWithPolicy(c, root, atlascompatpolicy.Full(), slices.Concat(mainDocumentInspect, []string{"--schema", value}))

			c.Assert(err, qt.IsNil)
			c.Assert(out, qt.Contains, "schema = schema.main")
		})
	}
}

// TestAtlasSingleNamespaceSelection_DefaultTreeNarrows keeps the narrowing the
// default tree offers on the verbs that plan from the document: --schema other
// leaves `main` out of both sides, so each plans nothing, where an ignored
// selection would plan table `t`.
func TestAtlasSingleNamespaceSelection_DefaultTreeNarrows(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "schema apply", args: singleNamespaceApply, want: "Schema is synced, no changes to be made\n"},
		{name: "migrate diff", args: singleNamespaceMigrateDiff, want: "The migration directory is synced with the desired state, no changes to be made\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			writeMainSchemaDocument(c, root)
			c.Assert(os.Mkdir(filepath.Join(root, "migrations"), 0o750), qt.IsNil)

			out, err := runSchemaValueCommandWithPolicy(c, root, atlascompatpolicy.Full(), slices.Concat(test.args, []string{"--schema", "other"}))

			c.Assert(err, qt.IsNil)
			c.Assert(out, qt.Equals, test.want)
			entries, readErr := os.ReadDir(filepath.Join(root, "migrations"))
			c.Assert(readErr, qt.IsNil)
			c.Assert(entries, qt.HasLen, 0)
		})
	}
}
