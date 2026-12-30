//go:build integration

package integration_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasreference"
	"ptah.run/internal/clirun"
)

// requestedSchemaVerbs are the verbs that take --schema and an HCL desired state.
// Each answers on a document declaring a schema the selection leaves out.
var requestedSchemaVerbs = []struct {
	name string
	args func(target, dev, document, dir, schema string) []string
}{
	{name: "schema apply", args: func(target, _, document, _, schema string) []string {
		return []string{"schema", "apply", "-u", target, "--to", document, "--schema", schema, "--dry-run"}
	}},
	{name: "schema diff", args: func(target, dev, document, _, schema string) []string {
		return []string{"schema", "diff", "--from", target, "--to", document, "--dev-url", dev, "--schema", schema}
	}},
	{name: "schema inspect", args: func(_, dev, document, _, schema string) []string {
		return []string{"schema", "inspect", "-u", document, "--dev-url", dev, "--schema", schema}
	}},
	{name: "migrate diff", args: func(_, dev, document, dir, schema string) []string {
		return []string{"migrate", "diff", "m1", "--dev-url", dev, "--to", document, "--dir", dir, "--schema", schema}
	}},
}

// TestStrictCompatRefusesASchemaTheSelectionLeavesOutE2E holds strict mode to the
// pinned community binary, verb by verb, on an HCL document that declares a schema
// --schema leaves out. The default surface keeps the selection a narrowing, which
// is the capability strict mode refuses, so it exits 0 and plans nothing for that
// schema.
func TestStrictCompatRefusesASchemaTheSelectionLeavesOutE2E(t *testing.T) {
	const want = `schema "es_app" from paths`
	const wantWhy = `is not requested (all schemas in HCL must be requested)`
	reference := atlasreference.Require(t)
	for _, verb := range requestedSchemaVerbs {
		t.Run(verb.name, func(t *testing.T) {
			c := qt.New(t)
			target := newEmptyReadScopeDatabase(c, "requested_target")
			dev := newEmptyReadScopeDatabase(c, "requested_dev")
			document := filepath.Join(c.TempDir(), "schema.hcl")
			c.Assert(os.WriteFile(document, []byte("schema \"public\" {\n}\n\nschema \"es_app\" {\n}\n"), 0o600), qt.IsNil)
			to := "file://" + filepath.ToSlash(document)
			dirs := []string{c.TempDir(), c.TempDir(), c.TempDir()}
			for _, dir := range dirs {
				c.Assert(os.WriteFile(filepath.Join(dir, "atlas.sum"), []byte("h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=\n"), 0o600), qt.IsNil)
			}

			community, err := exec.CommandContext(c.Context(), reference, verb.args(target, dev, to, "file://"+filepath.ToSlash(dirs[0]), "public")...).CombinedOutput() // #nosec G204 G702 -- operator-provided pinned reference binary
			strict := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_ATLAS_STRICT_COMPAT=1")},
				verb.args(target, dev, to, "file://"+filepath.ToSlash(dirs[1]), "public")...)
			full := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, verb.args(target, dev, to, "file://"+filepath.ToSlash(dirs[2]), "public")...)

			c.Assert(exitCodeOf(err), qt.Equals, 1, qt.Commentf("%s", community))
			c.Assert(string(community), qt.Contains, want)
			c.Assert(string(community), qt.Contains, wantWhy)
			c.Assert(strict.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", strict.Stdout, strict.Stderr))
			c.Assert(strict.Stderr, qt.Contains, want)
			c.Assert(strict.Stderr, qt.Contains, wantWhy)
			c.Assert(full.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", full.Stdout, full.Stderr))
			c.Assert(full.Stdout+full.Stderr, qt.Not(qt.Contains), wantWhy)
		})
	}
}

// TestStrictCompatTakesASelectionThatNamesEverySchemaE2E is the control. A document
// the selection covers is not refused, in strict mode or on the community binary.
func TestStrictCompatTakesASelectionThatNamesEverySchemaE2E(t *testing.T) {
	c := qt.New(t)
	target := newEmptyReadScopeDatabase(c, "requested_target")
	document := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(document, []byte("schema \"public\" {\n}\n"), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "-u", target, "--to", "file://" + filepath.ToSlash(document), "--schema", "public", "--dry-run"}
	reference := atlasreference.Require(t)

	community, err := exec.CommandContext(c.Context(), reference, args...).CombinedOutput() // #nosec G204 G702 -- operator-provided pinned reference binary
	strict := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_ATLAS_STRICT_COMPAT=1")}, args...)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", community))
	c.Assert(string(community), qt.Contains, "synced")
	c.Assert(strict.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", strict.Stdout, strict.Stderr))
	c.Assert(strict.Stdout, qt.Contains, "synced")
}

// singleNamespaceDefaultExit is the exit status of the default tree on SQLite
// for a document declaring `main` under --schema other. Only schema inspect
// refuses: it describes the document by reading it back from the dev database,
// and on SQLite that read describes `main` whatever --schema names. The other
// verbs narrow the document to the selection and plan nothing for it.
var singleNamespaceDefaultExit = map[string]int{"schema apply": 0, "schema diff": 0, "schema inspect": 1, "migrate diff": 0}

// TestCompatRefusesTheSingleNamespaceTheSelectionLeavesOutE2E holds both trees
// to the pinned community binary on SQLite, verb by verb, for a document
// declaring `main` under --schema other. The community binary and strict mode
// refuse on every verb; the default tree refuses where it would otherwise
// ignore the selection.
func TestCompatRefusesTheSingleNamespaceTheSelectionLeavesOutE2E(t *testing.T) {
	const want = `schema "main" from paths`
	const wantWhy = `is not requested (all schemas in HCL must be requested)`
	const dev = "sqlite://file?mode=memory"
	reference := atlasreference.Require(t)
	for _, verb := range requestedSchemaVerbs {
		t.Run(verb.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			document := filepath.Join(root, "schema.hcl")
			body := "schema \"main\" {\n}\n\ntable \"t\" {\n  schema = schema.main\n  column \"id\" {\n    type = integer\n  }\n}\n"
			c.Assert(os.WriteFile(document, []byte(body), 0o600), qt.IsNil)
			to := "file://" + filepath.ToSlash(document)
			args := make(map[string][]string, 3)
			for _, name := range []string{"community", "strict", "full"} {
				dir := filepath.Join(root, name)
				c.Assert(os.Mkdir(dir, 0o750), qt.IsNil)
				// The authority form, which the community binary reads too.
				target := "sqlite://" + filepath.ToSlash(filepath.Join(dir, "target.db"))
				args[name] = verb.args(target, dev, to, "file://"+filepath.ToSlash(dir), "other")
			}

			community, err := exec.CommandContext(c.Context(), reference, args["community"]...).CombinedOutput() // #nosec G204 G702 -- operator-provided pinned reference binary
			strict := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: append(os.Environ(), "PTAH_ATLAS_STRICT_COMPAT=1")}, args["strict"]...)
			full := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, args["full"]...)

			c.Assert(exitCodeOf(err), qt.Equals, 1, qt.Commentf("%s", community))
			c.Assert(string(community), qt.Contains, want)
			c.Assert(string(community), qt.Contains, wantWhy)
			c.Assert(strict.ExitCode, qt.Equals, 1, qt.Commentf("stdout:\n%s\nstderr:\n%s", strict.Stdout, strict.Stderr))
			c.Assert(strict.Stderr, qt.Contains, want)
			c.Assert(strict.Stderr, qt.Contains, wantWhy)
			c.Assert(full.ExitCode, qt.Equals, singleNamespaceDefaultExit[verb.name], qt.Commentf("stdout:\n%s\nstderr:\n%s", full.Stdout, full.Stderr))
			c.Assert(strings.Contains(full.Stderr, wantWhy), qt.Equals, singleNamespaceDefaultExit[verb.name] == 1)
			c.Assert(full.Stdout, qt.Not(qt.Contains), "CREATE TABLE")
		})
	}
}
