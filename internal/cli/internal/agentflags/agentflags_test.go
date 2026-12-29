package agentflags_test

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/agentapi"
	"ptah.run/internal/agentaudit"
	"ptah.run/internal/agentpatch"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/cli/internal/agentflags"
)

func schemaWorkspace(c *qt.C, root, dir string) *agentapi.Session {
	c.Helper()
	cmd := &cobra.Command{}
	cmd.SetErr(io.Discard)
	opts := agentflags.Register(cmd)
	c.Assert(cmd.ParseFlags([]string{"--workspace", root, "--schema-dir", dir, "--dialect", "postgres", "--server-version", "14", "--allow-write", "schema", "--auto-approve"}), qt.IsNil)
	session, closeSession, err := agentflags.Build(cmd, opts, agentaudit.SurfaceMCP)
	c.Assert(err, qt.IsNil)
	c.Cleanup(closeSession)
	return session
}

func TestSchemaToolsOpenCheckedPaths(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(root, "schema"), 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "schema", "s.sql"), []byte("CREATE TABLE expected(id INTEGER PRIMARY KEY);"), 0o600), qt.IsNil)
	c.Chdir(c.TempDir())
	session := schemaWorkspace(c, root, "schema")
	source := agentapi.SchemaSource{SchemaFiles: []string{"schema/s.sql"}}
	validated, err := session.ValidateSchema(t.Context(), agentapi.ValidateSchemaRequest{Source: source, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(validated.Valid, qt.IsTrue)
	rendered, err := session.RenderSchema(t.Context(), agentapi.RenderSchemaRequest{Source: source, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Statements[0], qt.Contains, "expected")
	_, err = session.SchemaLineage(t.Context(), agentapi.SchemaLineageRequest{Source: source, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(source.SchemaFiles[0], qt.Equals, "schema/s.sql")
}

func TestSchemaToolsUseGateVersion(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	dir := filepath.Join(root, "schema")
	c.Assert(os.Mkdir(dir, 0o700), qt.IsNil)
	const model = `package s
//ptah:schema:table name="t"
type T struct {
 //ptah:schema:field name="id" type="INTEGER" primary="true"
 ID int
 //ptah:schema:field name="a" type="INTEGER"
 A int
 //ptah:schema:index name="ux" table="t" fields="a" unique="true" nulls_distinct="false"
 _ int
}
`
	fixture := filepath.Join(root, "fixture")
	c.Assert(os.Mkdir(fixture, 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(fixture, "model.go"), []byte(model), 0o600), qt.IsNil)
	session := schemaWorkspace(c, root, "schema")
	source := agentapi.SchemaSource{RootDirs: []string{fixture}}
	validated, err := session.ValidateSchema(t.Context(), agentapi.ValidateSchemaRequest{Source: source, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(validated.Valid, qt.IsFalse)
	c.Assert(validated.Problems[0].Message, qt.Contains, "NULLS NOT DISTINCT")
	_, err = session.RenderSchema(t.Context(), agentapi.RenderSchemaRequest{Source: source, Dialect: "postgres"})
	c.Assert(err, qt.ErrorMatches, "(?s).*NULLS NOT DISTINCT.*")
	read, err := session.ReadArtifact(t.Context(), agentapi.ReadArtifactRequest{Artifact: agentpolicy.ClassSchema})
	c.Assert(err, qt.IsNil)
	preview, err := session.PreviewPatch(t.Context(), agentapi.PreviewPatchRequest{
		Artifact: agentpolicy.ClassSchema, ExpectedDigest: read.Digest, Changes: []agentpatch.Change{{Path: "model.go", Operation: agentpatch.Create, Content: model}},
	})
	c.Assert(err, qt.IsNil)
	applied, err := session.ApplyPatch(t.Context(), agentapi.ApplyPatchRequest{PatchID: preview.PatchID, PreviewToken: preview.PreviewToken})
	c.Assert(err, qt.ErrorIs, agentpatch.ErrGateFailed)
	c.Assert(applied.RolledBack, qt.IsTrue)
	described, err := session.DescribeSession(t.Context(), agentapi.DescribeSessionRequest{})
	c.Assert(err, qt.IsNil)
	report, err := json.Marshal(described)
	c.Assert(err, qt.IsNil)
	c.Assert(string(report), qt.Contains, `"server_version":"14"`)
	other, err := session.ValidateSchema(t.Context(), agentapi.ValidateSchemaRequest{Source: source, Dialect: "sqlite"})
	c.Assert(err, qt.IsNil)
	report, err = json.Marshal(other)
	c.Assert(err, qt.IsNil)
	c.Assert(string(report), qt.Contains, `"server_version":"default"`)
}

func TestWorkspaceRootIgnoresAuditLog(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	session := schemaWorkspace(c, root, ".")
	read, err := session.ReadArtifact(t.Context(), agentapi.ReadArtifactRequest{Artifact: agentpolicy.ClassSchema})
	c.Assert(err, qt.IsNil)
	preview, err := session.PreviewPatch(t.Context(), agentapi.PreviewPatchRequest{
		Artifact: agentpolicy.ClassSchema, ExpectedDigest: read.Digest, Changes: []agentpatch.Change{{Path: "s.sql", Operation: agentpatch.Create, Content: "CREATE TABLE t(id INTEGER PRIMARY KEY);"}},
	})
	c.Assert(err, qt.IsNil)
	applied, err := session.ApplyPatch(t.Context(), agentapi.ApplyPatchRequest{PatchID: preview.PatchID, PreviewToken: preview.PreviewToken})
	c.Assert(err, qt.IsNil)
	c.Assert(applied.RolledBack, qt.IsFalse)
	read, err = session.ReadArtifact(t.Context(), agentapi.ReadArtifactRequest{Artifact: agentpolicy.ClassSchema})
	c.Assert(err, qt.IsNil)
	c.Assert(read.Entries, qt.HasLen, 1)
	c.Assert(read.Entries[0].Path, qt.Equals, "s.sql")
}

func TestAuditLogInsideArtifactRefused(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	cmd := &cobra.Command{}
	cmd.SetErr(io.Discard)
	opts := agentflags.Register(cmd)
	c.Assert(cmd.ParseFlags([]string{"--workspace", root, "--schema-dir", ".", "--dialect", "postgres", "--audit-log", filepath.Join(root, "session.jsonl")}), qt.IsNil)
	_, cleanup, err := agentflags.Build(cmd, opts, agentaudit.SurfaceMCP)
	defer cleanup()
	c.Assert(err, qt.ErrorMatches, "(?s).*audit-log.*session.jsonl.*schema.*")
}

func TestDeleteGrantIsScopedToWritableClass(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(root, "schema"), 0o700), qt.IsNil)
	cmd := &cobra.Command{}
	cmd.SetErr(io.Discard)
	opts := agentflags.Register(cmd)
	c.Assert(cmd.ParseFlags([]string{"--workspace", root, "--schema-dir", "schema", "--dialect", "postgres", "--allow-write", "schema", "--allow-delete", "schema"}), qt.IsNil)
	session, closeSession, err := agentflags.Build(cmd, opts, agentaudit.SurfaceMCP)
	c.Assert(err, qt.IsNil)
	defer closeSession()
	schema, err := session.Policy().Decide(agentpolicy.Request{Capability: agentpolicy.ArtifactDelete, Artifact: agentpolicy.ClassSchema})
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Verdict, qt.Equals, agentpolicy.VerdictAsk)
	other, err := session.Policy().Decide(agentpolicy.Request{Capability: agentpolicy.ArtifactDelete, Artifact: agentpolicy.ClassMigrations})
	c.Assert(err, qt.IsNil)
	c.Assert(other.Verdict, qt.Equals, agentpolicy.VerdictDeny)
}
