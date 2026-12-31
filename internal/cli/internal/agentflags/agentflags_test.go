package agentflags_test

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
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

// build resolves args the way both surfaces do.
func build(c *qt.C, args ...string) (*agentapi.Session, error) {
	c.Helper()
	cmd := &cobra.Command{}
	cmd.SetErr(io.Discard)
	opts := agentflags.Register(cmd)
	c.Assert(cmd.ParseFlags(args), qt.IsNil)
	session, cleanup, err := agentflags.Build(cmd, opts, agentaudit.SurfaceMCP)
	c.Cleanup(cleanup)
	return session, err
}

// A flag that does nothing is refused by name, whatever its value. An operator
// who forgot the partner flag would otherwise get a server that looks
// configured and is not.
func TestBuild_FailurePath_AFlagWithoutItsPartner(t *testing.T) {
	const (
		workspace = "--workspace: without a workspace only the reading tools are served"
		database  = "--database-url: there is no database for it to be about"
	)
	tests := []struct {
		name  string
		value string
		needs string
	}{
		{name: "--migrations-dir", value: "migrations", needs: workspace},
		{name: "--schema-dir", value: "schema", needs: workspace},
		{name: "--tests-dir", value: "tests", needs: workspace},
		{name: "--dialect", value: "nonsense", needs: workspace},
		{name: "--server-version", value: "14", needs: workspace},
		{name: "--allow-write", value: "schema", needs: workspace},
		{name: "--allow-delete", value: "schema", needs: workspace},
		{name: "--auto-approve", value: "true", needs: workspace},
		{name: "--audit-log", value: "audit.jsonl", needs: workspace},
		{name: "--database-name", value: "prod", needs: database},
		{name: "--database-class", value: "bogus", needs: database},
		{name: "--allow-database-inspect", value: "ask", needs: database},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			session, err := build(c, test.name+"="+test.value)

			c.Assert(err, qt.ErrorMatches, test.name+" needs "+test.needs)
			c.Assert(session, qt.IsNil)
		})
	}
}

// The database is asked about in a session with a workspace too.
func TestBuild_FailurePath_ADatabaseFlagInAWorkspace(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(root, "schema"), 0o700), qt.IsNil)

	_, err := build(c, "--workspace", root, "--schema-dir", "schema", "--dialect", "postgres", "--database-class", "dev")

	c.Assert(err, qt.ErrorMatches, "--database-class needs --database-url: .*")
}

func TestBuild_HappyPath_FlagsWithTheirPartner(t *testing.T) {
	c := qt.New(t)

	session, err := build(c, "--database-url", "postgres://u@127.0.0.1:1/app", "--database-class", "dev",
		"--database-name", "prod", "--allow-database-inspect", "ask")

	c.Assert(err, qt.IsNil)
	described, err := session.DescribeSession(t.Context(), agentapi.DescribeSessionRequest{})
	c.Assert(err, qt.IsNil)
	c.Assert(described.Databases, qt.HasLen, 1)
	c.Assert(described.Databases[0].Name, qt.Equals, "prod")
	c.Assert(described.Databases[0].Class, qt.Equals, agentpolicy.ClassDev)
}

// auditLines reads the record a session of this workspace left.
func auditLines(c *qt.C, root string) []map[string]any {
	c.Helper()
	raw, err := os.ReadFile(filepath.Join(root, ".ptah", "agent-audit.jsonl"))
	c.Assert(err, qt.IsNil)
	records := make([]map[string]any, 0)
	for line := range strings.Lines(string(raw)) {
		record := make(map[string]any)
		c.Assert(json.Unmarshal([]byte(line), &record), qt.IsNil)
		records = append(records, record)
	}
	return records
}

// Anyone who counts permissions or refusals counts lines. The session is built
// the way the commands build it, because the broker and the session could each
// write a line for one decision.
func TestAuditLog_HasOneLinePerDecision(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	c.Assert(os.Mkdir(filepath.Join(root, "schema"), 0o700), qt.IsNil)
	session, err := build(c, "--workspace", root, "--schema-dir", "schema", "--dialect", "postgres",
		"--database-url", "postgres://u@127.0.0.1:1/app?connect_timeout=1", "--database-class", "ephemeral")
	c.Assert(err, qt.IsNil)

	_, err = session.DescribeSession(t.Context(), agentapi.DescribeSessionRequest{})
	c.Assert(err, qt.IsNil)
	read, err := session.ReadArtifact(t.Context(), agentapi.ReadArtifactRequest{Artifact: agentpolicy.ClassSchema})
	c.Assert(err, qt.IsNil)
	_, err = session.ReadDatabase(t.Context(), agentapi.ReadDatabaseRequest{})
	c.Assert(err, qt.IsNotNil, qt.Commentf("nothing listens there, and the decision came first"))
	preview, err := session.PreviewPatch(t.Context(), agentapi.PreviewPatchRequest{
		Artifact: agentpolicy.ClassSchema, ExpectedDigest: read.Digest,
		Changes: []agentpatch.Change{{Path: "s.sql", Operation: agentpatch.Create, Content: "CREATE TABLE t(id INTEGER PRIMARY KEY);"}},
	})
	c.Assert(err, qt.IsNil)
	_, err = session.ApplyPatch(t.Context(), agentapi.ApplyPatchRequest{PatchID: preview.PatchID, PreviewToken: preview.PreviewToken})
	c.Assert(err, qt.ErrorMatches, `"artifact.write:schema" denied by invocation policy`)

	records := auditLines(c, root)
	summary := make([]string, 0, len(records))
	for _, record := range records {
		summary = append(summary, fmt.Sprintf("%v %v %v", record["operation"], record["capability"], record["outcome"]))
	}
	c.Assert(summary, qt.DeepEquals, []string{
		"describe_session project.read permitted",
		"read_artifact artifact.read:schema permitted",
		"read_database database.inspect:ephemeral permitted",
		"preview_patch artifact.read:schema permitted",
		"apply_patch artifact.write:schema denied",
	})
	c.Assert(records[2]["database_class"], qt.Equals, "ephemeral")
	c.Assert(records[2]["target"], qt.Matches, "target:.+")
	c.Assert(records[4]["reason"], qt.Equals, `"artifact.write:schema" denied by invocation policy`)
}
