package agentapi_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentapi"
	"ptah.run/internal/agentdiag"
	"ptah.run/internal/agentgate"
	"ptah.run/internal/agentpatch"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agentworkspace"
	"ptah.run/internal/builtintest"
)

// migrationSession is a session over one migration directory with two versions,
// whose writes the approver is asked about.
func migrationSession(c *qt.C, approver agentpolicy.Approver) *agentapi.Session {
	c.Helper()
	root := c.TempDir()
	dir := filepath.Join(root, "migrations")
	c.Assert(os.Mkdir(dir, 0o755), qt.IsNil)
	for name, content := range map[string]string{
		"1700000000_init.up.sql": "CREATE TABLE a (id BIGINT PRIMARY KEY);\n", "1700000000_init.down.sql": "DROP TABLE a;\n",
		"1700000100_next.up.sql": "CREATE TABLE b (id BIGINT PRIMARY KEY);\n", "1700000100_next.down.sql": "DROP TABLE b;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	workspace, err := agentworkspace.Open(agentworkspace.Config{
		Root: root, Dialect: "postgres",
		Classes: map[agentpolicy.ArtifactClass]agentworkspace.ClassConfig{
			agentpolicy.ClassMigrations: {Dir: "migrations", Writable: true},
		},
	})
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = workspace.Close() })
	policy, err := agentpolicy.Assemble()
	c.Assert(err, qt.IsNil)
	runtime := builtintest.Runtime()
	gates, err := agentgate.New(agentgate.Options{
		Owners: runtime, RoutineBodies: runtime, Validation: runtime, Rendering: runtime, Dialect: "postgres",
	})
	c.Assert(err, qt.IsNil)
	session, err := agentapi.NewSession(agentapi.SessionConfig{
		Workspace: workspace, Gates: gates,
		Broker: agentpolicy.NewBroker(policy, agentpolicy.WithApprover(approver)),
	})
	c.Assert(err, qt.IsNil)
	return session
}

// createFiles previews a patch that adds the named files against the given digest.
func createFiles(c *qt.C, session *agentapi.Session, digest string, names ...string) (*agentapi.PreviewPatchResponse, error) {
	c.Helper()
	changes := make([]agentpatch.Change, 0, len(names))
	for _, name := range names {
		changes = append(changes, agentpatch.Change{Path: name, Operation: agentpatch.Create, Content: "ALTER TABLE a ADD COLUMN n TEXT;\n"})
	}
	return session.PreviewPatch(c.Context(), agentapi.PreviewPatchRequest{
		Artifact: agentpolicy.ClassMigrations, ExpectedDigest: digest, Changes: changes,
	})
}

func applyPreview(c *qt.C, session *agentapi.Session, preview *agentapi.PreviewPatchResponse) error {
	c.Helper()
	_, err := session.ApplyPatch(c.Context(), agentapi.ApplyPatchRequest{
		PreviewToken: preview.PreviewToken, PatchID: preview.PatchID,
	})
	return err
}

// An agent that only reviews patches applies none of them, and nothing gives a
// preview back. One more than the limit takes the place of the oldest, and every
// other token stays live.
func TestPreviewPatch_OneMoreThanTheLimitEvictsTheOldest(t *testing.T) {
	c := qt.New(t)
	session := migrationSession(c, &answering{grant: agentpolicy.Grant{Granted: true}})
	read, err := session.ReadArtifact(c.Context(), agentapi.ReadArtifactRequest{Artifact: agentpolicy.ClassMigrations})
	c.Assert(err, qt.IsNil)

	const limit = 32
	previews := make([]*agentapi.PreviewPatchResponse, 0, limit+1)
	for version := range limit + 1 {
		preview, err := createFiles(c, session, read.Digest,
			fmt.Sprintf("17000002%02d_n.up.sql", version), fmt.Sprintf("17000002%02d_n.down.sql", version))
		c.Assert(err, qt.IsNil, qt.Commentf("preview %d", version+1))
		previews = append(previews, preview)
	}

	c.Assert(applyPreview(c, session, previews[0]), qt.ErrorIs, agentapi.ErrUnknownPreview)
	c.Assert(applyPreview(c, session, previews[1]), qt.IsNil)
	c.Assert(applyPreview(c, session, previews[1]), qt.ErrorIs, agentapi.ErrUnknownPreview,
		qt.Commentf("a token is spent once"))
}

// A patch without the digest it was composed against is never applied. Nobody is
// asked to approve it, and the refusal is the same on the next call.
func TestApplyPatch_AsksNobodyAboutAPatchWithoutADigest(t *testing.T) {
	c := qt.New(t)
	approver := &answering{grant: agentpolicy.Grant{Granted: true}}
	session := migrationSession(c, approver)
	preview, err := createFiles(c, session, "", "1700000200_n.up.sql", "1700000200_n.down.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(preview.RequiresApproval, qt.IsFalse)
	c.Assert(preview.ApplyRefusal, qt.IsNotNil)
	c.Assert(preview.ApplyRefusal.Code, qt.Equals, agentdiag.CodeInvalidPatch)
	c.Assert(preview.ApplyRefusal.Message, qt.Contains, "apply requires the artifact digest")

	for range 2 {
		err = applyPreview(c, session, preview)

		c.Assert(err, qt.ErrorMatches, "invalid patch: apply requires the artifact digest the patch was composed against")
		c.Assert(approver.requests, qt.HasLen, 0)
	}

	complete, err := createFiles(c, session, preview.BaseDigest, "1700000200_n.up.sql", "1700000200_n.down.sql")
	c.Assert(err, qt.IsNil)
	c.Assert(complete.RequiresApproval, qt.IsTrue)
	c.Assert(complete.ApplyRefusal, qt.IsNil)
	c.Assert(applyPreview(c, session, complete), qt.IsNil)
	c.Assert(approver.requests, qt.HasLen, 1)
}

// A directory nobody can read is not the agent's to blame and not the agent's to
// wait for. The preview says so beside the diff, and the apply says the same.
func TestPreviewPatch_NamesADirectoryThatTakesNoPatch(t *testing.T) {
	c := qt.New(t)
	approver := &answering{grant: agentpolicy.Grant{Granted: true}}
	session := migrationSession(c, approver)
	described, err := session.DescribeSession(c.Context(), agentapi.DescribeSessionRequest{})
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(described.Workspace.Root, "migrations", "hello.sql"), []byte("SELECT 1;\n"), 0o600), qt.IsNil)
	read, err := session.ReadArtifact(c.Context(), agentapi.ReadArtifactRequest{Artifact: agentpolicy.ClassMigrations})
	c.Assert(err, qt.IsNil)

	preview, err := createFiles(c, session, read.Digest, "1700000200_n.up.sql", "1700000200_n.down.sql")

	c.Assert(err, qt.IsNil)
	c.Assert(preview.Files, qt.HasLen, 2)
	c.Assert(preview.RequiresApproval, qt.IsFalse)
	c.Assert(preview.ApplyRefusal, qt.IsNotNil)
	c.Assert(preview.ApplyRefusal.Actor, qt.Equals, agentdiag.ActorOperator)
	c.Assert(preview.ApplyRefusal.Retryable, qt.IsFalse)
	c.Assert(preview.ApplyRefusal.Message, qt.Contains, "hello.sql")
	err = applyPreview(c, session, preview)
	c.Assert(agentdiag.Of(err), qt.Equals, *preview.ApplyRefusal)
	c.Assert(approver.requests, qt.HasLen, 0)
}

// What preview_patch accepts, apply_patch can write. A name the directory cannot
// hold is refused while no token was spent and nobody was asked.
func TestPreviewPatch_FailurePath_ANameTheDirectoryCannotHold(t *testing.T) {
	session := migrationSession(qt.New(t), &answering{})
	for name, want := range map[string]string{
		"1700000100_b.up.sql":     `invalid patch: duplicate up migration for version 1700000100: .*`,
		"hello.sql":               `(?s)invalid patch: migration file the Ptah format does not read: hello\.sql.*`,
		"sub/1700000300_b.up.sql": `invalid patch: .* a patch does not create directories`,
		"1700000300_a:b.up.sql":   `path "1700000300_a:b.up.sql" contains ':', .*`,
		"CON .sql":                `path "CON .sql" names a reserved device: .*`,
		strings.Repeat("a", 300):  `path .* has a component longer than 255 bytes: .*`,
	} {
		t.Run(name[:min(len(name), 30)], func(t *testing.T) {
			c := qt.New(t)
			preview, err := createFiles(c, session, "", name)
			c.Assert(err, qt.ErrorMatches, want)
			c.Assert(preview, qt.IsNil)
		})
	}
}
