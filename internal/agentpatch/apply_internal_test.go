package agentpatch

// White-box testing required: no portable filesystem can inject an error
// precisely after a successful rename or after a migration lock is released.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/agentdiag"
	"ptah.run/internal/agentgate"
	"ptah.run/internal/agentpolicy"
	"ptah.run/internal/agentworkspace"
	"ptah.run/internal/fsdurable"
)

type passingGates struct{}

func (passingGates) Run(context.Context, *agentworkspace.Scope) (agentgate.Report, error) {
	return agentgate.Report{OK: true}, nil
}

func updatePlan(c *qt.C) *Plan {
	c.Helper()
	root := c.TempDir()
	const name = "1700000000_init.up.sql"
	c.Assert(os.WriteFile(filepath.Join(root, name), []byte("SELECT 1;"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "1700000000_init.down.sql"), []byte("SELECT 0;"), 0o600), qt.IsNil)
	w, err := agentworkspace.Open(agentworkspace.Config{Root: root, Classes: map[agentpolicy.ArtifactClass]agentworkspace.ClassConfig{
		agentpolicy.ClassMigrations: {Dir: ".", Writable: true},
	}, Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(w.Close(), qt.IsNil) })
	scope, err := w.Scope(agentpolicy.ClassMigrations)
	c.Assert(err, qt.IsNil)
	digest, err := scope.Digest()
	c.Assert(err, qt.IsNil)
	plan, err := PlanPatch(scope, Patch{Class: agentpolicy.ClassMigrations, ExpectedDigest: digest, Changes: []Change{{Path: name, Operation: Update, Content: "SELECT 2;"}}})
	c.Assert(err, qt.IsNil)
	return plan
}

func committedWrite(plan *Plan, file FileChange) error {
	if err := writeOne(plan, file); err != nil {
		return err
	}
	return fsdurable.ErrReplacementCommitted
}

func TestCommittedWriteIsRestoredOnSyncFailure(t *testing.T) {
	c := qt.New(t)
	plan := updatePlan(c)
	ops := applyOps{write: committedWrite, lock: migrationwrite.WithMigrationDirectoryLock}
	_, err := ops.apply(t.Context(), plan, passingGates{})
	c.Assert(err, qt.ErrorIs, fsdurable.ErrReplacementCommitted)
	c.Assert(agentdiag.Of(err).Code, qt.Equals, agentdiag.CodeWriteFailed)
	digest, err := plan.scope.Digest()
	c.Assert(err, qt.IsNil)
	c.Assert(digest, qt.Equals, plan.BaseDigest())
}

func TestFailedRestoreIsNotRetryable(t *testing.T) {
	c := qt.New(t)
	plan := updatePlan(c)
	ops := applyOps{lock: migrationwrite.WithMigrationDirectoryLock, write: func(plan *Plan, file FileChange) error {
		err := committedWrite(plan, file)
		name := filepath.Join(plan.scope.Path(), file.Path)
		return errors.Join(err, os.Remove(name), os.Mkdir(name, 0o700))
	}}
	_, err := ops.apply(t.Context(), plan, passingGates{})
	c.Assert(err, qt.ErrorIs, fsdurable.ErrReplacementCommitted)
	c.Assert(agentdiag.Of(err).Code, qt.Equals, agentdiag.CodeRollbackFailed)
	c.Assert(agentdiag.Of(err).Retryable, qt.IsFalse)
	c.Assert(err, qt.ErrorMatches, "(?s).*rollback failed.*")
}

func TestAppliedResultSurvivesLockReleaseError(t *testing.T) {
	c := qt.New(t)
	plan := updatePlan(c)
	releaseErr := errors.New("lock release failed")
	ops := applyOps{write: writeOne, lock: func(ctx context.Context, _ string, _ time.Duration, run func(context.Context) error) error {
		return errors.Join(run(ctx), releaseErr)
	}}
	result, err := ops.apply(t.Context(), plan, passingGates{})
	c.Assert(err, qt.ErrorIs, releaseErr)
	c.Assert(result, qt.IsNotNil)
	c.Assert(result.ResultDigest, qt.Not(qt.Equals), result.BaseDigest)
	c.Assert(result.RolledBack, qt.IsFalse)
}
