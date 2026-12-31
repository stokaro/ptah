//go:build unix

package planapproval_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/planapproval"
)

// TestVerifyReportsADeadline_FailurePath ends ssh-keygen while it is working.
// The killed program leaves an error of its own, and the deadline is the
// reason a reader can act on. The stand-in is a shell script, so the case
// exists on Unix only.
func TestVerifyReportsADeadline_FailurePath(t *testing.T) {
	c := qt.New(t)
	planPath, keyPath, allowedSigners := approvalFixture(c, "alice@example.com")
	c.Assert(planapproval.Sign(c.Context(), planPath, keyPath), qt.IsNil)
	bin := c.TempDir()
	// #nosec G306 -- the stand-in has to be executable, in the test's own directory
	c.Assert(os.WriteFile(filepath.Join(bin, "ssh-keygen"), []byte("#!/bin/sh\nexec sleep 30\n"), 0o700), qt.IsNil)
	c.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(c.Context(), 300*time.Millisecond)
	defer cancel()

	_, err := planapproval.Verify(ctx, planapproval.VerifyOptions{
		PlanPath: planPath, Plan: readPlan(c, planPath), AllowedSigners: allowedSigners, Signer: "alice@example.com",
	})

	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
	c.Assert(err, qt.ErrorMatches, `ssh-keygen verify: context deadline exceeded`)
}
