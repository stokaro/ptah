package atlas

// White-box testing required: the CLI cannot inject a lock loss between
// the last statement and the return of the lock callback. The callback
// also lets this test check output before the caller learns the verdict.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/dblock"
	"ptah.run/migration/migrator"
)

type applyFailureDetails struct{ Text, Stmt string }

func assertApplyVerdict(c *qt.C, err, want error) {
	c.Helper()
	if want == nil {
		c.Assert(err, qt.IsNil)
		return
	}
	c.Assert(err, qt.ErrorIs, want)
}

func TestApplyReportWaitsForLockSettlement(t *testing.T) {
	statements := []string{"ALTER TABLE users ADD COLUMN email text", "CREATE UNIQUE INDEX ux ON users(email)"}
	loss := &dblock.LostError{Dialect: "postgres", Name: "apply"}
	failed := &migrator.MigrationExecutionError{StatementIndex: 2, Total: 2, Statement: statements[1], Err: errors.New("duplicate email")}
	for _, test := range []struct {
		name             string
		workErr, verdict error
		applied          int
		wantError        *applyFailureDetails
	}{
		{"lock held", nil, nil, 2, nil},
		{"lost after final statement", nil, loss, 2, &applyFailureDetails{Text: loss.Error()}},
		{"lost after SQL failure", failed, loss, 1, &applyFailureDetails{Text: loss.Error(), Stmt: statements[1]}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := &cobra.Command{}
			cmd.SetContext(c.Context())
			var out, diagnostics bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&diagnostics)
			run := func(ctx context.Context, use func(context.Context) error) error {
				assertApplyVerdict(c, use(ctx), test.workErr)
				c.Assert(out.String(), qt.Equals, "")
				return test.verdict
			}
			opts := atlasSchemaApplyOptions{autoApprove: true, format: "{{ json .Changes }}"}
			err := runUnderAtlasSchemaApplyLock(cmd, run, func(progress *atlasApplyProgress) (string, error) {
				report := atlasApplyDocument(opts, "postgres", statements, nil, nil)
				_, err := progress.prepareOutput(&out, opts, report, migrator.MigrationTxModeNone, nil)
				c.Assert(err, qt.IsNil)
				progress.dispatched = true
				progress.completed = test.workErr == nil
				return "", test.workErr
			})
			var report struct {
				Applied, Pending []string
				Error            *applyFailureDetails
			}
			c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil)
			c.Assert(report.Applied, qt.DeepEquals, statements[:test.applied])
			assertApplyVerdict(c, err, test.verdict)
			c.Assert(report.Error, qt.DeepEquals, test.wantError)
			c.Assert(append(make([]string, 0, len(report.Pending)), report.Pending...), qt.DeepEquals, statements[test.applied:])
		})
	}
}
