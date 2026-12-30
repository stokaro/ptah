package atlas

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

func TestApplyReportWaitsForLockSettlement(t *testing.T) {
	statements := []string{"ALTER TABLE users ADD COLUMN email text", "CREATE UNIQUE INDEX ux ON users(email)"}
	loss := &dblock.LostError{Dialect: "postgres", Name: "apply"}
	failed := &migrator.MigrationExecutionError{StatementIndex: 2, Total: 2, Statement: statements[1], Err: errors.New("duplicate email")}
	for _, test := range []struct {
		name             string
		workErr, verdict error
		applied          int
	}{
		{"lock held", nil, nil, 2},
		{"lost after final statement", nil, loss, 2},
		{"lost after SQL failure", failed, loss, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			cmd := &cobra.Command{}
			cmd.SetContext(c.Context())
			var out, diagnostics bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&diagnostics)
			run := func(ctx context.Context, use func(context.Context) error) error {
				err := use(ctx)
				if test.workErr != nil {
					c.Assert(err, qt.ErrorIs, test.workErr)
				} else {
					c.Assert(err, qt.IsNil)
				}
				c.Assert(out.String(), qt.Equals, "")
				return test.verdict
			}
			opts := atlasSchemaApplyOptions{autoApprove: true, format: "{{ json .Changes }}"}
			err := runUnderAtlasSchemaApplyLock(cmd, run, func(progress *atlasApplyProgress) (string, error) {
				report := atlasApplyDocument(opts, "postgres", statements, nil, nil)
				_, err := progress.prepareOutput(&out, opts, report, migrator.MigrationTxModeNone, nil)
				if err != nil {
					return "", err
				}
				progress.dispatched = true
				progress.completed = test.workErr == nil
				return "", test.workErr
			})
			var report struct {
				Applied, Pending []string
				Error            *struct{ Text, Stmt string }
			}
			c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil)
			c.Assert(report.Applied, qt.DeepEquals, statements[:test.applied])
			c.Assert(report.Pending, qt.HasLen, len(statements)-test.applied)
			if test.verdict == nil {
				c.Assert(err, qt.IsNil)
				c.Assert(report.Error, qt.IsNil)
				return
			}
			c.Assert(err, qt.ErrorIs, test.verdict)
			c.Assert(report.Error, qt.IsNotNil)
			c.Assert(report.Error.Text, qt.Equals, test.verdict.Error())
			if test.workErr != nil {
				c.Assert(report.Pending, qt.DeepEquals, statements[test.applied:])
				c.Assert(report.Error.Stmt, qt.Equals, statements[test.applied])
			} else {
				c.Assert(report.Error.Stmt, qt.Equals, "")
			}
		})
	}
}
