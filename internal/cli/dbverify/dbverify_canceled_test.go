package dbverify_test

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"
	"modernc.org/sqlite"

	"ptah.run/internal/cli/dbverify"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/exitcode"
)

// interrupts counts the SQL functions this test binary registered: the driver
// takes each name once in a process.
var interrupts atomic.Int64

// An operator who interrupts a run reads that it was canceled, in the report as
// on standard error, and not what the driver and the session each made of it.
func TestVerify_FailurePath_ReportsACancellation(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	// The second assertion interrupts the run itself, so the first one has
	// always finished by then.
	interrupt := fmt.Sprintf("interrupt_verify_%d", interrupts.Add(1))
	c.Assert(sqlite.RegisterScalarFunction(interrupt, 0,
		func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			cancel()
			return int64(1), nil
		}), qt.IsNil)
	url := fixture(c, "free")
	checks := writeChecks(c, filepath.Join(c.TempDir(), "checks"), "010_interrupt.sql",
		`-- +ptah check name="first" assert="SELECT 1 = 2"`+"\n"+
			`-- +ptah check name="second" assert="SELECT `+interrupt+`()"`+"\n"+
			`-- +ptah check name="third" assert="SELECT 1"`+"\n")
	cmd := dbverify.NewVerifyCommand()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"--db-url", url, "--checks", checks, "--format", "json"})

	err := cmd.ExecuteContext(ctx)

	c.Assert(err, qt.ErrorIs, cmdutil.ErrCanceled)
	c.Assert(exitcode.Code(err, 0), qt.Equals, 2)
	c.Assert(stderr.String(), qt.Equals, "error: canceled\n")
	var report struct {
		Verdict string `json:"verdict"`
		Results []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"results"`
		Error map[string]string `json:"error"`
	}
	c.Assert(json.Unmarshal(stdout.Bytes(), &report), qt.IsNil, qt.Commentf("%s", stdout.String()))
	c.Assert(report.Verdict, qt.Equals, "incomplete")
	c.Assert(report.Results[0].Name, qt.Equals, "first")
	c.Assert(report.Results[0].Status, qt.Equals, "failed")
	c.Assert(report.Error, qt.DeepEquals, map[string]string{"message": "canceled"})
}
