package root_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/root"
)

// servedPage runs "ptah schema serve" until it answers one request and returns
// the page.
func servedPage(c *qt.C, args ...string) string {
	c.Helper()
	ctx, cancel := context.WithCancel(c.Context())
	defer cancel()
	database := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "app.db"))
	cmd := root.NewRootCommand()
	reader, writer := io.Pipe()
	cmd.SetOut(writer)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(append([]string{"schema", "serve", "--db-url", database, "--addr", "127.0.0.1:0"}, args...))
	done := make(chan error, 1)
	go func() {
		err := cmd.ExecuteContext(ctx)
		done <- err
		_ = writer.CloseWithError(fmt.Errorf("the command ended: %w", err))
	}()

	line, err := bufio.NewReader(reader).ReadString('\n')
	c.Assert(err, qt.IsNil)
	_, address, found := strings.Cut(strings.TrimSpace(line), " on ")
	c.Assert(found, qt.IsTrue, qt.Commentf("%q", line))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, http.NoBody)
	c.Assert(err, qt.IsNil)
	response, err := http.DefaultClient.Do(request)
	c.Assert(err, qt.IsNil)
	defer response.Body.Close()
	page, err := io.ReadAll(response.Body)
	c.Assert(err, qt.IsNil)

	cancel()
	c.Assert(<-done, qt.IsNil)
	return string(page)
}

// writeTableModel declares one table in a directory of annotated Go structs.
func writeTableModel(c *qt.C, dir, table string) {
	c.Helper()
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "models.go"), fmt.Appendf(nil, `package models

//ptah:schema:table name=%q
type Model struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64
}
`, table), 0o600), qt.IsNil)
}

// TestSchemaServe_ReadsARootDirAsOnePath puts the declared table in a directory
// with a comma in its name, beside the two directories its halves would name.
func TestSchemaServe_ReadsARootDirAsOnePath(t *testing.T) {
	tests := []struct {
		name string
		// variable is the value of PTAH_ROOT_DIR, below the test directory, and
		// dirs the values of --root-dir. An empty variable gives no value.
		variable string
		dirs     []string
		want     []string
		unwanted []string
	}{
		{name: "the flag", dirs: []string{"a,b"}, want: []string{"whole_table"}, unwanted: []string{"first_table", "second_table"}},
		{name: "the variable", variable: "a,b", want: []string{"whole_table"}, unwanted: []string{"first_table", "second_table"}},
		{name: "two flags", dirs: []string{"a", "a,b"}, want: []string{"whole_table", "first_table"}, unwanted: []string{"second_table"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			base := t.TempDir()
			writeTableModel(c, filepath.Join(base, "a,b"), "whole_table")
			writeTableModel(c, filepath.Join(base, "a"), "first_table")
			writeTableModel(c, filepath.Join(base, "b"), "second_table")
			t.Chdir(base)
			t.Setenv("PTAH_ROOT_DIR", test.variable)
			var args []string
			for _, dir := range test.dirs {
				args = append(args, "--root-dir", dir)
			}

			page := servedPage(c, args...)

			for _, table := range test.want {
				c.Assert(page, qt.Contains, "<h3>"+table+"</h3>")
			}
			for _, table := range test.unwanted {
				c.Assert(page, qt.Not(qt.Contains), table)
			}
		})
	}
}
