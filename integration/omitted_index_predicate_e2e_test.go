//go:build integration

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestOmittedIndexPredicateConvergesAndStillWarns(t *testing.T) {
	for _, row := range []struct {
		name, columnType string
		target           dbtarget.Engine
	}{
		{name: "mysql", columnType: "INT", target: dbtarget.MySQLAdmin},
		{name: "mariadb", columnType: "INT", target: dbtarget.MariaDBAdmin},
		{name: "clickhouse", columnType: "Int32", target: dbtarget.ClickHouse},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			url := partialIndexDatabase(c, ctx, row.target)
			path := filepath.Join(c.TempDir(), "partial.yaml")
			content := "tables:\n  docs:\n    columns:\n" +
				"      id: {type: " + row.columnType + ", nullable: false, primary: true}\n" +
				"      tenant: {type: " + row.columnType + ", nullable: false}\n" +
				"    indexes:\n      ix: {columns: [tenant], where: 'tenant > 1'}\n"
			c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
			args := []string{"schema", "apply", "--schema-file", path, "--db-url", url, "--auto-approve"}
			out, stderr, err := runPtahSplitStreams(ctx, args)
			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", out, stderr))
			c.Assert(stderr, qt.Contains, "index ix: partial index condition=tenant > 1 was skipped (unsupported)")
			out, stderr, err = runPtahSplitStreams(ctx, args)
			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", out, stderr))
			c.Assert(out, qt.Equals, "Schema is synced, no changes to be made.\n")
			c.Assert(stderr, qt.Contains, "index ix: partial index condition=tenant > 1 was skipped (unsupported)")
		})
	}
}

func partialIndexDatabase(c *qt.C, ctx context.Context, target dbtarget.Engine) string {
	c.Helper()
	if target == dbtarget.ClickHouse {
		return createdDevDialectDatabase(c, dbtarget.URL(c, target), "DROP DATABASE IF EXISTS %s", renameInPath)
	}
	return newUniqueKeyPrefixDatabase(c, ctx, target).url
}
