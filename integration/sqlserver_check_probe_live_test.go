//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbexprprobe"
)

// TestResolveCheckExpressionsInParallelOnOneSQLServer_HappyPath resolves the
// same CHECKs over eight connections at once, four to each of two databases
// on one server, as Ptah runs comparing several databases of a shared server
// do. Each run resolves every CHECK. Named by the probe, a CHECK's name is
// held in tempdb, which every database shares, and a lock-taking read of
// tempdb's catalog waits on every other session's uncommitted temporary
// tables, so the runs waited on each other, and runs were chosen as deadlock
// victims or lost their transaction (stokaro/ptah#7392).
func TestResolveCheckExpressionsInParallelOnOneSQLServer_HappyPath(t *testing.T) {
	c := qt.New(t)
	databases := []string{sqlServerTableOf(c), sqlServerTableOf(c)}
	connections := make([]*dbschema.DatabaseConnection, 0, 8)
	for index := range 8 {
		connections = append(connections, connectDevDialect(c, databases[index%len(databases)]))
	}
	probes := make([]dbexprprobe.CheckExpressionProbe, 0, 20)
	for index := range 20 {
		probes = append(probes, dbexprprobe.CheckExpressionProbe{
			Key: strconv.Itoa(index), Columns: []dbexprprobe.CheckProbeColumn{{Name: "n", Type: "int"}},
			Expression: fmt.Sprintf("n > %d", index), Object: fmt.Sprintf("CHECK ck_%d on t", index),
		})
	}
	ctx, cancel := context.WithTimeout(c.Context(), 3*time.Minute)
	c.Cleanup(cancel)
	results := make(chan error, len(connections)*5)
	resolved := make(chan map[string]string, len(connections)*5)
	var runs sync.WaitGroup
	for _, connection := range connections {
		runs.Go(func() {
			for range 5 {
				got, err := dbexprprobe.ResolveCheckExpressions(ctx, connection, probes)
				results <- err
				expressions := make(map[string]string, len(got))
				for key, expression := range got {
					expressions[key] = expression.Expression
				}
				resolved <- expressions
			}
		})
	}

	runs.Wait()
	close(results)
	close(resolved)

	var failures []error
	for err := range results {
		failures = append(failures, err)
	}
	c.Assert(errors.Join(failures...), qt.IsNil)
	want := make(map[string]string, len(probes))
	for index := range probes {
		want[strconv.Itoa(index)] = fmt.Sprintf("([n]>(%d))", index)
	}
	for expressions := range resolved {
		c.Assert(expressions, qt.DeepEquals, want)
	}
}
