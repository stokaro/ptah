//go:build !js

package oracle_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/sijms/go-ora/v3/network"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
)

// The go-ora driver is tagged out of js/wasm, and the error below is its own,
// so this file is tagged out with it.

// concurrentDDLCatalog answers the constraint query of a read with ORA-12847
// the first failures times it is sent, counting each time in sent, and hands
// every read an empty result after that.
func concurrentDDLCatalog(failures int32, sent *atomic.Int32) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(query, "NVL(c.r_constraint_name, ' ')") {
			if sent.Add(1) <= failures {
				return dbtest.QueryResult{}, &network.OracleError{
					ErrCode: 12847,
					ErrMsg:  "ORA-12847: retry parsing due to concurrent DDL operation",
				}
			}
		}
		return dbtest.QueryResult{Columns: []string{"unused"}}, nil
	}
}

// TestReader_ParsesAgainAfterConcurrentDDL_HappyPath reads an account whose
// constraint query the server answers with ORA-12847 twice: the server asks for
// the statement to be parsed again because another session ran DDL, so the
// reader sends it again and the read succeeds on the third. Without the retry
// the read fails with `read constraints: ORA-12847` (stokaro/ptah#7473).
func TestReader_ParsesAgainAfterConcurrentDDL_HappyPath(t *testing.T) {
	c := qt.New(t)
	var sent atomic.Int32
	db := dbtest.Open(c, concurrentDDLCatalog(2, &sent))

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(read, qt.IsNotNil)
	c.Assert(sent.Load(), qt.Equals, int32(3))
}

// TestReader_ParsesAgainAfterConcurrentDDL_FailurePath reads an account whose
// constraint query the server answers with ORA-12847 every time. The reader
// sends it five times in all and then reports the server's error, so a server
// that keeps refusing does not hold the read forever.
func TestReader_ParsesAgainAfterConcurrentDDL_FailurePath(t *testing.T) {
	c := qt.New(t)
	var sent atomic.Int32
	db := dbtest.Open(c, concurrentDDLCatalog(100, &sent))

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.ErrorMatches, `oracle: read constraints: ORA-12847: retry parsing due to concurrent DDL operation.*`)
	c.Assert(read, qt.IsNil)
	c.Assert(sent.Load(), qt.Equals, int32(5))
}

// cancelingOnError answers as answer does, and calls cancel when the answer
// is an error, as a context that ends while the server answers does.
func cancelingOnError(answer dbtest.QueryHandler, cancel context.CancelFunc) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		result, err := answer(query, args)
		if err != nil {
			cancel()
		}
		return result, err
	}
}

// TestReader_ParsesAgainAfterConcurrentDDL_Canceled reads an account whose
// constraint query the server answers with ORA-12847 once, the context ending
// as the answer arrives. The reader stops waiting for the next attempt and
// reports the server's error with the context's, sending the query once. A
// wait that does not watch the context sleeps out its pause and reports the
// context's error alone.
func TestReader_ParsesAgainAfterConcurrentDDL_Canceled(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithCancel(c.Context())
	c.Cleanup(cancel)
	var sent atomic.Int32
	db := dbtest.Open(c, cancelingOnError(concurrentDDLCatalog(100, &sent), cancel))

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(ctx)

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(err, qt.ErrorMatches, `(?s)oracle: read constraints: ORA-12847: retry parsing due to concurrent DDL operation.*context canceled`)
	c.Assert(read, qt.IsNil)
	c.Assert(sent.Load(), qt.Equals, int32(1))
}
