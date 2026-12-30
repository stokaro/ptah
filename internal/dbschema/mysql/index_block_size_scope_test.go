package mysql_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
	"ptah.run/internal/readscope"
)

// blockSizeServer is a fake MariaDB server whose selected database app holds
// the tables keep and other, both ROW_FORMAT=DYNAMIC, so each keeps an index
// block-size hint only SHOW CREATE TABLE reports. SHOW CREATE TABLE of other
// fails, as it does for an account that may not open the table. Each SHOW
// CREATE TABLE the server is sent is recorded in shown.
type blockSizeServer struct {
	mu          sync.Mutex
	shown       []string
	ddl         string
	partitioned bool
	ready       chan struct{}
}

// errShowCreateRefused is the answer to SHOW CREATE TABLE of other.
var errShowCreateRefused = errors.New("Error 1142 (42000): SELECT command denied to user 'app'@'%' for table `app`.`other`")

func (s *blockSizeServer) answer(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "SELECT DATABASE()"):
		return dbtest.QueryResult{Columns: []string{"DATABASE()"}, Rows: [][]driver.Value{{"app"}}}, nil
	case strings.TrimSpace(query) == "SELECT VERSION()":
		return dbtest.QueryResult{Columns: []string{"VERSION()"}, Rows: [][]driver.Value{{dbtest.MariaDBVersion}}}, nil
	case strings.Contains(query, "TABLE_TYPE IN ('BASE TABLE'"):
		return dbtest.QueryResult{
			Columns: []string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT", "TABLE_COLLATION", "ROW_FORMAT", "ENGINE", "DEFAULT_ENGINE", "CREATE_OPTIONS"},
			Rows: [][]driver.Value{
				{"keep", "BASE TABLE", "", "utf8mb4_uca1400_ai_ci", "Dynamic", "", "", ""},
				{"other", "BASE TABLE", "", "utf8mb4_uca1400_ai_ci", "Dynamic", "", "", ""},
			},
		}, nil
	case strings.Contains(query, "FROM information_schema.STATISTICS s"):
		return dbtest.QueryResult{
			Columns: []string{"INDEX_NAME", "TABLE_NAME", "COLUMN_NAME", "NON_UNIQUE", "INDEX_TYPE", "SUB_PART", "COLLATION", "INDEX_COMMENT", "hidden", "expr"},
			Rows: [][]driver.Value{
				{"PRIMARY", "keep", "id", int64(0), "BTREE", nil, "A", "", int64(0), nil},
				{"PRIMARY", "other", "id", int64(0), "BTREE", nil, "A", "", int64(0), nil},
			},
		}, nil
	case s.partitioned && strings.Contains(query, "FROM information_schema.PARTITIONS"):
		return dbtest.QueryResult{Columns: []string{"table", "partition", "method", "expression", "description", "subpartition", "comment"},
			Rows: [][]driver.Value{{"keep", "p0", "HASH", "id", "", "", ""}, {"keep", "p1", "HASH", "id", "", "", ""}}}, nil
	case strings.HasPrefix(strings.TrimSpace(query), "SHOW CREATE TABLE"):
		s.mu.Lock()
		s.shown = append(s.shown, strings.TrimSpace(query))
		if s.ready != nil && len(s.shown) == 2 {
			close(s.ready)
		}
		s.mu.Unlock()
		if s.ready != nil {
			select {
			case <-s.ready:
			case <-time.After(5 * time.Second):
				return dbtest.QueryResult{}, errors.New("SHOW CREATE queries did not overlap")
			}
		}
		if strings.Contains(query, "`other`") {
			return dbtest.QueryResult{}, errShowCreateRefused
		}
		ddl := s.ddl
		if ddl == "" {
			ddl = "CREATE TABLE `keep` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"
		}
		return dbtest.QueryResult{
			Columns: []string{"Table", "Create Table"},
			Rows:    [][]driver.Value{{"keep", ddl}},
		}, nil
	}
	return dbtest.QueryResult{}, nil
}

func TestReader_IndexBlockSizeWithoutMatchingStatistics_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := &blockSizeServer{ddl: `CREATE TABLE "keep" ("id" int, PRIMARY KEY ("id") KEY_BLOCK_SIZE=4, KEY "reported" ("id") KEY_BLOCK_SIZE=8)`}

	err := server.read(c, keepingTables(c.Context(), "keep"))

	c.Assert(err, qt.ErrorMatches, `.*table "keep": SHOW CREATE TABLE reports KEY_BLOCK_SIZE for index "reported" absent from STATISTICS`)
}

// read reads the server under ctx.
func (s *blockSizeServer) read(c *qt.C, ctx context.Context) error {
	c.Helper()
	db := dbtest.Open(c, dbtest.MySQLSession(dbtest.MariaDBVersion, dbtest.MySQLAllGrants, s.answer))
	_, err := mysql.NewMySQLReader(db.SQL, "").ReadSchemaContext(ctx)
	return err
}

// keepingTables is a run whose selectors keep only the tables named.
func keepingTables(ctx context.Context, tables ...string) context.Context {
	return readscope.Selecting(ctx, func(read readscope.Read) []bool {
		kept := make([]bool, len(read.Objects))
		for index, object := range read.Objects {
			kept[index] = object.Kind != readscope.Tables || slices.Contains(tables, object.Name)
		}
		return kept
	})
}

// A run that leaves a table out sends no SHOW CREATE TABLE for it, so a
// failure to read its definition does not fail the read of the tables the run
// keeps.
func TestReader_IndexBlockSizesFollowTheSelection_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := &blockSizeServer{}

	err := server.read(c, keepingTables(c.Context(), "keep"))

	c.Assert(err, qt.IsNil)
	c.Assert(server.shown, qt.DeepEquals, []string{"SHOW CREATE TABLE `app`.`keep`"})
}

// The control: a run that keeps every table reads both definitions, and the
// refusal of the second fails the read. Without it, the test above could pass
// on a server that never refuses.
func TestReader_IndexBlockSizesFollowTheSelection_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := &blockSizeServer{ready: make(chan struct{})}

	err := server.read(c, c.Context())

	c.Assert(err, qt.ErrorMatches, `(?s).*failed to read index block sizes: table "other": .*SELECT command denied.*`)
	c.Assert(server.shown, qt.ContentEquals, []string{"SHOW CREATE TABLE `app`.`keep`", "SHOW CREATE TABLE `app`.`other`"})
}

func TestReaderSharesTableDDLWithPartitionReader(t *testing.T) {
	c := qt.New(t)
	server := &blockSizeServer{partitioned: true, ddl: "CREATE TABLE `keep` (`id` int, PRIMARY KEY (`id`)) ENGINE=InnoDB PARTITION BY HASH(id) PARTITIONS 2"}
	c.Assert(server.read(c, keepingTables(c.Context(), "keep")), qt.IsNil)
	c.Assert(server.shown, qt.DeepEquals, []string{"SHOW CREATE TABLE `app`.`keep`"})
}
