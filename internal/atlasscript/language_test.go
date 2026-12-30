package atlasscript_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasscript"
)

func TestBoundReport(t *testing.T) {
	c := qt.New(t)
	db := openWith(c, "create table u(id integer, email text)", "insert into u values (3,'abc@example.com')")
	script := parse(c, `
 variable "limit" {
  type = number
  default = 1
 }
 locals { n = var.limit }
 script "query" "health" {
  query "ids" {
   sql = "select id from u limit ?"
   args = [local.n]
   rows { id = int }
  }
  query "detail" {
   sql = "select email from u where id in (select value from json_each(?))"
   args = [jsonencode(query.ids.rows[*].id)]
   format = CSV
   mask {
    columns = ["email"]
    method = PARTIAL
    keep_left = 1
    keep_right = 3
   }
  }
  output { message = "users: ${length(query.ids.rows)}" }
 }`)[0]
	opts := sqliteOptions()
	var out bytes.Buffer
	opts.Out = &out
	_, err := atlasscript.RunQuery(t.Context(), db, script, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "a***********com\nusers: 1\n")
}

func TestScriptAssertionRollback(t *testing.T) {
	c := qt.New(t)
	db := openWith(c, "create table u(id integer)")
	script := parse(c, `script "exec" "append" {
  exec { sql = "insert into u values (1)" }
  assert "empty" {
   sql = "select count(*)=0 from u"
   error_message = "table should be empty"
  }
 }`)[0]
	_, err := atlasscript.RunExec(t.Context(), db, script, sqliteOptions())
	c.Assert(err, qt.ErrorMatches, ".*table should be empty.*")
	c.Assert(column(c, db, "select count(*) from u"), qt.DeepEquals, []int64{0})
}

func TestScheduledKeyset(t *testing.T) {
	c := qt.New(t)
	db := openWith(c, "create table u(id integer)", "insert into u values (1),(2),(3)")
	script := parse(c, `script "loop" "purge" {
  iterator "keyset" {
   cursor { id = int }
   init { sql = "select id from u order by id limit ${ramp.size}" }
   next {
    sql = "select id from u where id > ? order by id limit ${ramp.size}"
    args = [cursor.id]
   }
  }
  do {
   exec {
    sql = "delete from u where id in (select value from json_each(?))"
    args = [jsonencode(iterator.keyset.batch[*].id)]
   }
   log { message = "batch ${self.index}" }
  }
  assert "empty" { sql = "select count(*)=0 from u" }
  policy {
   schedule { timeout = "2s" }
   ramp {
    stage {
     size = 1
     iterations = 1
    }
    stage { size = 2 }
   }
  }
 }`)[0]
	result, err := atlasscript.RunLoop(t.Context(), db, script, sqliteOptions())
	c.Assert(err, qt.IsNil)
	c.Assert(result.Batches, qt.Equals, 2)
	c.Assert(column(c, db, "select count(*) from u"), qt.DeepEquals, []int64{0})
}

func TestScriptLoopAssertionRollback(t *testing.T) {
	c := qt.New(t)
	db := openWith(c, "create table u(id integer)")
	script := parse(c, `script "loop" "add" {
 do {
 exec { sql = "insert into u values (1)" }
 assert "empty" {
 sql = "select count(*)=0 from u"
 error_message = "expected no rows"
 }
 }
 policy {
 schedule { limit = 1 }
 }
 }`)[0]
	_, err := atlasscript.RunLoop(t.Context(), db, script, sqliteOptions())
	c.Assert(err, qt.ErrorMatches, "(?s).*expected no rows.*")
	c.Assert(column(c, db, "select count(*) from u"), qt.DeepEquals, []int64{0})
}
