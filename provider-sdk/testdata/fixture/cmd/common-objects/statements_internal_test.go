package main

// White-box testing required: the host only sends well-ordered statements.
// These controls check that the fixture would catch malformed plans.

import (
	"database/sql"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"example.com/ptah-fixture-provider/backend"
)

func TestFixtureRequiresOneStatement(t *testing.T) {
	c := qt.New(t)
	const create = `FIXTURE {"op":"create_role","name":"reader"};`
	_, own, err := readStatement(create + create)
	c.Assert(own, qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, "unexpected content after the fixture statement")
}

func TestFixtureDependencyOrder(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "state.db")
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	access := backend.Access{Path: path, Querier: db}
	run := func(command statement) error { return apply(c.Context(), access, command) }
	grant := statement{Op: "grant", Kind: "table", Name: "items", Member: "reader", Privileges: []string{"SELECT"}}
	comment := statement{Op: "comment", Kind: "table", Name: "items", Text: "owned"}
	column := statement{Op: "comment", Kind: "column", Table: "items", Name: "id", Text: "key"}
	drop := statement{Op: "drop_role", Name: "reader"}
	c.Assert(run(grant), qt.ErrorMatches, "no role reader")
	c.Assert(run(statement{Op: "create_role", Name: "reader"}), qt.IsNil)
	c.Assert(run(grant), qt.ErrorMatches, "no table items")
	c.Assert(run(comment), qt.ErrorMatches, "no table items")
	c.Assert(run(column), qt.ErrorMatches, "no column id")
	_, err = db.ExecContext(c.Context(), "CREATE TABLE items (id INT)")
	c.Assert(err, qt.IsNil)
	c.Assert(run(grant), qt.IsNil)
	c.Assert(run(comment), qt.IsNil)
	c.Assert(run(column), qt.IsNil)
	c.Assert(run(drop), qt.ErrorMatches, "role reader still has grants or memberships")
	c.Assert(dropTableState(access, "items"), qt.IsNil)
	held, err := loadState(path)
	c.Assert(err, qt.IsNil)
	c.Assert(held.Grants, qt.HasLen, 0)
	c.Assert(held.Comments, qt.HasLen, 0)
	c.Assert(run(statement{Op: "create_role", Name: "staff", Kind: "group"}), qt.IsNil)
	c.Assert(run(statement{Op: "add_member", Name: "staff", Member: "reader"}), qt.IsNil)
	c.Assert(run(statement{Op: "drop_role", Name: "staff"}), qt.ErrorMatches, "role staff still has grants or memberships")
	c.Assert(run(statement{Op: "remove_member", Name: "staff", Member: "reader"}), qt.IsNil)
	c.Assert(run(drop), qt.IsNil)
}
