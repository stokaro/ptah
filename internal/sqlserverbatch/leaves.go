package sqlserverbatch

import (
	"slices"
	"strings"
)

// Leaves returns the text of each statement the server runs from statements,
// in the order the text writes them, without the semicolon that ends it. The
// statements a block, an IF or a WHILE runs stand in for it, since BEGIN, END,
// a condition and an ELSE run nothing, and CREATE SCHEMA stands beside the
// elements it creates. An EXEC of a string literal stands for the statements
// the literal holds ([ExecText]), or for the literal's text where the reader
// cannot find its statements. An INSERT whose rows an EXEC returns stands
// beside what the EXEC runs: the server runs those statements, and then stores
// the rows. A procedure, function, trigger or view is one
// leaf: the server stores its body rather than runs it.
//
// Every judgment of what T-SQL text does reads it through this one walk: the
// safety rating in ptah.run/migration/safety, the refusal of transaction
// control in internal/txcontrol, and the resume of a migration no
// transaction wraps in ptah.run/migration/migrator, which [RunsSeveral] reads
// too. The migrator sends a whole block as one statement, so a judge that
// reads only the words a statement starts with sees BEGIN and misses the
// COMMIT inside it, and two walks agree when the second is written and stop
// agreeing when the first learns a new kind. The rating would then judge a
// statement the refusal lets through, or the other way round.
func Leaves(statements []Statement) []string {
	var leaves []string
	walk(statements, leafContext{}, func(leaf string, _ leafContext) {
		leaves = append(leaves, leaf)
	})
	return leaves
}

// RunsSeveral reports whether statements can commit part of their work and
// then fail, when no transaction wraps them: they run more than one leaf
// ([Leaves]) that changes something, a WHILE that runs a leaf any number of
// times, or an EXEC whose statements the text does not show, which a
// procedure's and computed text's are. A leaf that changes nothing is
// [ChangesNothing]'s. A migration that failed in such a statement cannot run
// it again safely: the server committed each leaf before the one that failed.
//
// An INSERT whose rows an EXEC returns is no exception, though the server runs
// the two as one statement. Measured on SQL Server 2022, `INSERT INTO log (v)
// EXEC ('INSERT INTO users VALUES (1); SELECT 1/0')` fails with Msg 8134, stores
// nothing in log and leaves the row in users. The SELECT that returns the rows
// is not a leaf that changes something, so an INSERT of a literal that holds
// nothing else is one statement here.
func RunsSeveral(statements []Statement) bool {
	changes := 0
	several := false
	walk(statements, leafContext{}, func(leaf string, context leafContext) {
		switch {
		case ChangesNothing(leaf), context.feedsInsert && readsOnly(leaf):
		case context.repeated, runsUnread(leaf):
			several = true
		default:
			changes++
		}
	})
	return several || changes > 1
}

// RunsOtherCode reports whether text, one batch, can run statements of its own or
// of the database after something ended the transaction around it: it calls a
// procedure, runs text the reader cannot read, holds a CATCH, or ends the
// transaction itself. A trigger is not in the text, so it is not judged here.
// A batch that does none of this stops where the server ends its transaction.
//
// CREATE and ALTER of a module run nothing of its body, and the procedures of
// [Describes] run no code of the database.
func RunsOtherCode(text string) bool {
	statements, err := Read(text)
	if err != nil {
		return true
	}
	if len(statements) == 1 && statements[0].Kind == Module {
		return false
	}
	return strings.Contains(strings.ToUpper(text), "CATCH") || slices.ContainsFunc(Leaves(statements), func(leaf string) bool {
		if name, ok := CalledProcedure(leaf); ok {
			return !Describes(name)
		}
		p, err := newParser(leaf)
		return err != nil || slices.Contains([]string{"COMMIT", "ROLLBACK"}, p.keyword(0)) || runsUnread(leaf)
	})
}

// ReadsLastResult reports whether text, one batch, can read what the statement
// before it left in @@ROWCOUNT or @@ERROR, which outlive the batch. CREATE and
// ALTER of a module store the read and do not run it.
func ReadsLastResult(text string) bool {
	upper := strings.ToUpper(text)
	if !strings.Contains(upper, "@@ROWCOUNT") && !strings.Contains(upper, "ROWCOUNT_BIG") && !strings.Contains(upper, "@@ERROR") {
		return false
	}
	statements, err := Read(text)
	return err != nil || len(statements) != 1 || statements[0].Kind != Module
}

// Describes reports the name of a system procedure that renames an object or
// writes what the catalog says about one, in the transaction around it.
func Describes(name []string) bool {
	last := len(name) - 1
	return (last == 0 || last == 1 && strings.EqualFold(name[0], "sys")) && slices.Contains([]string{
		"sp_addextendedproperty", "sp_dropextendedproperty", "sp_refreshsqlmodule", "sp_refreshview", "sp_rename", "sp_updateextendedproperty",
	}, strings.ToLower(name[last]))
}

// ChangesNothing reports a T-SQL statement whose effect ends with its batch:
// a DECLARE or SET of a variable, or a PRINT.
func ChangesNothing(statement string) bool {
	p, err := newParser(statement)
	if err != nil || len(p.tokens) == 0 {
		return false
	}
	switch p.keyword(0) {
	case "PRINT":
		return true
	case "DECLARE", "SET":
		return len(p.tokens) > 1 && strings.HasPrefix(p.tokens[1].Value, "@") && !strings.HasPrefix(p.tokens[1].Value, "@@")
	default:
		return false
	}
}

// readsOnly reports a SELECT that writes its rows to no table.
func readsOnly(leaf string) bool {
	p, err := newParser(leaf)
	if err != nil || p.keyword(0) != "SELECT" {
		return false
	}
	for index := range p.tokens {
		if p.keyword(index) == "INTO" {
			return false
		}
	}
	return true
}

// runsUnread reports a leaf that runs statements its text does not show: an
// EXEC that [ExecText] does not read, one that gives an INSERT its rows, or a
// procedure named with no EXEC.
func runsUnread(leaf string) bool {
	statements, err := Read(leaf)
	if err != nil || len(statements) != 1 {
		return true
	}
	if statements[0].Kind == Call {
		return true
	}
	p, err := newParser(leaf)
	if err != nil {
		return true
	}
	return isExecute(p.keyword(0)) || len(statements[0].Statements) > 0
}

// leafContext is where a leaf stands.
type leafContext struct {
	// repeated says a WHILE runs the leaf.
	repeated bool
	// feedsInsert says the leaf runs in the EXEC whose rows an INSERT stores.
	feedsInsert bool
}

// walk calls visit with each leaf of statements, as [Leaves] defines them, and
// where it stands.
func walk(statements []Statement, context leafContext, visit func(leaf string, context leafContext)) {
	for _, statement := range statements {
		switch statement.Kind {
		case Block, If:
			walk(statement.Statements, context, visit)
		case While:
			walk(statement.Statements, leafContext{repeated: true, feedsInsert: context.feedsInsert}, visit)
		case Schema:
			visit(strings.TrimSuffix(statement.Head, ";"), context)
			walk(statement.Statements, context, visit)
		case Simple, Call:
			leaf := strings.TrimSuffix(statement.SQL, ";")
			if len(statement.Statements) > 0 {
				visit(leaf, context)
				walk(statement.Statements, leafContext{repeated: context.repeated, feedsInsert: true}, visit)
				continue
			}
			text, ok := ExecText(leaf)
			if !ok {
				visit(leaf, context)
				continue
			}
			inner, err := Read(text)
			if err != nil {
				visit(strings.TrimSpace(text), context)
				continue
			}
			walk(inner, context, visit)
		default:
			visit(strings.TrimSuffix(statement.SQL, ";"), context)
		}
	}
}
