package lint_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// tableState is the state of orders one row starts from.
type tableState struct {
	columns []lintext.BaselineColumn
	indexes []lintext.BaselineIndex
}

// analyzeShape lints one migration against the cost fixture with a whole state.
func analyzeShape(c *qt.C, dialect, alter string, state tableState) lint.Analysis {
	c.Helper()
	opts := costOptions(dialect, state.columns)
	opts.BaselineIndexes = state.indexes
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(costFS(alter)), opts)
	c.Assert(err, qt.IsNil)
	return analysis
}

// ofEngine is the column with its table in another storage engine, and
// ofPartitioned the column of a table with a PARTITION BY clause.
func ofEngine(column lintext.BaselineColumn, engine string) lintext.BaselineColumn {
	column.TableEngine = engine
	return column
}

func ofPartitioned(column lintext.BaselineColumn) lintext.BaselineColumn {
	column.TablePartitioned = true
	return column
}

// computedColumn is a generated column of orders.
func computedColumn(column lintext.BaselineColumn) lintext.BaselineColumn {
	column.Generated = true
	return column
}

// methodKey is a key of orders over one column with an access method of its own.
func methodKey(name, method, column string) lintext.BaselineIndex {
	key := costKey(name, column)
	key.Method = method
	return key
}

// lastStatementRules are the rules that report the last statement of alter, which
// has one statement a line.
func lastStatementRules(findings []lint.Finding, alter string) []string {
	last := strings.Count(alter, "\n") + 1
	return rulesOf(slices.DeleteFunc(findings, func(finding lint.Finding) bool { return finding.Line != last }))
}

const (
	convertToBin = "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;"
	modifyToBin  = "ALTER TABLE orders MODIFY note VARCHAR(5) COLLATE utf8mb4_bin;"
	widenNote    = "ALTER TABLE orders MODIFY note VARCHAR(9);"
	setNotNull   = "ALTER TABLE orders MODIFY total INT NOT NULL;"
	firstTotal   = "ALTER TABLE orders MODIFY total INT FIRST;"
)

// TestInPlaceRule_MakesNoClaimForAnUnmeasuredTable pins the shapes of a table for
// which a server copies it or holds writes back, though it applies the same statement
// in place on a plain table. The generic warning about a
// blocking ALTER TABLE has to stay.
func TestInPlaceRule_MakesNoClaimForAnUnmeasuredTable(t *testing.T) {
	note := utf8mb4Collated("note", "varchar(5)", "utf8mb4_unicode_ci")
	old := costCollated("note", "varchar(5)", "utf8mb3", "utf8mb3", "utf8mb3_unicode_ci", "utf8mb3_unicode_ci")
	total := nullableTotal()
	expression := lintext.BaselineIndex{Version: 2, Table: "orders", Name: "k", Method: "BTREE", Parts: []lintext.BaselineIndexPart{{}}}
	unnamed := lintext.BaselineIndex{Version: 2, Table: "orders", Name: "k", Method: "BTREE", Incomplete: true}
	stored := computedColumn(utf8mb4Collated("body", "varchar(5)", "utf8mb4_unicode_ci"))
	storedTotal := computedColumn(costColumn("doubled", "int", "", "utf8mb4"))
	uniqueKey := costKey("k", "total")
	uniqueKey.Unique = true
	tests := []struct {
		name, dialect, alter string
		state                tableState
	}{
		{name: "CONVERT with a key over an expression", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{expression}}},
		{name: "CONVERT from utf8mb3 with a key over an expression", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{old}, indexes: []lintext.BaselineIndex{expression}}},
		{name: "CONVERT of a table whose only text is a key over an expression", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{total}, indexes: []lintext.BaselineIndex{expression}}},
		{name: "CONVERT with a key part nobody could name", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{unnamed}}},
		{name: "CONVERT with a generated text column", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note, stored}}},
		{name: "CONVERT from utf8mb3 with a generated text column", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{old, stored}}},
		{name: "CONVERT with a generated number", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note, storedTotal}}},
		{name: "CONVERT of a MyISAM table", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(note, "MyISAM")}}},
		{name: "CONVERT of a MyISAM table with no text", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(total, "MyISAM")}}},
		{name: "CONVERT of an Aria table", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(note, "Aria")}}},
		{name: "CONVERT of a table whose engine is not known", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(note, "")}}},
		{name: "CONVERT of a column of a type nobody could read", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{utf8mb4Collated("note", "varchar(5) /*M!100301 COMPRESSED*/", "utf8mb4_unicode_ci")}}},
		{name: "CONVERT of a partitioned table", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofPartitioned(note)}}},
		{name: "CONVERT of a LONGTEXT, which MySQL holds writes back for", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{costColumn("body", "longtext", "utf8mb3", "utf8mb3")}}},
		{name: "a collation change of a partitioned table", dialect: "mysql", alter: modifyToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofPartitioned(note)}}},
		{name: "a collation change of a MyISAM table", dialect: "mysql", alter: modifyToBin,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(note, "MyISAM")}}},
		{name: "a wider VARCHAR in a MyISAM table", dialect: "mysql", alter: widenNote,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(note, "MyISAM")}}},
		{name: "a wider VARCHAR beside a hash key", dialect: "mariadb", alter: widenNote,
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{methodKey("k", "HASH", "body")}}},
		{name: "a rebuild of a prefix primary key beside a FULLTEXT key", dialect: "mariadb",
			alter: "ALTER TABLE orders MODIFY note VARCHAR(5) COLLATE utf8mb4_bin;",
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{
				methodKey("k", "FULLTEXT", "body"), {Version: 2, Table: "orders", Name: "PRIMARY", Method: "BTREE", Primary: true, Unique: true,
					Parts: []lintext.BaselineIndexPart{{Column: "note", Prefix: 2}}}}}},
		{name: "NOT NULL dropped from the key the rows are stored by", dialect: "mysql", alter: "ALTER TABLE orders MODIFY total INT;",
			state: tableState{columns: []lintext.BaselineColumn{notNullTotal()}, indexes: []lintext.BaselineIndex{uniqueKey}}},
		{name: "a comment in a MyISAM table", dialect: "mysql", alter: "ALTER TABLE orders MODIFY total INT COMMENT 'c';",
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(total, "MyISAM")}}},
		{name: "a column moved beside a FULLTEXT key", dialect: "mysql", alter: firstTotal,
			state: tableState{columns: []lintext.BaselineColumn{total}, indexes: []lintext.BaselineIndex{methodKey("k", "FULLTEXT", "body")}}},
		{name: "a statement before that adds a key", dialect: "mysql", alter: "CREATE INDEX k ON orders (note);\n" + modifyToBin,
			state: tableState{columns: []lintext.BaselineColumn{note}}},
		{name: "a statement before that changes the engine", dialect: "mysql", alter: "ALTER TABLE orders ENGINE = MyISAM;\n" + convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note}}},
		{name: "a statement before that changes the same column", dialect: "mysql", alter: "ALTER TABLE orders MODIFY note VARCHAR(20);\n" + widenNote,
			state: tableState{columns: []lintext.BaselineColumn{note}}},
		{name: "a statement before that changes a column of a table converted later", dialect: "mysql",
			alter: "ALTER TABLE orders MODIFY total INT NOT NULL;\n" + convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note, total}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			judged := lastStatementRules(analyzeShape(c, test.dialect, test.alter, test.state).Findings(), test.alter)
			c.Assert(judged, qt.Not(qt.Contains), "rewrite/in-place-column-change")
			c.Assert(judged, qt.Contains, "locking/blocking-alter-table")
		})
	}
}

// TestSetNotNull_PromisesNoWritesForAnUnmeasuredTable pins the tables that MySQL or
// MariaDB rebuild for a new NOT NULL by a copy or with writes held back. The rule
// that names the rebuild must not say that writes continue.
func TestSetNotNull_PromisesNoWritesForAnUnmeasuredTable(t *testing.T) {
	total := nullableTotal()
	storedTotal := computedColumn(costColumn("doubled", "int", "", "utf8mb4"))
	tests := []struct {
		name, dialect, alter string
		state                tableState
	}{
		{name: "NOT NULL in a MyISAM table", dialect: "mysql", alter: setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{ofEngine(total, "MyISAM")}}},
		{name: "NOT NULL beside a FULLTEXT key", dialect: "mysql", alter: setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{total}, indexes: []lintext.BaselineIndex{methodKey("k", "FULLTEXT", "body")}}},
		{name: "NOT NULL beside a SPATIAL key", dialect: "mysql", alter: setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{total}, indexes: []lintext.BaselineIndex{methodKey("k", "SPATIAL", "place")}}},
		{name: "NOT NULL beside a stored column", dialect: "mariadb", alter: setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{total, storedTotal}}},
		{name: "NOT NULL on a TIMESTAMP", dialect: "mariadb", alter: "ALTER TABLE orders MODIFY at TIMESTAMP NOT NULL;",
			state: tableState{columns: []lintext.BaselineColumn{costColumn("at", "timestamp", "", "latin1")}}},
		{name: "NOT NULL after a statement that adds a key", dialect: "mysql", alter: "CREATE FULLTEXT INDEX k ON orders (note);\n" + setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{total}}},
		{name: "NOT NULL with a type change that copies", dialect: "mysql", alter: "ALTER TABLE orders MODIFY total BIGINT NOT NULL;",
			state: tableState{columns: []lintext.BaselineColumn{total}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			findings := analyzeShape(c, test.dialect, test.alter, test.state).Findings()
			c.Assert(lastStatementRules(findings, test.alter), qt.Not(qt.Contains), "rewrite/in-place-column-change")
			message := messageOf(findings, "rewrite/set-not-null")
			c.Assert(message, qt.Contains, "NOT NULL rebuilds the table, and writes can wait for that")
			c.Assert(message, qt.Not(qt.Contains), "writes continue but")
			c.Assert(messageOf(findings, "data-dependent/set-not-null"), qt.Not(qt.Contains), "writes allowed")
		})
	}
}

// TestInPlaceRule_ClaimsTheMeasuredShapes is the other side of
// [TestInPlaceRule_MakesNoClaimForAnUnmeasuredTable]: a shape both servers were
// measured to apply the statement in place for keeps its finding.
func TestInPlaceRule_ClaimsTheMeasuredShapes(t *testing.T) {
	note := utf8mb4Collated("note", "varchar(5)", "utf8mb4_unicode_ci")
	total := nullableTotal()
	expression := lintext.BaselineIndex{Version: 2, Table: "orders", Name: "k", Method: "BTREE", Parts: []lintext.BaselineIndexPart{{}}}
	stored := computedColumn(utf8mb4Collated("body", "varchar(5)", "utf8mb4_unicode_ci"))
	tests := []struct {
		name, dialect, alter string
		state                tableState
	}{
		{name: "CONVERT beside a FULLTEXT key over a column in the target set", dialect: "mysql", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{methodKey("k", "FULLTEXT", "gone")}}},
		{name: "CONVERT of a LONGTEXT on MariaDB", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{costColumn("body", "longtext", "utf8mb3", "utf8mb3")}}},
		{name: "CONVERT of a long CHAR on MariaDB", dialect: "mariadb", alter: convertToBin,
			state: tableState{columns: []lintext.BaselineColumn{costColumn("note", "char(64)", "utf8mb3", "utf8mb3")}}},
		{name: "a collation change beside a key over an expression", dialect: "mysql", alter: modifyToBin,
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{expression}}},
		{name: "a collation change beside a stored column", dialect: "mariadb", alter: modifyToBin,
			state: tableState{columns: []lintext.BaselineColumn{note, stored}}},
		{name: "a wider VARCHAR in a partitioned table", dialect: "mysql", alter: widenNote,
			state: tableState{columns: []lintext.BaselineColumn{ofPartitioned(note)}}},
		{name: "a wider VARCHAR under a FULLTEXT key", dialect: "mariadb", alter: widenNote,
			state: tableState{columns: []lintext.BaselineColumn{note}, indexes: []lintext.BaselineIndex{methodKey("k", "FULLTEXT", "note")}}},
		{name: "NOT NULL on a column a key covers", dialect: "mysql", alter: setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{total}, indexes: []lintext.BaselineIndex{costKey("k", "total")}}},
		{name: "NOT NULL after an UPDATE of the rows", dialect: "mysql", alter: "UPDATE orders SET total = 0 WHERE total IS NULL;\n" + setNotNull,
			state: tableState{columns: []lintext.BaselineColumn{total}}},
		{name: "a statement before that changes another column", dialect: "mysql", alter: "ALTER TABLE orders MODIFY total INT COMMENT 'c';\n" + widenNote,
			state: tableState{columns: []lintext.BaselineColumn{note, total}}},
		{name: "a statement before that changes another table", dialect: "mysql", alter: "ALTER TABLE customers ENGINE = MyISAM;\n" + widenNote,
			state: tableState{columns: []lintext.BaselineColumn{note}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			judged := lastStatementRules(analyzeShape(c, test.dialect, test.alter, test.state).Findings(), test.alter)
			c.Assert(judged, qt.Contains, "rewrite/in-place-column-change")
			c.Assert(judged, qt.Not(qt.Contains), "locking/blocking-alter-table")
		})
	}
}

// TestColumnTypeCopyRule_ReadsTheLongestEncodingOfAChar pins the CHAR whose
// longest encoding crosses 255 bytes from utf8mb3 to utf8mb4: MySQL copies the
// table for it, and the ones on both sides of the line stay in place.
func TestColumnTypeCopyRule_ReadsTheLongestEncodingOfAChar(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeCost(c, "mysql", "ALTER TABLE orders MODIFY note CHAR(64) CHARACTER SET utf8mb4;", costColumn("note", "char(64)", "utf8mb3", "utf8mb3"))
	c.Assert(messageOf(analysis.Findings(), "rewrite/alter-column-type"), qt.Contains,
		"but not, on MySQL, for one whose longest encoding crosses 255 bytes (192 to 256 here); MySQL refuses ALGORITHM=INSTANT and INPLACE")

	for _, length := range []string{"63", "86"} {
		t.Run(length, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeCost(c, "mysql", "ALTER TABLE orders MODIFY note CHAR("+length+") CHARACTER SET utf8mb4;",
				costColumn("note", "char("+length+")", "utf8mb3", "utf8mb3"))
			c.Assert(costCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
			c.Assert(rulesOf(analysis.Findings()), qt.Contains, "rewrite/in-place-column-change")
		})
	}
}

// TestInPlaceRule_NamesBothWaysToRenameAKeyedColumn pins the algorithm of a rename.
// MySQL refuses INSTANT for a column that a foreign key references, and such a
// column always has a key.
func TestInPlaceRule_NamesBothWaysToRenameAKeyedColumn(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeShape(c, "mysql", "ALTER TABLE orders CHANGE total amount INT;",
		tableState{columns: []lintext.BaselineColumn{nullableTotal()}, indexes: []lintext.BaselineIndex{costKey("k", "total")}})
	c.Assert(messageOf(analysis.Findings(), "rewrite/in-place-column-change"), qt.Contains,
		"changes the name as metadata (ALGORITHM=INSTANT, or INPLACE with LOCK=NONE on MySQL where a foreign key references the column)")
}
