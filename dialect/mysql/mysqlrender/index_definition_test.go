package mysqlrender_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqlrender"
	"ptah.run/dialect/mysql/mysqlschema"
)

// IndexDefinition writes every element a MySQL-family index can carry, in
// the order SHOW CREATE TABLE prints them, with each engine's word for an
// index the optimizer does not use. A key part is one column name, so a dot
// stays inside it: MySQL and MariaDB answer ERROR 1064 to a qualified part.
func TestIndexDefinition(t *testing.T) {
	full := mysqlast.Index{Name: "k`s", Unique: true, Type: "HASH", Comment: "it's",
		Parts:        []mysqlast.IndexPart{{Column: "name", Prefix: "7", Descending: true}, {Expression: "lower(email)"}, {Column: "app.id"}},
		KeyBlockSize: 8, Invisible: true}
	for _, test := range []struct {
		name, dialect, placement string
		index                    mysqlast.Index
		want                     string
	}{
		{"every element", "mysql", "ON `t`", full,
			"UNIQUE INDEX `k``s` ON `t` (`name` (7) DESC, (lower(email)), `app.id`) USING HASH KEY_BLOCK_SIZE=8 COMMENT 'it''s' INVISIBLE"},
		{"MariaDB's word", "mariadb", "", full,
			"UNIQUE INDEX `k``s` (`name` (7) DESC, (lower(email)), `app.id`) USING HASH KEY_BLOCK_SIZE=8 COMMENT 'it''s' IGNORED"},
		{"a FULLTEXT parser", "mysql", "", mysqlast.Index{Name: "ft", Type: "FULLTEXT", Parser: "ngram", Parts: []mysqlast.IndexPart{{Column: "body"}}},
			"FULLTEXT INDEX `ft` (`body`) WITH PARSER `ngram`"},
		// A primary key is written as its constraint always was: no name,
		// each column quoted whole, the method after the parts.
		{"a primary key", "mysql", "", mysqlast.Index{Name: "PRIMARY", Primary: true, Type: "HASH", Comment: "id", KeyBlockSize: 4,
			Parts: []mysqlast.IndexPart{{Column: "a.b"}, {Column: "name", Prefix: "7", Descending: true}}},
			"PRIMARY KEY (`a.b`, `name` (7) DESC) USING HASH KEY_BLOCK_SIZE=4 COMMENT 'id'"},
		{"a BTREE primary key", "mariadb", "", mysqlast.Index{Name: "PRIMARY", Primary: true, Type: "BTREE", Parts: []mysqlast.IndexPart{{Column: "id"}}},
			"PRIMARY KEY (`id`)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(strings.Join(mysqlrender.IndexDefinition(test.dialect, capability.ForDialect(test.dialect), test.index, test.placement), " "),
				qt.Equals, test.want)
		})
	}
}

// noBackslashEscapes is a MySQL session whose sql_mode names
// NO_BACKSLASH_ESCAPES, as the connector marks one.
var noBackslashEscapes = capability.ForDialect(platform.MySQL).With(capability.NoBackslashEscapes, true)

// An index comment is written as the session reads it: a backslash doubled
// under the default sql_mode, and kept single where the session reads it as
// itself.
func TestIndexDefinition_CommentForTheSession(t *testing.T) {
	index := mysqlast.Index{Name: "k", Comment: `C:\p's`, Parts: []mysqlast.IndexPart{{Column: "a"}}}
	for _, test := range []struct {
		name string
		caps capability.Capabilities
		want string
	}{
		{name: "the default sql_mode", caps: capability.ForDialect(platform.MySQL), want: "INDEX `k` (`a`) COMMENT 'C:\\\\p''s'"},
		{name: "NO_BACKSLASH_ESCAPES", caps: noBackslashEscapes, want: "INDEX `k` (`a`) COMMENT 'C:\\p''s'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(strings.Join(mysqlrender.IndexDefinition(platform.MySQL, test.caps, index, ""), " "), qt.Equals, test.want)
		})
	}
}

// QuoteString doubles each quote, and each backslash for a session that reads
// one as an escape.
func TestQuoteString(t *testing.T) {
	for _, test := range []struct {
		name, value string
		caps        capability.Capabilities
		want        string
	}{
		{name: "the default sql_mode", value: `a\b's`, caps: capability.ForDialect(platform.MySQL), want: `'a\\b''s'`},
		{name: "a set without the key", value: `a\b`, want: `'a\\b'`},
		{name: "NO_BACKSLASH_ESCAPES", value: `a\b's`, caps: noBackslashEscapes, want: `'a\b''s'`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlrender.QuoteString(test.value, test.caps), qt.Equals, test.want)
		})
	}
}

// RespellStrings writes each string of default-mode text for a session that
// reads a backslash as itself, and leaves the rest of the text, and all of it
// for any other session, as written.
func TestRespellStrings(t *testing.T) {
	for _, test := range []struct {
		name, text string
		caps       capability.Capabilities
		want       string
	}{
		{name: "an enum type", text: `enum('e\\f','it\'s','g')`, caps: noBackslashEscapes, want: `enum('e\f','it''s','g')`},
		{name: "a quoted default", text: `'C:\\p'`, caps: noBackslashEscapes, want: `'C:\p'`},
		{name: "no backslash", text: `enum('it''s','g')`, caps: noBackslashEscapes, want: `enum('it''s','g')`},
		{name: "a backslash outside a string", text: "set('a\\\\b') /* c\\d */", caps: noBackslashEscapes, want: "set('a\\b') /* c\\d */"},
		{name: "the default sql_mode", text: `enum('e\\f','it\'s')`, caps: capability.ForDialect(platform.MySQL), want: `enum('e\\f','it\'s')`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlrender.RespellStrings(test.text, test.caps), qt.Equals, test.want)
		})
	}
}

func replaceIndex(tableCopy bool) *mysqlast.ReplaceIndex {
	return &mysqlast.ReplaceIndex{Index: mysqlast.Index{Name: "k", Parts: []mysqlast.IndexPart{{Column: "a"}}, KeyBlockSize: 8}, TableCopy: tableCopy}
}

func replacePrimaryKey(tableCopy bool) *mysqlast.ReplaceIndex {
	return &mysqlast.ReplaceIndex{Index: mysqlast.Index{Name: mysqlast.PrimaryKeyName, Primary: true, Parts: []mysqlast.IndexPart{{Column: "id"}},
		KeyBlockSize: 8}, TableCopy: tableCopy}
}

// The replacement drops and adds the index, or the primary key, in one
// statement of its ALTER TABLE parent, with the table copy it asks for, or the online clause the
// parent asks for when it asks for none. A required copy survives an online
// request, so the server refuses the blocking rebuild rather than keeping
// the old hint.
func TestHandlers_RenderTheReplacement(t *testing.T) {
	registry := must.Must(mysqlrender.Registry())
	for _, test := range []struct {
		name, target string
		parent       ast.AlterTableNode
		payload      *mysqlast.ReplaceIndex
		want         string
	}{
		{"MySQL", "mysql", ast.AlterTableNode{Name: "app.t"}, replaceIndex(true),
			"ALTER TABLE `app`.`t` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8, ALGORITHM=COPY;"},
		{"MySQL, online", "mysql", ast.AlterTableNode{Name: "t", Algorithm: "INPLACE", Lock: "NONE"}, replaceIndex(true),
			"ALTER TABLE `t` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8, ALGORITHM=COPY, LOCK=NONE;"},
		{"MariaDB", "mariadb", ast.AlterTableNode{Name: "t"}, replaceIndex(false),
			"ALTER TABLE `t` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8;"},
		{"MariaDB, online", "mariadb", ast.AlterTableNode{Name: "t", Algorithm: "INPLACE", Lock: "NONE"}, replaceIndex(false),
			"ALTER TABLE `t` DROP INDEX `k`, ADD INDEX `k` (`a`) KEY_BLOCK_SIZE=8, ALGORITHM=INPLACE, LOCK=NONE;"},
		{"MySQL, a primary key", "mysql", ast.AlterTableNode{Name: "t"}, replacePrimaryKey(true),
			"ALTER TABLE `t` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) KEY_BLOCK_SIZE=8, ALGORITHM=COPY;"},
		{"MariaDB, a primary key", "mariadb", ast.AlterTableNode{Name: "t"}, replacePrimaryKey(false),
			"ALTER TABLE `t` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`) KEY_BLOCK_SIZE=8;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := renderer.ExtensionContext{Target: test.target, Capabilities: capability.ForDialect(test.target), Parent: &test.parent}

			statements, err := registry.Render(ctx, ast.AlterExtension, test.payload)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, []string{test.want})
		})
	}
}

// A replacement is refused where it cannot store the hint it writes: on a
// target without the ALGORITHM clause when it needs the copy, with a hint
// above MariaDB's limit, and on another engine.
func TestHandlers_RenderTheReplacement_FailurePath(t *testing.T) {
	registry := must.Must(mysqlrender.Registry())
	large := replaceIndex(false)
	large.Index.KeyBlockSize = 65536
	for _, test := range []struct {
		name, target string
		caps         capability.Capabilities
		payload      *mysqlast.ReplaceIndex
		wantIs       error
		wantErr      string
	}{
		{"no ALGORITHM clause", "mysql", capability.ForDialect("mysql").With(capability.AlterTableAlgorithmLock, false), replaceIndex(true),
			ptaherr.ErrUnsupportedFeature, `.*replacing index "k" needs ALGORITHM=COPY.*`},
		{"above the MariaDB limit", "mariadb", capability.ForDialect("mariadb"), large,
			ptaherr.ErrInvalidSchemaDiff, `.*KEY_BLOCK_SIZE 65536 exceeds the mariadb limit 65535.*`},
		{"another engine", "postgres", capability.ForDialect("postgres"), replaceIndex(false),
			ptaherr.ErrUnsupportedDialect, `.*MySQL index replacement on "postgres".*`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := renderer.ExtensionContext{Target: test.target, Capabilities: test.caps, Parent: &ast.AlterTableNode{Name: "t"}}

			statements, err := registry.Render(ctx, ast.AlterExtension, test.payload)

			c.Assert(err, qt.ErrorIs, test.wantIs)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A constraint carries a primary key's block-size hint for the MySQL family,
// and no other setting.
func TestValidateConstraintFacets(t *testing.T) {
	c := qt.New(t)
	hint := must.Must(schemaext.NewFacets(&mysqlschema.DesiredIndexBlockSize{KeyBlockSize: 8}))
	observed := must.Must(schemaext.NewFacets(&mysqlschema.ObservedIndexBlockSize{KeyBlockSize: 8, Retained: true}))
	table := must.Must(schemaext.NewFacets(&mysqlschema.DesiredTable{Engine: "InnoDB"}))

	c.Assert(mysqlrender.ValidateConstraintFacets(schemaext.Facets{}), qt.IsNil)
	c.Assert(mysqlrender.ValidateConstraintFacets(hint), qt.IsNil)
	c.Assert(mysqlrender.ValidateConstraintFacets(observed), qt.IsNil)
	c.Assert(mysqlrender.ValidateConstraintFacets(table), qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}

// functionalIndex is t_lower over the expression lower(code).
var functionalIndex = mysqlast.Index{Name: "t_lower", Parts: []mysqlast.IndexPart{{Expression: "lower(code)"}}}

// TestValidateIndexParts_FailurePath refuses a functional key part on
// MariaDB, which answers ERROR 1064 to one, naming the index and the
// expression.
func TestValidateIndexParts_FailurePath(t *testing.T) {
	c := qt.New(t)

	err := mysqlrender.ValidateIndexParts(platform.MariaDB, functionalIndex)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `unsupported feature: mariadb: index t_lower indexes the expression lower\(code\), `+
		`and MariaDB has no functional key part; index a generated column that computes it instead`)
}

// TestValidateIndexParts_HappyPath accepts a functional key part on MySQL,
// which builds one, and a column key part on MariaDB.
func TestValidateIndexParts_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		index   mysqlast.Index
	}{
		{name: "a functional key part on MySQL", dialect: platform.MySQL, index: functionalIndex},
		{name: "a column key part on MariaDB", dialect: platform.MariaDB,
			index: mysqlast.Index{Name: "t_code", Parts: []mysqlast.IndexPart{{Column: "code", Prefix: "10", Descending: true}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlrender.ValidateIndexParts(test.dialect, test.index), qt.IsNil)
		})
	}
}

func TestOnlinePartitionOptions(t *testing.T) {
	registry := must.Must(mysqlrender.Registry())
	for _, tc := range []struct {
		action string
		names  []string
		want   string
	}{
		{mysqlast.RemovePartitioning, nil, "LOCK=NONE REMOVE PARTITIONING"},
		{mysqlast.DropPartition, []string{"p0"}, "LOCK=NONE, DROP PARTITION"},
	} {
		t.Run(tc.action, func(t *testing.T) {
			c := qt.New(t)
			ctx := renderer.ExtensionContext{Target: "mysql", Capabilities: capability.ForDialect("mysql"), Parent: &ast.AlterTableNode{Name: "t", Algorithm: "INPLACE", Lock: "NONE"}}
			sql, err := registry.Render(ctx, ast.AlterExtension, &mysqlast.AlterPartitioning{Action: tc.action, Names: tc.names})
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.HasLen, 1)
			c.Assert(sql[0], qt.Contains, "ALGORITHM=INPLACE, "+tc.want)
		})
	}
}
