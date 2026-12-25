package parser

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// targetGrammar is what the descriptor of the dialect a document is read as
// says about the DDL grammar this parser reads.
//
// known is false for a document read with no dialect and for a dialect name
// no descriptor carries, and the grammar is then the zero value. A rule that
// reads both permissively, taking the spelling of any engine, asks known; a
// rule that reads only a document of no dialect so asks for the empty name,
// and an unknown name gets the zero grammar's answer.
type targetGrammar struct {
	known   bool
	grammar descriptor.Grammar
	// nullableTypes is the descriptor's Comparison.NullableTypes: a bare type
	// is NOT NULL, and nullability is spelled in the type.
	nullableTypes bool
	// checkOwnColumnOnly is the descriptor's Columns.CheckOwnColumnOnly: a
	// CHECK written on a column may name that column alone.
	checkOwnColumnOnly bool
	// viewSQLSecurity reports that CREATE VIEW accepts a SQL SECURITY mode.
	viewSQLSecurity bool
	// family is the descriptor's Family, whose head's string rules a routine
	// of the quoted-body grammar is read with.
	family string
	// defaultSchema is the descriptor's DefaultSchema, the schema an
	// unqualified table name resolves to.
	defaultSchema string
	// batches reports the descriptor's Scripts.BatchSeparator: a client sends a
	// batch of statements, and a statement needs no semicolon after it.
	batches bool
	// labels reports a descriptor whose Scripts.Bodies are T-SQL, where a word
	// and one colon at the start of a statement are a label a GOTO jumps to.
	labels bool
	// ownedSequences is the descriptor's Conversion.OwnedSequences: a column
	// owns a sequence, so ALTER SEQUENCE ... OWNED BY names one.
	ownedSequences bool
	// identityColumns is the descriptor's Comparison.IdentityColumns: ALTER
	// COLUMN adds an identity, so ALTER COLUMN ... ADD GENERATED is read.
	identityColumns bool
	// collations is the descriptor's Columns.Collations: a column's COLLATE
	// names a collation the renderer writes and the comparison reads, so the
	// name is read unquoted, as the reader reports it.
	collations bool
	// namedDefaults is Columns.NamedDefaults: the target keeps a name for a
	// column's default, so CONSTRAINT name DEFAULT is read.
	namedDefaults bool
	// qualifiedCollations is the descriptor's
	// Grammar.Columns.QualifiedCollations: a column's COLLATE names a
	// collation by a name or a schema and a name, read into the one spelling
	// the renderer and the comparison use.
	qualifiedCollations bool
	// mysqlStrings is whether string constants are read as MySQL reads them
	// under its default sql_mode: a double-quoted token is a string, adjacent
	// strings are one constant, and _utf8mb4'x' introduces one with a
	// character set. Only the MySQL family declares double-quoted strings,
	// and its grammar holds the other two rules beside it.
	mysqlStrings bool
	// schemaAttributes reports a descriptor whose SchemaAttributesQuery gives
	// a schema a default character set and collation, so CREATE SCHEMA and
	// CREATE DATABASE take them; see [Parser.parseSchemaAttributes].
	schemaAttributes bool
	// operatorPrecedence is the descriptor's Comparison.OperatorPrecedence,
	// whose words tell a call from a group where the grammar refuses a tuple
	// in a group of its own.
	operatorPrecedence string
	// quotedNamesKeepCase is the descriptor's Comparison.QuotedNamesKeepCase:
	// a bare name folds to lower case and a quoted one keeps its case.
	quotedNamesKeepCase bool
	// temporaryDatabase is the descriptor's TemporaryDatabase, whose objects
	// the schema read refuses as temporary; see [Parser.databaseQualified].
	temporaryDatabase string
	// typesAsWritten is the descriptor's Comparison.TypeAffinity: the engine
	// stores the text of a declared type, comments included.
	typesAsWritten bool
}

// targetGrammars derives each dialect's grammar once per registry. A parser is
// made for every document and for every statement an owner declines, and a
// lookup copies the whole descriptor.
var targetGrammars = descriptortable.New(func(described descriptor.Dialect) targetGrammar {
	return targetGrammar{
		known:               described.Name != "",
		grammar:             described.Grammar,
		nullableTypes:       described.Comparison.NullableTypes,
		checkOwnColumnOnly:  described.Columns.CheckOwnColumnOnly,
		viewSQLSecurity:     described.Comparison.ViewSQLSecurity,
		family:              described.Family,
		defaultSchema:       described.DefaultSchema,
		batches:             described.Scripts.BatchSeparator != "",
		labels:              described.Scripts.Bodies == descriptor.BodiesTransactSQL,
		ownedSequences:      described.Conversion.OwnedSequences,
		identityColumns:     described.Comparison.IdentityColumns,
		collations:          described.Columns.Collations,
		namedDefaults:       described.Columns.NamedDefaults,
		qualifiedCollations: described.Grammar.Columns.QualifiedCollations,
		mysqlStrings:        described.Comparison.DoubleQuotedStrings,
		operatorPrecedence:  described.Comparison.OperatorPrecedence,
		quotedNamesKeepCase: described.Comparison.QuotedNamesKeepCase,
		schemaAttributes:    described.SchemaAttributesQuery != "",
		temporaryDatabase:   described.TemporaryDatabase,
		typesAsWritten:      described.Comparison.TypeAffinity,
	}
})

// providerEngine reports a document read for a named dialect no descriptor
// describes: an engine an executable provider serves.
func (p *Parser) providerEngine() bool {
	return p.dialect != "" && !p.target.known
}

// grammarOf returns what the descriptor of dialect says about its DDL
// grammar, and the zero value for a dialect no descriptor describes, the
// empty name among them.
func grammarOf(dialect string) targetGrammar {
	return targetGrammars.Get(dialect)
}
