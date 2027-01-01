package mysqlrender

import (
	"fmt"
	"strings"
	"sync"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/tableref"
)

// QuoteIdentifier writes one stored name in backticks, doubling a backtick
// inside it. The name is written as it is: a backtick, double quote or bracket
// around it is part of the name, so a column stored as `"email"` is not the
// column email.
func QuoteIdentifier(identifier string) string {
	return quote(identifier)
}

// QuoteQualifiedIdentifier writes a name that may be schema-qualified, such as
// `app.users`, quoting each part as [QuoteIdentifier] does. A name that does
// not parse as a table reference is quoted whole.
func QuoteQualifiedIdentifier(identifier string) string {
	ref, ok := tableref.Parse(identifier)
	switch {
	case !ok:
		return quote(identifier)
	case !ref.Qualified:
		return quote(ref.Name)
	default:
		return quote(ref.Schema) + "." + quote(ref.Name)
	}
}

// QuoteString writes value as a string literal in single quotes, as a
// session with caps reads it, so the session stores value. Each single quote
// inside it is doubled. Under MySQL's and MariaDB's default sql_mode a
// backslash in a string escapes the character after it: measured on MySQL
// 26.10 and MariaDB 12.3, `'a\b'` stores a and a backspace and `'c\d'` stores
// cd, where `'a\\b'` stores the three characters. So each backslash is doubled
// too, unless caps has [capability.NoBackslashEscapes]: a session whose
// sql_mode names NO_BACKSLASH_ESCAPES reads a backslash as itself and stores a
// doubled one twice.
//
// A literal written for a session nobody knows yet, such as one in a
// migration file, takes caps without that key, which only a live session
// sets.
func QuoteString(value string, caps capability.Capabilities) string {
	if dialectlexer.ForSession(platform.MySQL, caps).BackslashEscapes {
		value = strings.ReplaceAll(value, `\`, `\\`)
	}
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// RespellStrings writes text, SQL that reads as the default sql_mode reads
// it, as a session with caps reads the same characters. Under
// [capability.NoBackslashEscapes] each single-quoted string that holds a
// backslash is written again by [QuoteString], so `'a\\b'` becomes `'a\b'` and
// the escaped quote in `'it\'s'` two quotes; everything else in text, and all
// of it for any other session, is returned byte for byte.
//
// It is for a literal Ptah holds in its default-mode spelling: a quoted
// default read from a schema file, and the values of an ENUM or SET column
// type. SQL a user wrote, such as a view body, is not passed through it.
func RespellStrings(text string, caps capability.Capabilities) string {
	if dialectlexer.ForSession(platform.MySQL, caps).BackslashEscapes || !strings.Contains(text, `\`) {
		return text
	}
	opts := dialectlexer.Options(platform.MySQL)
	tokens := lexer.NewLexerWithOptions(text, opts)
	var b strings.Builder
	written := 0
	for token := tokens.NextToken(); token.Type != lexer.TokenEOF; token = tokens.NextToken() {
		literal := text[token.Start:token.End]
		if token.Type != lexer.TokenString || !strings.HasPrefix(literal, "'") || !strings.Contains(literal, `\`) {
			continue
		}
		value, ok := lexer.StringValue(literal, opts)
		if !ok {
			continue
		}
		b.WriteString(text[written:token.Start])
		b.WriteString(QuoteString(value, caps))
		written = token.End
	}
	b.WriteString(text[written:])
	return b.String()
}

// HiddenIndexWord is how dialect says whether the optimizer uses an index:
// MySQL's INVISIBLE and VISIBLE, MariaDB's IGNORED and NOT IGNORED. Each
// engine answers ERROR 1064 to the other's words.
func HiddenIndexWord(dialect string, invisible bool) string {
	if platform.NormalizeDialect(dialect) == platform.MariaDB {
		return map[bool]string{true: "IGNORED", false: "NOT IGNORED"}[invisible]
	}
	return map[bool]string{true: "INVISIBLE", false: "VISIBLE"}[invisible]
}

func quote(identifier string) string {
	return "`" + strings.ReplaceAll(identifier, "`", "``") + "`"
}

// IndexDefinition is index from its kind to its options, as CREATE INDEX and
// ALTER TABLE ... ADD INDEX both write it on dialect for a session with caps,
// one token group per element; the comment is quoted by [QuoteString].
// placement is what stands between the name and the key parts: `ON table`
// for CREATE INDEX, and empty for ADD INDEX. A primary key is written
// `PRIMARY KEY` with its parts, as CREATE TABLE and ADD PRIMARY KEY write it,
// and takes no placement. It is the one writer of a MySQL-family index
// definition, the primary key's included: the common renderer and the owner's
// index replacement both use it.
func IndexDefinition(dialect string, caps capability.Capabilities, index mysqlast.Index, placement string) []string {
	return IndexDefinitionWithOptions(dialect, caps, index, placement, IndexDefinitionOptions{})
}

// IndexDefinitionOptions controls optional clauses on an index definition.
type IndexDefinitionOptions struct {
	// IfNotExists guards index creation on MariaDB.
	IfNotExists bool
}

// IndexDefinitionWithOptions emits the selected clauses on an index definition.
// The caller checks support before selecting the guard.
func IndexDefinitionWithOptions(dialect string, caps capability.Capabilities, index mysqlast.Index, placement string, options IndexDefinitionOptions) []string {
	var parts []string
	if index.Unique {
		parts = append(parts, "UNIQUE")
	}
	if prefix := mysqlindex.KindOf(index.Type).Prefix(); prefix != "" {
		parts = append(parts, prefix)
	}
	if index.Primary {
		parts = append(parts, "PRIMARY", "KEY")
	} else {
		parts = append(parts, "INDEX")
		if options.IfNotExists {
			parts = append(parts, "IF NOT EXISTS")
		}
		parts = append(parts, QuoteIdentifier(index.Name))
	}
	if placement != "" {
		parts = append(parts, placement)
	}
	keys := make([]string, 0, len(index.Parts))
	for _, part := range index.Parts {
		keys = append(keys, keyPart(part))
	}
	columns := "(" + strings.Join(keys, ", ") + ")"
	if index.Parser != "" {
		columns += fmt.Sprintf(" WITH PARSER %s", QuoteIdentifier(index.Parser))
	}
	parts = append(parts, columns)
	// After the column list, which is where both engines take it: measured
	// 2026-09-03, MySQL 8.4.11 and MariaDB 11.8.9 each accept
	// `CREATE INDEX k ON t (a) USING HASH`, the UNIQUE form of it, and the
	// spelling that puts the clause before ON. Emitting it is what keeps a
	// declared HASH from being dropped on the way out (stokaro/ptah#2825).
	if method := mysqlindex.Method(index.Type); method != "" {
		parts = append(parts, "USING", method)
	}
	// The hint, the comment and the visibility follow, as MySQL 8.4.11 and
	// MariaDB 11.8.9 print them in SHOW CREATE TABLE; both keep the comment
	// in STATISTICS.INDEX_COMMENT (stokaro/ptah#3853).
	if index.KeyBlockSize != 0 {
		parts = append(parts, fmt.Sprintf("KEY_BLOCK_SIZE=%d", index.KeyBlockSize))
	}
	if index.Comment != "" {
		parts = append(parts, "COMMENT", QuoteString(index.Comment, caps))
	}
	if index.Invisible {
		parts = append(parts, HiddenIndexWord(dialect, true))
	}
	return parts
}

// ValidateIndexParts refuses an index whose key parts dialect cannot write: a
// functional key part on MariaDB, which has none. Measured on MariaDB 12.3,
// `ADD INDEX k ((lower(a)))` answers ERROR 1064, a syntax error, where MySQL
// 8.0.13 and later build the index; MariaDB indexes an expression through a
// generated column instead. A refusal names the index before a plan reaches
// the server.
func ValidateIndexParts(dialect string, index mysqlast.Index) error {
	if platform.NormalizeDialect(dialect) != platform.MariaDB {
		return nil
	}
	for _, part := range index.Parts {
		if part.Expression != "" {
			return fmt.Errorf("%w: mariadb: index %s indexes the expression %s, and MariaDB has no functional key part; "+
				"index a generated column that computes it instead", ptaherr.ErrUnsupportedFeature, index.Name, part.Expression)
		}
	}
	return nil
}

func keyPart(part mysqlast.IndexPart) string {
	if part.Expression != "" {
		spec := "(" + part.Expression + ")"
		if part.Descending {
			spec += " DESC"
		}
		return spec
	}
	spec := QuoteIdentifier(part.Column)
	if part.Prefix != "" {
		spec += " (" + part.Prefix + ")"
	}
	if part.Descending {
		spec += " DESC"
	}
	return spec
}

// Registry returns the handlers of the owner's operations, built once. A
// registry holds nothing a render changes, so every render shares it.
func Registry() (renderer.Extensions, error) { return registry() }

var registry = sync.OnceValues(func() (renderer.Extensions, error) {
	return renderer.NewExtensions(Handlers()...)
})

// Handlers returns the handlers of the owner's operations in an ALTER TABLE:
// [mysqlast.ReplaceIndex], `ALTER TABLE t DROP INDEX k, ADD <definition>`, or
// `DROP PRIMARY KEY, ADD PRIMARY KEY ...` for a primary key, with
// ALGORITHM=COPY when the payload asks for it and the online clause the parent
// asks for otherwise; [mysqlast.AlterPartitioning], one ALTER TABLE
// statement that changes the table's partitioning; and
// [mysqlsecondary.SetEngine], one that sets or clears its secondary engine.
func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{
		renderer.TypedHandler(&mysqlast.ReplaceIndex{}, ast.AlterExtension, validateReplaceIndex, renderReplaceIndex),
		renderer.TypedHandler(&mysqlast.AlterPartitioning{}, ast.AlterExtension, validateAlterPartitioning, renderAlterPartitioning),
		renderer.TypedHandler(&mysqlsecondary.SetEngine{}, ast.AlterExtension, validateSetSecondaryEngine, renderSetSecondaryEngine),
	}
}

func validateAlterPartitioning(ctx renderer.ExtensionContext, op *mysqlast.AlterPartitioning) error {
	switch platform.NormalizeDialect(ctx.Target) {
	case platform.MySQL, platform.MariaDB:
	default:
		return fmt.Errorf("%w: MySQL partitioning change on %q", ptaherr.ErrUnsupportedDialect, ctx.Target)
	}
	return op.Validate()
}

// The algorithm and lock precede the partition clause. PARTITION BY and
// REMOVE PARTITIONING are outside the comma-separated alter options.
func renderAlterPartitioning(ctx renderer.ExtensionContext, op *mysqlast.AlterPartitioning) ([]string, error) {
	if ctx.Parent == nil {
		return nil, fmt.Errorf("%w: MySQL partitioning change has no ALTER TABLE parent", ptaherr.ErrInvalidSchemaDiff)
	}
	statement := "ALTER TABLE " + QuoteQualifiedIdentifier(ctx.Parent.Name)
	var options []string
	if ctx.Parent.Algorithm != "" {
		options = append(options, "ALGORITHM="+strings.ToUpper(ctx.Parent.Algorithm))
	}
	if ctx.Parent.Lock != "" {
		options = append(options, "LOCK="+strings.ToUpper(ctx.Parent.Lock))
	}
	if len(options) > 0 && ctx.Capabilities.Has(capability.AlterTableAlgorithmLock) {
		statement += " " + strings.Join(options, ", ")
		if op.Action != mysqlast.Repartition && op.Action != mysqlast.RemovePartitioning {
			if platform.NormalizeDialect(ctx.Target) == platform.MariaDB {
				return nil, fmt.Errorf("%w: MariaDB does not accept ALGORITHM or LOCK for %s on %s", ptaherr.ErrUnsupportedFeature, op.SQL(), ctx.Parent.Name)
			}
			statement += ","
		}
	}
	return []string{statement + " " + op.SQL() + ";"}, nil
}

func validateReplaceIndex(ctx renderer.ExtensionContext, op *mysqlast.ReplaceIndex) error {
	switch platform.NormalizeDialect(ctx.Target) {
	case platform.MySQL, platform.MariaDB:
	default:
		return fmt.Errorf("%w: MySQL index replacement on %q", ptaherr.ErrUnsupportedDialect, ctx.Target)
	}
	if op.TableCopy && !ctx.Capabilities.Has(capability.AlterTableAlgorithmLock) {
		return fmt.Errorf("%w: replacing index %q needs ALGORITHM=COPY to store its block size, which requires target capability %s",
			ptaherr.ErrUnsupportedFeature, op.Index.Name, capability.AlterTableAlgorithmLock)
	}
	if err := mysqlindex.ValidateBlockSize(ctx.Target, op.Index.KeyBlockSize); err != nil {
		return fmt.Errorf("%w: index %q: %w", ptaherr.ErrInvalidSchemaDiff, op.Index.Name, err)
	}
	return op.Validate()
}

func renderReplaceIndex(ctx renderer.ExtensionContext, op *mysqlast.ReplaceIndex) ([]string, error) {
	if ctx.Parent == nil {
		return nil, fmt.Errorf("%w: MySQL index replacement %q has no ALTER TABLE parent", ptaherr.ErrInvalidSchemaDiff, op.Index.Name)
	}
	algorithm := ctx.Parent.Algorithm
	if op.TableCopy {
		algorithm = "COPY"
	}
	if err := ValidateIndexParts(ctx.Target, op.Index); err != nil {
		return nil, err
	}
	drop := "INDEX " + QuoteIdentifier(op.Index.Name)
	if op.Index.Primary {
		drop = "PRIMARY KEY"
	}
	statement := fmt.Sprintf("ALTER TABLE %s DROP %s, ADD %s", QuoteQualifiedIdentifier(ctx.Parent.Name),
		drop, strings.Join(IndexDefinition(ctx.Target, ctx.Capabilities, op.Index, ""), " "))
	if algorithm != "" && ctx.Capabilities.Has(capability.AlterTableAlgorithmLock) {
		statement += ", ALGORITHM=" + strings.ToUpper(algorithm)
	}
	if ctx.Parent.Lock != "" && ctx.Capabilities.Has(capability.AlterTableAlgorithmLock) {
		statement += ", LOCK=" + strings.ToUpper(ctx.Parent.Lock)
	}
	return []string{statement + ";"}, nil
}
