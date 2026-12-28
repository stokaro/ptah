// Package config provides configuration options for the Ptah schema migration system.
//
// This package provides a simple, programmatic API for configuring schema comparison
// and migration behavior when using Ptah as a library. It focuses on providing
// clean Go APIs rather than external configuration file management.
package config

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// CompareOptions contains configuration options for schema comparison operations.
// These options control how schema differences are calculated and what elements
// should be ignored during comparison.
type CompareOptions struct {
	// IgnoredExtensions names PostgreSQL extensions the comparison plans
	// nothing for. An entry says neither side is authoritative about that
	// extension: the database carrying one is not a removal, and a description
	// declaring one is not a creation.
	//
	// The comparison carries the entries as [ptah.run/core/coverage] records on
	// both sides, which is the one place that question is answered. A
	// `ptah:not-described extension` directive in a serialized description is
	// the neighboring statement and a narrower one: it limits what the
	// DESCRIPTION claims, so a removal is withheld and a declaration is still
	// honored.
	//
	// A nil slice keeps the default exclusion of plpgsql. Use a non-nil
	// empty slice or call [WithIgnoredExtensions] without arguments to
	// manage every extension, including plpgsql.
	//
	// Common extensions to ignore include:
	// - plpgsql: Default procedural language, usually pre-installed
	// - adminpack: Administrative functions, often pre-installed
	IgnoredExtensions []string

	// Dialect is the target database dialect ("postgres", "mysql", "mariadb",
	// "clickhouse"). It is optional; when empty the comparison uses
	// dialect-neutral rules. It is currently consulted only to fold
	// referential-action reporting quirks: MariaDB reports an unspecified
	// ON DELETE/ON UPDATE as RESTRICT (MySQL and PostgreSQL report NO ACTION),
	// and InnoDB treats RESTRICT and NO ACTION identically, so for MySQL/MariaDB
	// RESTRICT is folded to NO ACTION to avoid a perpetual drop+add loop on an
	// unchanged foreign key. PostgreSQL distinguishes the two at DDL, so the
	// fold is deliberately NOT applied there.
	Dialect string

	// IdentifierSemantics overrides the dialect's offline identifier rules.
	// Catalog-sensitive callers must provide a complete resolved snapshot;
	// first-party live operations obtain one through schemadiff.
	IdentifierSemantics *identifier.Semantics

	// SkipTableDrops reports that the caller removes every table drop from the
	// diff before it is planned: `diff.skip: [drop_table]` in ptah.yaml, and
	// `diff { skip { drop_table = true } }` in an Atlas project file.
	//
	// It changes NO comparison result. Nothing here reads it except the SQLite
	// virtual-table guard, which refuses a comparison for the statements it
	// predicts -- and a table drop the caller filters out again is a statement
	// nothing will run. Without this, a `schema apply` configured to skip table
	// drops was refused on an fts4 database whose plan the policy had already
	// emptied, and the operator was sent to two dangerous opt-ins to obtain
	// `Schema is synced, no changes to be made.` (stokaro/ptah#1028).
	//
	// It is deliberately narrow. `skip drop_table` does not filter a
	// modification, so the guard's post-comparison half keeps refusing a
	// rebuild of a table Ptah could not classify; only the removal input is
	// discounted.
	SkipTableDrops bool

	// ServerSchemas compares the databases of a whole MySQL or MariaDB server
	// as well as the objects in them: a database only the desired state
	// declares is created, one only the server holds is dropped with
	// everything in it, and a declared character set or collation that
	// differs is changed (stokaro/ptah#3789). It is read on a dialect whose
	// descriptor states
	// [ptah.run/core/platform/descriptor.Comparison.ServerDatabases], which
	// among the built-in dialects are those two. Only a comparison of two
	// whole servers or of a server and a declaration of one should set it.
	// The connected comparison sets it itself for a connection that selected
	// no database.
	ServerSchemas bool

	// ReplayedCurrent says the current state is a dev database that a replay
	// of a migration directory built, not the database the plan is applied
	// to. Nothing that applies the plan read it, so the database-aware
	// comparison records no connected account and no view definer, and asks
	// the routine definer rule nothing: the account and definers on the dev
	// database are the replay's, and a migration planned there is applied by
	// whoever runs it. A MySQL-family plan then writes no DEFINER clause and
	// refuses no change of definer. Leave it false for a read of the target.
	ReplayedCurrent bool

	// PlansForConnectedServer says the comparison answers for the server the
	// database-aware comparison reads: the plan it feeds runs now, on that
	// server, or its differences are reported as that server's, rather than
	// written to a migration file or a saved plan for a server nobody knows
	// yet. Only then does the comparison read what that server accepts as
	// well as what it holds. `ptah schema apply`, `ptah schema compare` and
	// `ptah schema drift` set it, so the three find the same differences on
	// one server.
	//
	// It decides one comparison: a MySQL-family NOT DETERMINISTIC function
	// with CONTAINS SQL or MODIFIES SQL DATA, which a server with binary
	// logging on and log_bin_trust_function_creators off refuses with Error
	// 1418. Where it is set and the connection's capabilities hold
	// [ptah.run/core/platform/capability.UncheckedFunctionDataAccess], the
	// function is compared with that data access, and a plan creates it again
	// with it. Otherwise each side is compared as READS SQL DATA, the data
	// access a CREATE writes for a server not known to accept the cell, so a
	// file and the comparison that planned it agree and the next comparison
	// plans nothing. Leave it false for text written for later.
	PlansForConnectedServer bool

	// RebuildReorderedEnums asks a plan made from the comparison to change the
	// order of the values of a PostgreSQL enum. PostgreSQL moves no value of a
	// type, so the plan creates the type again, writes every table with a column
	// of it again and holds an ACCESS EXCLUSIVE lock on each. When it is false,
	// the comparison reports another order as a difference, and the plan leaves
	// the type as it is and says so. An enum that loses a value is created again
	// either way, in the declared order.
	RebuildReorderedEnums bool

	// ReorderRequest is how the caller asks for RebuildReorderedEnums, such as
	// an environment variable. The note about an order left as it is names it.
	// Empty names no way to ask.
	ReorderRequest string

	// DesiredGrantsComplete says the desired state was read from a server, so
	// it holds every grant on what it describes. A grant only the database
	// holds is then a removal, whoever holds it. A declaration says nothing
	// about a role it does not manage, and without this field a grant to such a
	// role, or to PUBLIC, stays as the database holds it.
	//
	// PUBLIC's EXECUTE on a routine is still left alone, because the other side
	// holds it by default and a read reports it in a different form. So is what
	// an object's owner holds by default, which a read reports apart from the
	// grants.
	DesiredGrantsComplete bool

	// DesiredReadGrants are the grants of the read the desired state was made
	// from, nil for a declaration. A desired state keeps a privilege an object's
	// owner revoked from itself as a revoke, and says nothing about what the
	// owner holds. The comparison reads that here, to plan the GRANT that gives
	// the database's owner back what the same owner holds on the other side.
	DesiredReadGrants []catalog.Grant

	// ReplayedGrantPatterns identifies the database privileges that an
	// applied migration stored as patterns. Drift checks compare those
	// rows separately from grants on literal names. Leave it empty for
	// declared schemas and comparisons between databases.
	ReplayedGrantPatterns []catalog.Grant `json:"-" yaml:"-"`

	// SkipColumnDrops reports that the caller removes every column drop from
	// the diff before it is planned: `diff.skip: [drop_column]` in ptah.yaml.
	//
	// It changes NO comparison result, and only the SQLite virtual-table guard
	// reads it, for the same reason SkipTableDrops exists. SQLite has no ALTER
	// for a removed column, so the planner converges one by rebuilding the
	// table -- drop, recreate, copy -- and the guard refuses a rebuild it
	// cannot vouch for. A column drop the caller filters out again is a rebuild
	// nothing will perform. Without this, `ptah migrations generate` with
	// `diff.skip: [drop_table, drop_column]` was refused at exit 2 on an fts4
	// database whose plan the policy had already emptied to nothing.
	SkipColumnDrops bool

	// SkipIndexDrops reports that the caller removes every standalone index
	// drop from the diff before it is planned: `diff.skip: [drop_index]` in
	// ptah.yaml. Index replacements are not removed by that policy and are not
	// discounted by this field.
	//
	// It changes NO comparison result either. The SQLite virtual-table guard
	// counts the table an index removal is aimed at, because Ptah cannot tell a
	// module's own index from one an operator added any more than it can tell
	// the module's storage from an ordinary table; a drop the caller deletes
	// again is not one of those.
	SkipIndexDrops bool

	// GeneratedExpressions carries each declared generated column's expression
	// as the target server itself spells it, keyed by the column's qualified
	// name.
	//
	// It is [CompareOptions.CheckExpressions] for a different attribute and the
	// same reason: Oracle does not store the text of a generated column's
	// expression. It stores a rewrite -- every column reference quoted and
	// upper-cased, the spaces around operators gone, and parentheses added that
	// the declaration did not have. Measured on 23.26.2.0.0:
	//
	//	declared                                        stored
	//	n * 2                                        -> "N"*2
	//	CASE WHEN n > 0 AND n < 10 THEN 1 ELSE 0 END -> CASE  WHEN ("N">0 AND "N"<10) THEN 1 ELSE 0 END
	//
	// The last row is why no textual fold is sound: nothing that folds
	// whitespace and case invents those parentheses, and a rule that agrees on
	// the simple rows and disagrees on that one is worse than no rule.
	//
	// A resolved entry is the declaration after the same round trip, so the two
	// sides compare as like with like (stokaro/ptah#1915).
	//
	// A nil map means nobody could ask a server. On a dialect whose stored form
	// is a rewrite the expression then stays UNCOMPARED, because reporting a
	// difference between two spellings of one expression plans a modification
	// that changes nothing, on every run. Every other dialect stores the text it
	// was given and is compared as before.
	GeneratedExpressions map[string]GeneratedExpression

	// ViewBodies carries each declared view's and materialized view's SELECT
	// as the target server itself spells it, keyed by the body as declared.
	//
	// PostgreSQL does not store a view's text. It prints the parse tree back,
	// and for a function in FROM it adds the function's whole result as a
	// column alias list. Measured on 18.6:
	//
	//	declared                                 stored
	//	SELECT id FROM public.all_items()     -> SELECT id FROM all_items() all_items(id, title, tags)
	//	SELECT g FROM generate_series(1, 3) g -> SELECT g FROM generate_series(1, 3) g(g)
	//
	// The list names columns the declaration never mentions, so no fold over
	// the declared text can produce it, and compared as text every such view
	// was dropped with CASCADE and created again on every plan
	// (stokaro/ptah#4057). CockroachDB rewrites more: v26.3.2 stores
	// `FROM ROWS FROM (public.all_items())`, and a table as `db.public.items`.
	//
	// A resolved entry is the declaration after the same rewrite. The
	// comparison reads it as a second chance to match, never as a reason to
	// differ: a view the text comparison already finds equal stays equal. A
	// body that selects `*` is not resolved, because the server expands the
	// star against the columns the database has now, and the declaration asks
	// for the columns the desired tables declare.
	//
	// A nil map means nobody could ask a server, and the comparison folds the
	// two texts as before.
	ViewBodies map[string]ViewBody

	// ConnectionCharacterSet is the character_set_connection of the session
	// that applies the plan, [catalog.ServerInfo.ConnectionCharacterSet]. A
	// comparison against a connection takes it from the connection.
	//
	// A CAST to CHAR that names no character set takes the session's, and
	// MySQL and MariaDB store the view with that set named. Measured on MySQL
	// 26.10 and MariaDB 12.3, for `CAST(s AS CHAR)`:
	//
	//	utf8mb4 session        cast(s as char charset utf8mb4)
	//	latin1 session         cast(s as char charset latin1)
	//	MariaDB, latin1_bin    cast(s as char charset latin1 binary)
	//
	// A view body compares a stored CAST that names this set, and on MariaDB
	// BINARY under a binary [CompareOptions.ConnectionCollation], as the
	// same CAST naming none. Empty reads no set that way, so a declared CAST
	// to CHAR differs from a stored one whatever set it names: without the
	// session, the comparison cannot know which set the plan would store.
	ConnectionCharacterSet string

	// ConnectionCollation is the collation_connection of the session that
	// applies the plan, [catalog.ServerInfo.ConnectionCollation], read with
	// [CompareOptions.ConnectionCharacterSet].
	ConnectionCollation string

	// CheckExpressions carries each declared table CHECK as the target server
	// itself spells it, keyed by the constraint's qualified name.
	//
	// PostgreSQL does not store the text of a CHECK: it parses the expression
	// and prints it back from the parse tree, so a declaration and its own
	// read-back differ.
	// Measured on 17.11:
	//
	//	declared                     stored
	//	price >= 0                -> (price >= (0)::numeric)
	//	score BETWEEN 1 AND 10    -> ((score >= 1) AND (score <= 10))
	//	score > 0 OR grade = 'x'  -> ((score > 0) OR (grade = 'x'::text))
	//
	// The second row is why no textual fold finishes the job: BETWEEN is
	// expanded by the parser and nothing reconstructs it, which is the same
	// wall the IN rewrite hit before the comparison learned to decline that
	// one shape.
	//
	// A resolved entry is the declaration after the same rewrite, so the two
	// sides compare as like with like (stokaro/ptah#2044).
	//
	// A nil map means nobody could ask a server. The comparison then falls back
	// to the textual normalizer it used before, which is right for the shapes
	// that survive it and declines the ones it cannot fold.
	CheckExpressions map[string]CheckExpression

	// ColumnSpellings carries each declared column's type and default as the
	// target server itself spells them, keyed by the column's qualified name.
	//
	// It is [CompareOptions.CheckExpressions] for a column, and the server
	// rewrites both. Measured on PostgreSQL 18.6, each declared form read back
	// differently from the text that created it:
	//
	//	declared                                  read back
	//	varchar(10)[]                          -> character varying(10)[]
	//	'2020-01-01'::timestamp with time zone -> '2020-01-01 00:00:00+00'::timestamp with time zone
	//	'x'::text::character varying           -> ('x'::text)::character varying
	//	'{"a":1}' on jsonb                     -> '{"a": 1}'::jsonb
	//	't' on boolean                         -> true
	//
	// so a column the plan had just created planned a change of type and
	// default on every later run. A resolved entry is the declaration after the
	// same round trip (stokaro/ptah#3617).
	//
	// A nil map means nobody could ask a server. The comparison then folds the
	// two spellings with its own normalizer, as before.
	ColumnSpellings map[string]ColumnSpelling

	// IndexExpressions carries each declared index's expressions and predicate
	// as the target server itself spells them, keyed by the index's name.
	//
	// The same rewrite again, and the same reason it cannot be folded:
	// `lower(code)` is stored as `lower((code)::text)` over a varchar column
	// and as `lower(code)` over text (stokaro/ptah#2047).
	IndexExpressions map[string]IndexExpression

	// TriggerConditions carries each declared trigger's WHEN condition as the
	// target server itself prints it, keyed by the trigger's table and name.
	//
	// PostgreSQL stores the condition parsed and prints it with a parenthesis
	// around every operand. Measured on 18.6, `NEW.total IS DISTINCT FROM
	// OLD.total AND new.a > 0` reads back as `((new.total IS DISTINCT FROM
	// old.total) AND (new.a > 0))`, which no folding of the declared text
	// reaches without risking two different conditions comparing equal.
	//
	// A nil map means nobody could ask a server, and the comparison folds both
	// sides the way it folds a CHECK.
	TriggerConditions map[string]TriggerCondition

	// RoutineArguments carries each declared routine's argument list and
	// result as the target server itself spells them, keyed by the routine's
	// kind, argument list, result, language and body as declared.
	//
	// PostgreSQL stores the arguments, not the text that declared them, and
	// pg_get_function_arguments prints them back: a default gains a cast, a
	// type modifier is dropped, an alias is spelled out and `=` becomes
	// DEFAULT. Measured on PostgreSQL 18.6:
	//
	//	declared                      stored
	//	b text DEFAULT 'X'         -> b text DEFAULT 'X'::text
	//	c numeric(10,2) = 1.50     -> c numeric DEFAULT 1.50
	//	d varchar(5) DEFAULT 'a'   -> d character varying DEFAULT 'a'::character varying
	//
	// Compared as text, a routine whose argument has a default, or a type
	// modifier, differs from its own read-back, and every plan drops and
	// creates it again (stokaro/ptah#3673). A resolved entry is the
	// declaration after the same round trip.
	//
	// The result goes through the same round trip because
	// pg_get_function_result prints a type's schema only where the session's
	// search path does not reach it. Measured on PostgreSQL 18.6, with public
	// on the search path:
	//
	//	declared                      stored
	//	SETOF public.items         -> SETOF items
	//	TABLE (r public.items)     -> TABLE(r items)
	//	SETOF other.t2             -> SETOF other.t2
	//
	// No fold over the text can tell the first from the third without the
	// search path, and compared as text the first is dropped and created again
	// on every plan (stokaro/ptah#4038).
	//
	// A nil map means nobody could ask a server. The comparison then folds the
	// two spellings with its own normalizer, as before.
	RoutineArguments map[string]RoutineArguments

	// FeatureRequests asks feature owners for changes the comparison cannot
	// find by itself, such as a new value for a YDB secret, which the server
	// never returns. A request names its subject, or carries it as the
	// operator wrote it for the owner to read (see
	// [ptah.run/core/schemaext.ChangeRequest]). Each request belongs to this
	// comparison alone: neither schema state carries it. It goes to the owner
	// of its subject's kind, which may refuse it, and a request no owner
	// accepts or reads is refused, as is any request on a comparison without a
	// target dialect.
	FeatureRequests []schemaext.ChangeRequest

	// DesiredOrigin and CurrentOrigin say where each side of the comparison
	// was read from, a schema document or a database, for the feature owners
	// whose comparison depends on it (see
	// [ptah.run/core/schemaext.ObjectComparisonRequest.DesiredOrigin]). An
	// extension is the case: a version or comment a document leaves out is
	// the server's, unknown to the comparison, where a read states both. The
	// zero value states no origin.
	DesiredOrigin, CurrentOrigin schemaext.Origin
}

// TriggerCondition is one trigger's WHEN condition in the target server's own
// spelling. See [CompareOptions.TriggerConditions].
//
// The zero value carries the same meaning [IndexExpression]'s does.
type TriggerCondition struct {
	// Condition is the condition as pg_get_triggerdef prints it, without the
	// WHEN clause's own parentheses.
	Condition string
	// Resolved reports that a server answered for this trigger.
	Resolved bool
}

// RoutineArguments is one routine's argument list and result in the target
// server's own spelling. See [CompareOptions.RoutineArguments].
//
// The zero value is what a resolver returns for a declaration it could not put
// through the server; a comparison must then fall back to its own folding.
// Resolved reports which it is.
type RoutineArguments struct {
	// Arguments is the argument list as pg_get_function_arguments prints it,
	// empty for a routine that takes none.
	Arguments string
	// Result is the result as pg_get_function_result prints it, empty for a
	// procedure. A function that declares OUT arguments and no RETURNS clause
	// gets the type the server derives from them.
	Result string
	// Resolved reports that a server answered for this declaration.
	Resolved bool
	// Body is the body as the server stored it for the declaration, where the
	// probe carried the declared body: on a server that rewrites a body when it
	// stores it, which is CockroachDB, the declared text never equals the
	// stored one. Measured on v26.3.2, `SELECT * FROM public.items` is stored
	// as `SELECT public.items.id, public.items.title FROM f1.public.items;`
	// (stokaro/ptah#4058). PostgreSQL 14 and later rewrite a SQL-standard body
	// the same way: `BEGIN ATOMIC SELECT count(*) FROM v; END` is stored as
	// `BEGIN ATOMIC SELECT count(*) AS count FROM v; END`, laid out on several
	// lines (stokaro/ptah#5021).
	Body string
	// BodyResolved reports that Body is the server's answer. It is false on a
	// server that stores a body as written, which is never asked.
	BodyResolved bool
}

// IndexExpression is one index's expressions and predicate in the target
// server's own spelling. See [CompareOptions.IndexExpressions].
//
// The zero value is not an index without an expression: it is what a resolver
// returns for a declaration it could not put through the server, and a
// comparison must fall back rather than read it as changed. Resolved reports
// which it is.
type IndexExpression struct {
	// Expressions are the normalized expression keys of the index in key order,
	// one for each key that is an expression. Empty for an index over plain
	// columns.
	Expressions []string
	// Predicate is the normalized WHERE clause, empty for a full index.
	Predicate string
	// Resolved reports that a server answered for this index.
	Resolved bool
}

// CheckExpression is one CHECK constraint's expression in the target server's
// own spelling. See [CompareOptions.CheckExpressions].
//
// The zero value is not an empty check: it is what a resolver returns for a
// declaration it could not put through the server, and a comparison must fall
// back rather than read it as removed. Resolved reports which it is.
type CheckExpression struct {
	// Expression is the normalized CHECK, as pg_get_expr prints it.
	Expression string
	// Resolved reports that a server answered for this constraint. A false
	// value on a present key is a declaration the server refused.
	Resolved bool
	// Differs reports, on a resolved entry, that the target decided the
	// declaration and the CHECK the database holds are two constraints,
	// whatever their texts. A target that decides equivalence itself
	// ([ptah.run/core/schemacomparison.Checks]) states the held CHECK in
	// Expression where the two are one, so the texts compare equal, and sets
	// Differs where they are not.
	Differs bool
}

// ColumnSpelling is one column's type and default in the target server's own
// spelling. See [CompareOptions.ColumnSpellings].
//
// The zero value is what a resolver returns for a column it could not put
// through the server; a comparison must then fall back to its own folding.
// Resolved reports which it is.
type ColumnSpelling struct {
	// Type is the column's type as format_type prints it.
	Type string
	// Default is the column's default as pg_get_expr prints it, empty for a
	// column that declares none.
	Default string
	// Resolved reports that a server answered for this column.
	Resolved bool
}

// ViewBody is one view's SELECT in the target server's own spelling. See
// [CompareOptions.ViewBodies].
//
// The zero value is what a resolver returns for a declaration it did not or
// could not put through the server; a comparison must then fall back to its
// own folding. Resolved reports which it is.
type ViewBody struct {
	// Body is the SELECT as pg_get_viewdef prints it.
	Body string
	// Resolved reports that a server answered for this body.
	Resolved bool
}

// GeneratedExpression is one generated column's expression in the target
// server's own spelling. See [CompareOptions.GeneratedExpressions].
//
// The zero value is not "no expression": it is what a resolver returns for a
// declaration it could not put through the server, and a comparison must skip
// the attribute rather than read it as removed. Resolved reports which it is.
type GeneratedExpression struct {
	// Expression is the normalized expression, empty when the column declares
	// none.
	Expression string
	// Resolved reports that a server answered for this column. A false value on
	// a present key is a declaration the server refused, and the expression may
	// not be compared.
	Resolved bool
}

// DefaultCompareOptions returns comparison options that ignore exactly one
// extension, plpgsql -- the procedural language PostgreSQL installs by
// default, which a desired schema rarely declares and a migration must not
// drop. Every other field is left at its zero value, which is the supported
// way to ask for Ptah's stock comparison behavior: each field documents what
// its own zero value selects, including the server-resolved expression maps,
// which are nil here because these options were built without a connection.
func DefaultCompareOptions() *CompareOptions {
	return &CompareOptions{
		IgnoredExtensions: []string{
			"plpgsql", // PostgreSQL procedural language - usually pre-installed
		},
	}
}

// WithIgnoredExtensions returns a new CompareOptions with the specified ignored extensions.
// This completely replaces the default ignored extensions list. Calling it
// without arguments explicitly selects management of all extensions.
//
// Example:
//
//	opts := config.WithIgnoredExtensions("plpgsql", "adminpack", "pg_stat_statements")
func WithIgnoredExtensions(extensions ...string) *CompareOptions {
	ignored := make([]string, len(extensions))
	copy(ignored, extensions)
	return &CompareOptions{IgnoredExtensions: ignored}
}

// WithAdditionalIgnoredExtensions returns a new CompareOptions that includes the default
// ignored extensions plus the additional ones specified.
//
// Example:
//
//	opts := config.WithAdditionalIgnoredExtensions("adminpack", "pg_stat_statements")
//	// Result: ["plpgsql", "adminpack", "pg_stat_statements"]
func WithAdditionalIgnoredExtensions(extensions ...string) *CompareOptions {
	defaults := DefaultCompareOptions()
	allExtensions := make([]string, len(defaults.IgnoredExtensions)+len(extensions))
	copy(allExtensions, defaults.IgnoredExtensions)
	copy(allExtensions[len(defaults.IgnoredExtensions):], extensions)

	return &CompareOptions{
		IgnoredExtensions: allExtensions,
	}
}

// Exclusions returns the entries of [CompareOptions.IgnoredExtensions] as the
// exclusions a feature comparison hands the extension owner, each spelled
// exactly as the entry is and in the entries' order. A nil receiver excludes
// nothing.
func (c *CompareOptions) Exclusions() []schemaext.Exclusion {
	if c == nil {
		return nil
	}
	names := c.ignoredExtensions()
	exclusions := make([]schemaext.Exclusion, 0, len(names))
	for _, name := range names {
		exclusions = append(exclusions, schemaext.Exclusion{Kind: coverage.Extension, Name: name})
	}
	return exclusions
}

// IsExtensionIgnored reports whether extensionName is one of the entries in
// [CompareOptions.IgnoredExtensions]. The match is an exact, case-sensitive
// string comparison -- no trimming, no case fold, no pattern syntax -- so
// "PLPGSQL" does not match the default "plpgsql" entry. Calling it on a nil
// *CompareOptions panics: a caller holding an optional options pointer must
// check for nil first, and [DefaultCompareOptions] is the starting point when
// no configuration was supplied.
//
// It reports membership and nothing more. What the comparison does with the
// answer is [CompareOptions.IgnoredExtensions]: neither a removal nor a
// creation is planned.
func (c *CompareOptions) IsExtensionIgnored(extensionName string) bool {
	return slices.Contains(c.ignoredExtensions(), extensionName)
}

func (c *CompareOptions) ignoredExtensions() []string {
	if c.IgnoredExtensions == nil {
		return DefaultCompareOptions().IgnoredExtensions
	}
	return c.IgnoredExtensions
}
