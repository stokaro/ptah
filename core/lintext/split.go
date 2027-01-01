package lintext

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
)

// Source is one migration file's executable SQL as a host hands it to a
// splitter.
type Source struct {
	// Name identifies the file, as [File.Name] does in a check request. It
	// is not interpreted.
	Name string `json:"name"`
	// SQL is the text to split.
	SQL string `json:"sql"`
	// Version, Up, Down and Repeatable place the file in the directory: its
	// migration version, zero when its name carries none, which half of a
	// migration it is, and whether it is a repeatable migration rather than
	// an ordered version. A fact that depends on what earlier files did, such
	// as a table rebuild that leaves a column out, reads them.
	Version    int64 `json:"version,omitempty"`
	Up         bool  `json:"up,omitempty"`
	Down       bool  `json:"down,omitempty"`
	Repeatable bool  `json:"repeatable,omitempty"`
}

// Statement is one statement of a source, in the forms rules read. Every
// form is the splitter's, because each depends on the dialect: where a
// statement ends, what is a comment, how a name is quoted.
type Statement struct {
	// Start and End are the statement's byte range in the source's SQL, from
	// its first token to its last, the terminating semicolon excluded unless
	// the dialect makes it part of the statement.
	Start int `json:"start"`
	End   int `json:"end"`
	// Line is the 1-based line of the statement's first token.
	Line int `json:"line"`
	// SQL is the statement text as written, SQL[Start:End] of the source.
	SQL string `json:"sql"`
	// Runs is the text the server runs for the statement when it is not SQL,
	// and is empty when the server runs SQL as written. Canonical, Words,
	// SourceWords and Routine are read from the text the server runs. It is set
	// for:
	//
	//   - a statement a SQL Server EXEC runs from a string literal, with each
	//     quote the literal doubles read as one;
	//   - an INSERT that stores the rows of an EXEC, whose SQL ends before the
	//     EXEC, because what the EXEC runs is a statement of its own;
	//   - a statement with a MySQL executable comment in it, with the comment's
	//     two markers read as white space.
	Runs string `json:"runs,omitempty"`
	// Canonical is the display form: comments removed, every whitespace run
	// collapsed to one space, everything but string literals and quoted
	// identifiers uppercased.
	Canonical string `json:"canonical"`
	// Words is the token sequence rules scan: comments and whitespace
	// dropped, bare words uppercased, punctuation as entries of its own,
	// string literals and quoted identifiers verbatim as single entries. A
	// splitter gives a statement its dialect spells in more than one way the
	// words of the shared spelling, so that a rule reads one: DROP TABLE for
	// MySQL's DROP TABLES.
	Words []string `json:"words"`
	// SourceWords is Words before the uppercasing, as the author spelled
	// each token. It has the length of Words, entry for entry.
	SourceWords []string `json:"source_words"`
	// Routine is the routine the statement defines, nil when it defines none
	// or the splitter cannot parse one.
	Routine *Routine `json:"routine,omitempty"`
	// Branches are the branches the statement stands in, each one a part of
	// the text the server may skip and still run what follows it, such as the
	// statement a SQL Server IF holds. A statement that surely runs has none.
	// [Statement.RunsWith] compares two statements by them.
	Branches []Branch `json:"branches,omitempty"`
	// Text numbers the text the statement stands in, where that is one a SQL
	// Server EXEC runs from a string literal, and is zero for a statement the
	// source itself runs. The database a USE selects in such a text is that of
	// the text alone.
	Text int `json:"text,omitempty"`
	// Database is the database that text runs in where the EXEC names one, as
	// EXEC other.sys.sp_executesql does, in the spelling of the source. The name
	// of a server stands in front of it, as in srv.other, where the EXEC names
	// one too. It is empty where the text runs in the database of the session.
	Database string `json:"database,omitempty"`
	// Comments are the comments directly above the statement, in order:
	// those after the line the previous statement ends on, with no blank
	// line between them and the statement. A host reads its suppression
	// directives from them.
	Comments []string `json:"comments,omitempty"`
	// Effects are what the statement does, as facts a rule reads instead of
	// recognizing the dialect's spelling of them. A splitter reports the
	// facts it lists in [SplitResult.Judged].
	Effects []Effect `json:"effects,omitempty"`
}

// Branch is one branch a [Statement] stands in.
type Branch struct {
	// ID numbers the branch in its file. Statements of one branch have one ID.
	ID int `json:"id"`
	// Step is the statement's place in a branch that may stop before its end,
	// such as a SQL Server TRY block: a statement runs only after every
	// statement of the branch with a lower step. It is zero in a branch that
	// runs whole or not at all.
	Step int `json:"step,omitempty"`
}

// RunsWith reports whether s runs in every run of the file that runs other:
// each branch s stands in holds other too, at the same step or a later one.
// Where it is false, other may run and s may not have, so what s creates is not
// known to exist where other runs.
func (s Statement) RunsWith(other Statement) bool {
	return !slices.ContainsFunc(s.Branches, func(branch Branch) bool {
		return !slices.ContainsFunc(other.Branches, func(held Branch) bool {
			return held.ID == branch.ID && held.Step >= branch.Step
		})
	})
}

// Fact names one kind of thing a statement does that a rule shared by every
// dialect needs and only the dialect's owner can recognize.
type Fact string

const (
	// FactStatefulDrop is a drop of an object whose state a new object of the
	// same name does not get back: the messages of a topic and the positions
	// of its consumers, the semaphores of a coordination node.
	FactStatefulDrop Fact = "stateful-drop"
	// FactUniqueIndex is a unique index built over the rows a table already
	// holds, which fails on the first duplicate it meets, in a spelling only
	// the owner's dialect uses. A host reads CREATE UNIQUE INDEX and ADD
	// UNIQUE itself.
	FactUniqueIndex Fact = "unique-index"
	// FactRebuildDrop is a DROP TABLE of a table whose rows a table rebuild
	// copied: a step of a rebuild, not a drop of its own. Whether a copy keeps
	// every column depends on what the old table holds, which an owner may
	// know where a host does not, so a host that matches rebuilds itself takes
	// the owner's answer where a split judged them. A split judges this fact
	// and [FactRebuildRename], or neither.
	FactRebuildDrop Fact = "rebuild-drop"
	// FactRebuildRename is a rename that moves the replaced table of a rebuild
	// aside or its copy into place, not a rename of its own. See
	// [FactRebuildDrop].
	FactRebuildRename Fact = "rebuild-rename"
	// FactSafetyEffect is the owner's judgment of what a statement only it
	// recognizes does to stored data or to running work, which a safety
	// assessment takes in place of its own reading of the words: a dropped
	// topic loses its messages, and an async replication dropped without
	// CASCADE leaves its replica tables read-only. The effect carries the
	// judgment in [Effect.Impact] and [Effect.Reason]. An owner reports one
	// effect of this fact for a statement, or none, and none means the
	// statement is not one the owner judges, not that it is harmless.
	FactSafetyEffect Fact = "safety-effect"
	// FactStatementKind says what a statement is, for a linter that reads the
	// owner's split instead of parsing the statement: [Effect.Class] is what
	// it does to the schema, [Effect.Kind] names it in the dialect's words for
	// a message, such as CREATE TABLE, UPSERT or named expression, and
	// [Effect.Object] is what it acts on, when it names one. A split that
	// judges it gives every statement exactly one.
	FactStatementKind Fact = "statement-kind"
	// FactMissingPrimaryKey is a table the statement creates without a
	// primary key, named in [Effect.Table]. A statement it is judged for that
	// does not carry it creates no such table.
	FactMissingPrimaryKey Fact = "missing-primary-key"
	// FactRequiredCapability is a capability the statement needs from its
	// target, keyed in [Effect.Capability]. Object, Kind, Table and Clause
	// name the part of the statement that needs it, such as an index and the
	// clause that adds it. The host compares the key with the target's
	// capabilities; the owner does not.
	FactRequiredCapability Fact = "required-capability"
)

// StatementClass is what a statement does to the schema, as a
// [FactStatementKind] effect reports it.
type StatementClass string

const (
	// ClassCreateTable creates a table.
	ClassCreateTable StatementClass = "create-table"
	// ClassAlterTable alters a table.
	ClassAlterTable StatementClass = "alter-table"
	// ClassSchema creates, alters or drops another schema object, or drops a
	// table.
	ClassSchema StatementClass = "schema"
	// ClassOther changes no schema object: a data change, a query, a setting
	// or a named expression.
	ClassOther StatementClass = "other"
)

// classes are the statement classes this package defines.
var classes = []StatementClass{ClassCreateTable, ClassAlterTable, ClassSchema, ClassOther}

// Effect is one fact about what a statement does.
type Effect struct {
	// Fact is what the statement does.
	Fact Fact `json:"fact"`
	// Object is what the statement acts on, as written: the dropped object or
	// the unique index. A rebuild step names none.
	Object string `json:"object,omitempty"`
	// Kind names what Object is in the dialect's words, such as TOPIC or
	// COORDINATION NODE, empty where the fact implies it.
	Kind string `json:"kind,omitempty"`
	// Table and Columns are the table a unique index is built on and its key
	// columns, as written.
	Table   string   `json:"table,omitempty"`
	Columns []string `json:"columns,omitempty"`
	// Clause is the clause head a message names a unique index build by,
	// such as ADD INDEX.
	Clause string `json:"clause,omitempty"`
	// Failure is the engine's own words for the error the statement fails
	// with, for a message, such as "YDB: Duplicate key found".
	Failure string `json:"failure,omitempty"`
	// Impact and Reason are the judgment a [FactSafetyEffect] carries, and
	// no other fact carries them. Impact is [schemaext.Behavioral] or
	// [schemaext.Destructive]: an owner does not vouch that a statement is
	// additive, because the assessment takes the owner's judgment in place
	// of its own. Reason says why, in the words a report shows.
	Impact schemaext.Impact `json:"impact,omitempty"`
	Reason string           `json:"reason,omitempty"`
	// Class is what a [FactStatementKind] statement does to the schema, and
	// no other fact carries it.
	Class StatementClass `json:"class,omitempty"`
	// Capability is the key a [FactRequiredCapability] names, one the
	// capability registry declares, and no other fact carries it.
	Capability capability.Capability `json:"capability,omitempty"`
}

// Routine is what a rule may read of the routine a statement defines.
type Routine struct {
	// BodyWords is the body tokenized the way [Statement.Words] is.
	BodyWords []string `json:"body_words"`
}

// SplitRequest asks a target's owner to split a lint run's sources, all of
// them in one call.
type SplitRequest struct {
	// Target is the canonical name of the target the run names.
	Target string `json:"target"`
	// Sources are the run's files, in the order the run reads them.
	Sources []Source `json:"sources"`
}

// SplitResult holds each source's statements, in request order.
type SplitResult struct {
	// Files holds one statement list per source, in source order.
	Files [][]Statement `json:"files"`
	// Judged are the facts the splitter judged for every statement it
	// returned: a statement without an effect of one of them does not have
	// it. A fact not listed was not judged.
	Judged []Fact `json:"judged,omitempty"`
}

// Splitter splits migration SQL for one dialect. A host calls it once per
// lint run with every file of the run.
type Splitter interface {
	// SplitStatements returns the statements of every source, or an error
	// and no result. A target the splitter does not serve wraps
	// ptaherr.ErrUnsupportedDialect.
	SplitStatements(ctx context.Context, request SplitRequest) (SplitResult, error)
}

// ValidateSplit reports a result that does not answer request: a statement
// count per source other than one list per source, a statement whose span
// falls outside its source, overlaps the one before it, disagrees with its
// text, or has no line, a judged fact this package does not define, one of
// the two rebuild facts judged without the other, an effect of a fact the
// split does not list as judged, a statement without a kind where the split
// judges [FactStatementKind], and the effects [ValidateAnnotate] refuses too.
// Each failure wraps [ErrInvalid].
func ValidateSplit(request SplitRequest, result SplitResult) error {
	if len(result.Files) != len(request.Sources) {
		return fmt.Errorf("%w: a split of %d sources returned %d", ErrInvalid, len(request.Sources), len(result.Files))
	}
	for _, fact := range result.Judged {
		if !slices.Contains(facts, fact) {
			return fmt.Errorf("%w: a split judges unknown fact %q", ErrInvalid, fact)
		}
	}
	if slices.Contains(result.Judged, FactRebuildDrop) != slices.Contains(result.Judged, FactRebuildRename) {
		return fmt.Errorf("%w: a split judges %q and %q together or neither", ErrInvalid, FactRebuildDrop, FactRebuildRename)
	}
	for i, statements := range result.Files {
		source := request.Sources[i]
		end := 0
		for j, statement := range statements {
			if statement.Start < end || statement.End < statement.Start || statement.End > len(source.SQL) ||
				source.SQL[statement.Start:statement.End] != statement.SQL || statement.Line < 1 {
				return fmt.Errorf("%w: statement %d of %s does not match its source", ErrInvalid, j, source.Name)
			}
			for _, effect := range statement.Effects {
				if !slices.Contains(result.Judged, effect.Fact) {
					return fmt.Errorf("%w: statement %d of %s reports %q, which the split does not judge", ErrInvalid, j, source.Name, effect.Fact)
				}
			}
			if fault := effectsFault(statement.Effects, result.Judged); fault != "" {
				return fmt.Errorf("%w: statement %d of %s %s", ErrInvalid, j, source.Name, fault)
			}
			end = statement.End
		}
	}
	return nil
}

// facts are the facts this package defines.
var facts = []Fact{
	FactStatefulDrop, FactUniqueIndex, FactRebuildDrop, FactRebuildRename, FactSafetyEffect,
	FactStatementKind, FactMissingPrimaryKey, FactRequiredCapability,
}

// effectsFault says what is wrong with one statement's effects, as the rest of
// a sentence that names the statement, and is empty when nothing is. judged
// are the facts the statement was judged for. A split and an annotation are
// held to it alike, so an owner's judgment reads the same whichever of them
// carried it: an Impact or a Reason on a fact other than [FactSafetyEffect], a
// safety effect whose Impact is not Behavioral or Destructive or whose Reason
// is empty, two safety effects or two kinds on one statement, no kind where
// [FactStatementKind] was judged, a kind with an unknown class or no name, a
// missing primary key that names no table or sits on a statement whose kind
// creates none, and a class or a capability key on a fact that does not carry
// it, or a key the capability registry does not declare.
func effectsFault(effects []Effect, judged []Fact) string {
	safety := 0
	var kind *Effect
	for i, effect := range effects {
		if fault := fieldsFault(effect); fault != "" {
			return fault
		}
		switch effect.Fact {
		case FactSafetyEffect:
			safety++
			if safety > 1 {
				return fmt.Sprintf("reports %q twice", FactSafetyEffect)
			}
		case FactStatementKind:
			if kind != nil {
				return fmt.Sprintf("reports %q twice", FactStatementKind)
			}
			kind = &effects[i]
		}
	}
	if kind == nil && slices.Contains(judged, FactStatementKind) {
		return fmt.Sprintf("has no %q", FactStatementKind)
	}
	for _, effect := range effects {
		if effect.Fact == FactMissingPrimaryKey && kind != nil && kind.Class != ClassCreateTable {
			return fmt.Sprintf("reports %q on a statement of class %q", FactMissingPrimaryKey, kind.Class)
		}
	}
	return ""
}

// fieldsFault says what is wrong with the fields of one effect, as
// [effectsFault] says it, and is empty when nothing is.
func fieldsFault(effect Effect) string {
	switch {
	case effect.Fact != FactSafetyEffect && (effect.Impact != "" || effect.Reason != ""):
		return fmt.Sprintf("carries an impact or a reason on %q, which only %q carries", effect.Fact, FactSafetyEffect)
	case effect.Fact != FactStatementKind && effect.Class != "":
		return fmt.Sprintf("carries a class on %q, which only %q carries", effect.Fact, FactStatementKind)
	case effect.Fact != FactRequiredCapability && effect.Capability != "":
		return fmt.Sprintf("carries a capability on %q, which only %q carries", effect.Fact, FactRequiredCapability)
	}
	switch effect.Fact {
	case FactSafetyEffect:
		if effect.Impact != schemaext.Behavioral && effect.Impact != schemaext.Destructive {
			return fmt.Sprintf("judges impact %q, which is not %q or %q", effect.Impact, schemaext.Behavioral, schemaext.Destructive)
		}
		if strings.TrimSpace(effect.Reason) == "" {
			return fmt.Sprintf("judges impact %q without a reason", effect.Impact)
		}
	case FactStatementKind:
		if !slices.Contains(classes, effect.Class) || strings.TrimSpace(effect.Kind) == "" {
			return fmt.Sprintf("reports a kind of class %q named %q, which is not a known class and a name", effect.Class, effect.Kind)
		}
	case FactMissingPrimaryKey:
		if strings.TrimSpace(effect.Table) == "" {
			return fmt.Sprintf("reports %q and names no table", FactMissingPrimaryKey)
		}
	case FactRequiredCapability:
		if !slices.Contains(capability.All(), effect.Capability) {
			return fmt.Sprintf("requires capability %q, which the capability registry does not declare", effect.Capability)
		}
	}
	return ""
}
