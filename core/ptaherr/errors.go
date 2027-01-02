// Package ptaherr defines the typed errors Ptah's public Go APIs return, in
// two layers a caller can branch on. The sentinel errors answer errors.Is:
// [ErrUnsupportedDialect], [ErrUnsupportedFeature], [ErrInvalidSchemaDiff],
// [ErrOutcomeUnknown], and the annotation family [ErrUnknownDirective],
// [ErrUnknownAttribute], [ErrMissingRequiredAttribute],
// [ErrInvalidAttributeValue] and [ErrRetiredAttribute]. The structured types
// answer errors.As and carry the
// failure's context in their fields: [ParseError], [PlanError], [RenderError]
// and [CapabilityError].
//
// A structured error wraps its cause through Unwrap, so both idioms work on
// one returned error: an annotation refusal from core/goschema matches
// errors.As against *ParseError and errors.Is against the annotation sentinel
// that names the kind of refusal, a diff the planner refuses matches both
// *PlanError and [ErrInvalidSchemaDiff], and a dialect nothing renders or
// plans for matches [ErrUnsupportedDialect] through the structured type that
// reported it. A directive written where it is not read matches
// [ErrMisplacedDirective], which belongs to the annotation family too.
package ptaherr

import (
	"errors"
	"fmt"

	"ptah.run/core/ast"
)

var (
	// ErrOutcomeUnknown marks an operation that may have taken effect even
	// though its acknowledgment was lost or could not be validated. Callers
	// must inspect durable state before deciding how to recover; this error
	// never authorizes replay. Its absence does not prove non-execution.
	ErrOutcomeUnknown = errors.New("operation outcome is unknown")

	// ErrUnsupportedDialect marks errors caused by an unknown or unsupported
	// database dialect.
	ErrUnsupportedDialect = errors.New("unsupported database dialect")

	// ErrUnknownDirective marks a Go annotation comment that names a //ptah:
	// directive neither Ptah nor a selected feature owner declares.
	ErrUnknownDirective = errors.New("unknown annotation directive")

	// ErrUnknownAttribute marks Go annotation directives containing an
	// attribute Ptah does not recognize.
	ErrUnknownAttribute = errors.New("unknown annotation attribute")

	// ErrMissingRequiredAttribute marks Go annotation directives missing a
	// required attribute.
	ErrMissingRequiredAttribute = errors.New("missing required annotation attribute")

	// ErrInvalidAttributeValue marks Go annotation directives containing a
	// recognized attribute with an invalid value.
	ErrInvalidAttributeValue = errors.New("invalid annotation attribute value")

	// ErrRetiredAttribute marks a declaration attribute Ptah recognizes and
	// refuses.
	//
	// It is deliberately not ErrUnknownAttribute: a caller branching on that
	// one treats the attribute as a typo, and a retired attribute is the
	// opposite -- it is spelled correctly and names something real. The refusal
	// carries the reason it is not accepted.
	ErrRetiredAttribute = errors.New("retired declaration attribute")

	// ErrMisplacedDirective marks a Go annotation directive written at a
	// scope it does not take, such as a field directive in a struct's doc
	// comment, where the parse would read nothing from it.
	ErrMisplacedDirective = errors.New("misplaced annotation directive")

	// ErrUnsupportedFeature marks dialect or capability feature mismatches.
	ErrUnsupportedFeature = errors.New("unsupported feature")

	// ErrInvalidSchemaDiff marks malformed or internally conflicting schema
	// changes that cannot be planned safely.
	ErrInvalidSchemaDiff = errors.New("invalid schema diff")
)

// ParseError reports a schema document a reader refuses: Go annotations, SQL,
// YAML or HCL. errors.As(err, &parseErr) retrieves it.
//
// The core/goschema parser returns it for a Go annotation or source parsing
// failure. Err then usually wraps one of the annotation sentinels --
// [ErrUnknownDirective], [ErrUnknownAttribute], [ErrMissingRequiredAttribute],
// [ErrInvalidAttributeValue] or [ErrRetiredAttribute] -- so errors.Is on the
// same error tells the refusals apart. Source that does not parse as Go at
// all is reported the same way, with Err holding the syntax error rather than
// an annotation sentinel, so a caller that branches on the sentinels needs a
// default branch as well.
//
// A directive written at a scope it does not take wraps
// [ErrMisplacedDirective].
//
// A refusal of a SQL document is a ParseError too, with Line, Column and Offset
// set. File is set where the reader knows the document's file, and errors.Is
// reaches the refusal's own cause through Err, such as
// [ErrUnsupportedFeature].
//
// The readers of YAML and HCL documents, core/yamlschema and
// atlascompat.ParseAtlasHCL, return an error that holds a ParseError. That
// error's text is the reader's own sentence, which can name the position in the
// middle, and the ParseError's text is the reason behind the position. Line is
// set where the reader knows it, and so is Column, with Offset. A YAML refusal
// that knows only the key of an object leaves them zero.
type ParseError struct {
	// File names the source file being parsed. For in-memory parsing it is
	// the name the caller supplied for diagnostics.
	File string
	// Line is the 1-based line at fault, and zero when the failure is not
	// tied to a single line. Check it before reporting a position.
	Line int
	// Column is the 1-based column in Line, and zero when only the line is
	// known. It counts characters, as an editor's cursor does: a multi-byte
	// character is one column and a tab is one column. A byte that is not
	// valid UTF-8 is one column.
	Column int
	// Offset is the byte offset of the position from the start of the
	// document, from 0. It is meaningful where Column is set, and on an error
	// [At] returned, which no reader has given a line yet.
	Offset int
	// Directive names the //ptah: directive at fault without its leading
	// slashes, such as "ptah:schema:field". Empty when the failure is not
	// about one directive.
	Directive string
	// Attribute names the directive attribute at fault. Empty when the
	// failure is not about one attribute.
	Attribute string
	// Err is the wrapped cause, reachable through Unwrap.
	Err error
	// Message, when set, replaces Err's text in Error.
	Message string
}

// Error returns Message when set and Err's text otherwise. An error carrying
// neither still formats as a non-empty description of its kind, and a nil
// receiver formats rather than panicking. An error with Column set opens with
// its position: file:line:column where File names the document, and
// "line L, column C" where nothing does.
func (e *ParseError) Error() string {
	if e == nil {
		return "<nil>"
	}
	text := e.reason()
	switch {
	case e.Column == 0:
		return text
	case e.File != "":
		return fmt.Sprintf("%s:%d:%d: %s", e.File, e.Line, e.Column, text)
	default:
		return fmt.Sprintf("line %d, column %d: %s", e.Line, e.Column, text)
	}
}

func (e *ParseError) reason() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "parse error"
}

// Unwrap returns Err, so errors.Is and errors.As reach the wrapped cause. A
// nil receiver returns nil.
func (e *ParseError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// At returns err as a refusal at a byte offset of the SQL document being read,
// counted from 0: a [ParseError] with Offset set and no line yet, whose text is
// err's. The reader of the document gives it its line and column, so a parser
// states where it stopped in the one unit it holds and writes no position in
// its sentence. An owner's parser passes [ptah.run/core/sqlext.Claim].Offset
// plus the offset in the claim's text. A nil err returns nil.
func At(offset int, err error) error {
	if err == nil {
		return nil
	}
	return &ParseError{Offset: offset, Err: err}
}

// PlanError reports a migration planning failure. The migration/planner
// package returns it, and errors.As(err, &planErr) retrieves it. Err
// conventionally wraps [ErrInvalidSchemaDiff] for a schema diff the planner
// refuses to plan and [ErrUnsupportedDialect] for a dialect Ptah cannot plan
// for, so errors.Is on the same error selects the branch.
type PlanError struct {
	// Dialect names the dialect the plan targeted. It may be empty when the
	// failure is not tied to one dialect.
	Dialect string
	// Err is the wrapped cause, reachable through Unwrap.
	Err error
	// Message, when set, replaces Err's text in Error.
	Message string
}

// Error returns Message when set and Err's text otherwise. An error carrying
// neither still formats as a non-empty description of its kind, and a nil
// receiver formats rather than panicking.
func (e *PlanError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "plan error"
}

// Unwrap returns Err, so errors.Is and errors.As reach the wrapped cause. A
// nil receiver returns nil.
func (e *PlanError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// RenderError reports a SQL rendering failure. The engine/builtin and core/query
// packages return it, and errors.As(err, &renderErr) retrieves it. Err wraps
// [ErrUnsupportedDialect] for a dialect Ptah cannot render,
// [ErrInvalidSchemaDiff] for a schema or node that is malformed, and
// otherwise whatever the render target reported. Branch with errors.Is on the
// sentinels rather than on this concrete type alone: a construct the target
// refuses arrives as a [CapabilityError] instead.
type RenderError struct {
	// Dialect names the render target the failure occurred on.
	Dialect string
	// Node is the AST node whose rendering failed, when the reporting site
	// held one; it is nil for failures not tied to a single node.
	Node ast.Node
	// Err is the wrapped cause, reachable through Unwrap.
	Err error
	// Message, when set, replaces Err's text in Error.
	Message string
}

// Error returns Message when set and Err's text otherwise. An error carrying
// neither still formats as a non-empty description of its kind, and a nil
// receiver formats rather than panicking.
func (e *RenderError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "render error"
}

// Unwrap returns Err, so errors.Is and errors.As reach the wrapped cause. A
// nil receiver returns nil.
func (e *RenderError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// CapabilityError reports a requested feature that is not available for the
// selected dialect or concrete server capability set. Retrieve it with
// errors.As(err, &capErr); Err conventionally wraps [ErrUnsupportedFeature],
// so errors.Is(err, ErrUnsupportedFeature) matches the refusal.
type CapabilityError struct {
	// Dialect names the dialect or server the feature was refused for.
	Dialect string
	// Feature names the refused feature or capability. It is a diagnostic
	// label meant to be reported, not a key to branch on -- branch on the
	// sentinel Err wraps.
	Feature string
	// Err is the wrapped cause, reachable through Unwrap.
	Err error
	// Message, when set, replaces Err's text in Error.
	Message string
}

// Error returns Message when set and Err's text otherwise. An error carrying
// neither still formats as a non-empty description of its kind, and a nil
// receiver formats rather than panicking.
func (e *CapabilityError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "capability error"
}

// Unwrap returns Err, so errors.Is and errors.As reach the wrapped cause. A
// nil receiver returns nil.
func (e *CapabilityError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
