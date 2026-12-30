package atlasreport

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"text/template"

	"ptah.run/internal/sqlscript"
)

// SchemaPlan is the `schema plan --format` template payload.
//
// File and Lint follow the published atlasexec contract. The top-level
// fields also let a schema diff template read the SQL and Ptah assessments.
type SchemaPlan struct {
	Env  Env
	File SchemaPlanFile
	Lint any `json:",omitempty"`
	// Name is the plan name, which is also the default plan file's base name.
	Name string
	// Dialect is the target dialect the statements were rendered for. It is
	// empty for a plan read back from the Atlas `.plan.hcl` format, which has
	// no field for it. The `sql` helper reads the statements as this dialect
	// when it indents them.
	Dialect string
	// From and To are the plan's source and desired-state fingerprints, the
	// same two values the plan file records.
	From string
	To   string
	// Include lists the selected objects.
	Include []string `json:",omitempty"`
	// Exclude are the exclusion patterns the plan was computed with.
	Exclude []string `json:",omitempty"`
	// Destructive reports whether any statement was classified destructive.
	Destructive bool
	// Changes are the ordered planned statements.
	Changes []SchemaPlanChange
	// MigrationBody is the plan file's `migration` attribute exactly as it is
	// written to disk. It differs from joining `.Changes` only in separator
	// whitespace, and it is the field to read when the template must reproduce
	// the artifact rather than describe it. Any directives the plan carries
	// are in here, in the first statement's header, because that is where they
	// are written and where the readers that honor them look.
	MigrationBody string
}

// SchemaPlanChange is one planned statement and the safety classification the
// plan recorded for it.
type SchemaPlanChange struct {
	Cmd      string
	Severity string
	Reason   string
	// Access and AccessReason are the access assessment the plan recorded
	// for a statement an owned operation rendered: widens, narrows, unchanged
	// or unknown, and why. Both are empty, and left out of JSON, for every
	// other statement.
	Access       string `json:",omitempty"`
	AccessReason string `json:",omitempty"`
}

// SchemaPlanOptions carries the plan-file fields [NewSchemaPlan] renders.
//
// It takes primitives rather than a plan file so this package keeps reporting
// and stays out of the schema-planning dependency graph, the same way
// [NewSchemaDiff] takes statements.
type SchemaPlanOptions struct {
	Lint          any
	Name          string
	Dialect       string
	From          string
	To            string
	Include       []string
	Exclude       []string
	Destructive   bool
	Statements    []SchemaPlanChange
	MigrationBody string
}

// NewSchemaPlan builds the template payload.
func NewSchemaPlan(opts SchemaPlanOptions) SchemaPlan {
	changes := opts.Statements
	if changes == nil {
		changes = make([]SchemaPlanChange, 0)
	}
	stmts := make([]SchemaPlanStatement, len(changes))
	for i, change := range changes {
		stmts[i].Text = change.Cmd
	}
	return SchemaPlan{
		Env:           Env{Driver: opts.Dialect},
		File:          SchemaPlanFile{Name: opts.Name, FromHash: opts.From, ToHash: opts.To, Migration: opts.MigrationBody, Stmts: stmts},
		Lint:          opts.Lint,
		Name:          opts.Name,
		Dialect:       opts.Dialect,
		From:          opts.From,
		To:            opts.To,
		Include:       opts.Include,
		Exclude:       opts.Exclude,
		Destructive:   opts.Destructive,
		Changes:       changes,
		MigrationBody: opts.MigrationBody,
	}
}

// WriteSchemaPlan renders the plan through the operator's `--format` template.
func WriteSchemaPlan(w io.Writer, format string, result SchemaPlan) error {
	tmpl, err := newSchemaPlanTemplate(format)
	if err != nil {
		return err
	}
	var out bytes.Buffer
	if err := tmpl.Execute(&out, result); err != nil {
		return fmt.Errorf("execute --format template: %w", err)
	}
	_, err = w.Write(out.Bytes())
	return err
}

// ValidateSchemaPlanTemplate parses the template without rendering it, so a
// malformed one is refused before any database is opened.
func ValidateSchemaPlanTemplate(format string) error {
	_, err := newSchemaPlanTemplate(format)
	return err
}

// newSchemaPlanTemplate registers the full shared helper set plus `sql`.
//
// `schema diff` gates the shared set behind an environment variable because
// the pinned community binary offers `sql` alone there, and rendering more
// would let ptah-compat succeed on a template that binary refuses. No such
// reading exists here: that binary runs no `schema plan` at all, so every
// invocation of this verb is already outside its behavior, and withholding
// helpers would cost a capability without buying compatibility with anything.
func newSchemaPlanTemplate(format string) (*template.Template, error) {
	funcs := atlasTemplateFuncs()
	funcs["sql"] = schemaPlanSQL
	tmpl, err := template.New("atlas-schema-plan-format").Funcs(funcs).Parse(format)
	if err != nil {
		return nil, fmt.Errorf("parse --format template: %w", err)
	}
	return tmpl, nil
}

// MarshalSQL renders the planned statements as one executable script, with the
// same optional indent argument `schema diff`'s `sql` takes.
func (r SchemaPlan) MarshalSQL(indent ...string) (string, error) {
	if len(indent) > 1 {
		return "", fmt.Errorf("unexpected number of arguments: %d", len(indent))
	}
	var sql strings.Builder
	for _, change := range r.Changes {
		cmd := strings.TrimSuffix(change.Cmd, ";")
		fmt.Fprintf(&sql, "%s%s\n", cmd, sqlscript.Terminator(cmd))
	}
	text := sql.String()
	if len(indent) == 0 || indent[0] == "" || text == "" {
		return text, nil
	}
	return schemaIndentSQL(r.Dialect, text, indent[0]), nil
}

func schemaPlanSQL(result SchemaPlan, indent ...string) (string, error) {
	return result.MarshalSQL(indent...)
}

// SchemaPlanFile holds the transition read by atlasexec.SchemaPlan.
type SchemaPlanFile struct {
	Name, FromHash, ToHash, Migration string
	Stmts                             []SchemaPlanStatement
}

// SchemaPlanStatement exposes the SQL text in an atlasexec plan.
type SchemaPlanStatement struct {
	Text string
}
