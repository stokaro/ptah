// Package dbmlrender writes a Ptah schema as DBML.
//
// It is a format adapter and nothing else: it reads [schemamodel.Database] and
// produces text. It plans nothing, converts nothing to SQL, and is not a second
// place where schema semantics are decided (stokaro/ptah#2065).
//
// # What canonical means here
//
// The same schema renders to the same bytes: LF endings, one trailing newline,
// and an order that comes from the schema rather than from a map. Enums and
// tables are sorted by their identity; columns keep the order they were
// declared in, because that order is part of what the schema says and
// re-sorting it would be the renderer editing the schema. Indexes and
// references are sorted by name, since neither carries a meaningful order.
//
// # What DBML cannot say
//
// DBML describes tables, columns, enums, indexes, checks and references,
// composite primary and foreign keys included. A Ptah schema can hold views,
// functions, triggers, sequences, domains, policies and more, and none of them
// has a DBML spelling; neither has an EXCLUDE constraint, nor a key's
// DEFERRABLE or MATCH FULL. Those are not dropped quietly: [Result.Omitted]
// names every one that had members and no representation, so a caller can
// report the loss rather than discover it later (stokaro/ptah#2065 asks for
// exactly that, and a format that reported nothing would make a DBML export look
// like a complete description of the database).
package dbmlrender

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaexport"
	"ptah.run/internal/schemaexportloss"
)

// Options selects what is rendered.
type Options struct {
	// Target supplies optional source context to the selected model reporters.
	// Owned objects must retain their parent table's source spelling.
	Target string
	// IncludeTables and ExcludeTables narrow the table set by name. Empty
	// includes everything.
	IncludeTables []string
	ExcludeTables []string
}

// Result is the rendered document and what it could not carry.
type Result struct {
	// DBML is the document: LF endings, one trailing newline, empty when the
	// schema has nothing DBML can express.
	DBML string
	// Omitted names what the schema holds and DBML cannot write, sorted, each
	// as "what (count)": an object family with no DBML spelling, such as
	// "views (2)", or a property of a key the export does write, such as
	// "DEFERRABLE on keys (1)".
	Omitted []string
	// FilteredReferences names the foreign keys of the document's tables that
	// point to a table the include and exclude lists leave out, sorted. A
	// reference to a table the document does not define makes it unreadable, so
	// none of them is written.
	FilteredReferences []string
	// Contents counts the tables, columns and enums the document defines.
	Contents schemaexport.Contents
}

// Warnings are the lines a command writes to its diagnostics stream, one per
// entry in FilteredReferences and in Omitted, so every command that writes DBML
// says the same thing about what it left out. A command writes them before the
// document, not after: a caller reading the output has the document by then.
func (r Result) Warnings() []string {
	warnings := make([]string, 0, len(r.FilteredReferences)+len(r.Omitted))
	for _, reference := range r.FilteredReferences {
		warnings = append(warnings, fmt.Sprintf("warning: %s; the table filter leaves that table out, so the export leaves the key out", reference))
	}
	for _, omitted := range r.Omitted {
		warnings = append(warnings, fmt.Sprintf("warning: DBML cannot express %s; the export leaves them out", omitted))
	}
	return warnings
}

// Render writes the schema as DBML.
func Render(ctx context.Context, db *schemamodel.Database, opts Options, runtime schemaext.ReportingRuntime) (Result, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return Result{}, err
	}
	if db == nil {
		return Result{}, fmt.Errorf("schema database is nil")
	}
	b := &builder{db: db, opts: opts, indexes: schemaexport.IndexesByTable(db), scope: newTableScope(db, opts)}
	if metadata := b.selectedExportMetadata(); len(metadata) > 0 {
		return Result{}, exportMetadataError(metadata)
	}
	values, err := b.featureValues()
	if err != nil {
		return Result{}, err
	}
	featureCounts, err := schemaexportloss.FeatureCounts(ctx, opts.Target, values, runtime)
	if err != nil {
		return Result{}, err
	}
	omitted := append(schemaexportloss.CommonFamilies(b.scope.families(db)), b.omittedKeys()...)
	omitted = append(omitted, schemaexportloss.Descriptions(featureCounts)...)
	omitted = append(omitted, b.omittedStorage()...)
	sort.Strings(omitted)
	references, filtered := b.references()
	tables := b.selected()
	contents := schemaexport.Contents{Tables: len(tables), Enums: len(db.Enums)}
	for _, table := range tables {
		contents.Fields += len(b.fieldsOf(table))
	}
	result := Result{DBML: b.render(references), Omitted: omitted, FilteredReferences: filtered, Contents: contents}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	return result, nil
}

func exportMetadataError(metadata []schemamodel.ExportMetadata) error {
	declarations := make([]string, 0, len(metadata))
	for _, item := range metadata {
		declarations = append(declarations, fmt.Sprintf(
			"%s %q %s=%q",
			item.Kind,
			item.Name,
			item.Attribute,
			item.Value,
		))
	}
	return fmt.Errorf(
		"DBML cannot represent API export metadata without loss: %s; use YAML, HCL, or Go annotations",
		strings.Join(declarations, "; "),
	)
}

type builder struct {
	db      *schemamodel.Database
	opts    Options
	indexes map[string][]schemamodel.Index
	scope   tableScope
}

func (b *builder) selectedExportMetadata() []schemamodel.ExportMetadata {
	selected := &schemamodel.Database{Tables: b.selected()}
	for _, table := range selected.Tables {
		selected.Fields = append(selected.Fields, b.fieldsOf(table)...)
	}
	return schemamodel.ExportMetadataIn(selected)
}

func (b *builder) render(references []string) string {
	blocks := make([]string, 0, 8)
	blocks = append(blocks, b.enums()...)
	blocks = append(blocks, b.tables()...)
	blocks = append(blocks, references...)
	if len(blocks) == 0 {
		return ""
	}
	return strings.Join(blocks, "\n\n") + "\n"
}
