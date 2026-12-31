// Package docsrender turns a desired schema into Markdown reference
// documentation.
//
// It is the local answer to a hosted documentation service: the same schema
// Ptah already reads for every other export target, written out as prose a
// reader can commit beside the code (stokaro/ptah#1712).
package docsrender

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/schemaexport"
)

// Options selects what the document covers.
type Options struct {
	IncludeTables []string
	ExcludeTables []string
	// Title heads the document. Empty uses a neutral default rather than
	// inventing a project name.
	Title string
}

// Result is the rendered document and anything worth telling the caller.
type Result struct {
	Data        []byte
	Diagnostics []string
	// Contents counts the tables, columns and enums the document lists.
	Contents schemaexport.Contents
}

const defaultTitle = "Schema reference"

// Render writes the document.
//
// Every column of every selected table appears. That is deliberate and unlike
// the API targets, which project a public shape: documentation that hid a
// column would describe a schema the reader does not have.
func Render(db *schemamodel.Database, opts Options) (Result, error) {
	if db == nil {
		return Result{}, fmt.Errorf("schema database is nil")
	}
	db = declaredenum.NameColumns(db)
	tables := schemaexport.SelectTables(db, schemaexport.Options{
		IncludeTables: opts.IncludeTables,
		ExcludeTables: opts.ExcludeTables,
	})

	var out strings.Builder
	title := opts.Title
	if title == "" {
		title = defaultTitle
	}
	fmt.Fprintf(&out, "# %s\n", title)

	var diagnostics []string
	if len(tables) == 0 {
		// An empty document is a worse answer than an empty document that says
		// so: the reader cannot tell "no tables" from "the filter matched none".
		out.WriteString("\nNo tables are selected.\n")
		diagnostics = append(diagnostics, "no tables matched the selection")
		return Result{Data: []byte(out.String()), Diagnostics: diagnostics}, nil
	}

	slices.SortFunc(tables, func(a, b schemamodel.Table) int { return strings.Compare(a.QualifiedName(), b.QualifiedName()) })
	out.WriteString("\n")
	used := map[string]bool{anchor(title): true}
	for _, table := range tables {
		name := table.QualifiedName()
		base := anchor(name)
		slug := base
		for n := 1; used[slug]; n++ {
			slug = fmt.Sprintf("%s-%d", base, n)
		}
		used[slug] = true
		fmt.Fprintf(&out, "- [%s](#%s)\n", name, slug)
	}
	indexes := schemaexport.IndexesByTable(db)
	columns := make(map[string][]schemamodel.Field, len(tables))
	for _, field := range schemaexport.DocumentColumns(db) {
		columns[field.StructName] = append(columns[field.StructName], field)
	}
	contents := schemaexport.Contents{Tables: len(tables), Enums: len(db.Enums)}
	for _, table := range tables {
		contents.Fields += len(columns[table.StructName])
		writeTable(&out, db, table, columns[table.StructName])
		writeIndexes(&out, indexes[table.QualifiedName()])
	}
	writeEnums(&out, db)
	return Result{Data: []byte(out.String()), Diagnostics: diagnostics, Contents: contents}, nil
}

func writeTable(out *strings.Builder, db *schemamodel.Database, table schemamodel.Table, columns []schemamodel.Field) {
	fmt.Fprintf(out, "\n## %s\n", table.QualifiedName())
	if table.Comment != "" {
		fmt.Fprintf(out, "\n%s\n", table.Comment)
	}
	out.WriteString("\n| Column | Type | Null | Default | Key | Comment |\n")
	out.WriteString("| --- | --- | --- | --- | --- | --- |\n")
	primaryKey := schemaexport.DocumentPrimaryKey(db.Tables, table, columns)
	for _, field := range columns {
		fmt.Fprintf(out, "| %s | %s | %s | %s | %s | %s |\n",
			cell(field.Name), cell(field.Type), nullability(field, primaryKey),
			cell(defaultOf(field)), cell(keyOf(field, primaryKey)), cell(field.Comment))
	}
	if lines := schemaexport.DocumentConstraints(db, table); len(lines) > 0 {
		out.WriteString("\n**Constraints and expressions**\n\n")
		for _, line := range lines {
			fmt.Fprintf(out, "- `%s`\n", line)
		}
	}
}

func writeIndexes(out *strings.Builder, indexes []schemamodel.Index) {
	var lines []string
	for _, index := range indexes {
		kind := "index"
		if index.Unique {
			kind = "unique index"
		}
		lines = append(lines, fmt.Sprintf("- `%s` — %s on %s", index.Name, kind,
			schemaexport.DocumentIndexColumns(index)))
	}
	if len(lines) == 0 {
		return
	}
	slices.Sort(lines)
	out.WriteString("\n**Indexes**\n\n")
	out.WriteString(strings.Join(lines, "\n"))
	out.WriteString("\n")
}

func writeEnums(out *strings.Builder, db *schemamodel.Database) {
	if len(db.Enums) == 0 {
		return
	}
	out.WriteString("\n## Enums\n\n")
	names := make([]string, 0, len(db.Enums))
	byName := make(map[string]schemamodel.Enum, len(db.Enums))
	for _, enum := range db.Enums {
		names = append(names, enum.Name)
		byName[enum.Name] = enum
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(out, "- `%s` — %s\n", name, strings.Join(byName[name].Values, ", "))
	}
}

// defaultOf reports the column's default in the form it was declared.
//
// A non-empty Default counts on its own, and DefaultSet is consulted only to
// keep a deliberate empty-string default. The two are not equivalent: the Go
// annotation parser sets DefaultSet and the YAML loader does not, so requiring
// it would have documented every YAML-declared default as absent.
func defaultOf(field schemamodel.Field) string {
	if field.DefaultExpr != "" {
		return field.DefaultExpr
	}
	if field.Default != "" || field.DefaultSet {
		return field.Default
	}
	return ""
}

// keyOf names what makes the column special, most significant first. A column
// of a table-level PRIMARY KEY is a key column too, which the field's own flag
// does not say.
func keyOf(field schemamodel.Field, primaryKey map[string]bool) string {
	var parts []string
	if primaryKey[field.Name] {
		parts = append(parts, "PK")
	}
	if field.Unique || field.UniqueExpr != "" {
		parts = append(parts, "unique")
	}
	if field.Foreign != "" {
		parts = append(parts, "FK → "+field.Foreign)
	}
	return strings.Join(parts, ", ")
}

// nullability spells a column's nullability for the table, by the rule every
// export shares: a primary-key column is not nullable.
func nullability(field schemamodel.Field, primaryKey map[string]bool) string {
	if schemaexport.Nullable(field, primaryKey) {
		return "yes"
	}
	return "no"
}

// cell escapes the one character that would break a Markdown table row, and
// renders an empty value as an em dash so a column is never silently blank.
func cell(value string) string {
	value = strings.ReplaceAll(value, "|", `\|`)
	value = strings.ReplaceAll(value, "\n", " ")
	if strings.TrimSpace(value) == "" {
		return "—"
	}
	return value
}

// anchor is the GitHub-flavored heading anchor for a table name.
func anchor(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(name) {
		switch {
		case unicode.IsLetter(r), unicode.IsNumber(r), unicode.IsMark(r), r == '_', r == '-':
			b.WriteRune(r)
		case r == ' ':
			b.WriteRune('-')
		}
	}
	return b.String()
}
