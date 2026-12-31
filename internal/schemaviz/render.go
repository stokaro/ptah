// Package schemaviz renders goschema databases as graph descriptions.
package schemaviz

import (
	"fmt"
	"html"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaexport"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
)

const (
	FormatDOT     = "dot"
	FormatMermaid = "mermaid"
	ThemeLight    = "light"
	ThemeDark     = "dark"
)

// Options configures schema graph rendering.
type Options struct {
	Format         string
	IncludeColumns bool
	ExcludeTables  []string
	Theme          string
	// Annotations marks nodes with what an analysis found about them, keyed by
	// the table's qualified name. An empty map renders exactly the diagram
	// that rendered before annotations existed.
	//
	// The renderer takes findings as data rather than importing an analyzer:
	// what marks a node is a severity and a few labels, and a graph renderer
	// that knew about security rules would have to learn about the next
	// analysis too (stokaro/ptah#1035).
	Annotations map[string]Annotation
	// Unattached carries what an analysis found about objects this diagram has
	// no node for -- a routine, a schema. They are emitted as a comment rather
	// than dropped: a diagram that silently shows three of five findings is
	// worse than one that shows three and says so.
	Unattached []string
}

// Annotation is what an analysis found about one node.
type Annotation struct {
	// Severity is the highest severity among the node's findings: info,
	// warning, or error. An unrecognized value renders as info, because a
	// severity the renderer does not know must not out-rank the ones it does.
	Severity string
	// Labels are the finding codes, in the order they should be shown.
	Labels []string
}

// Severity values Annotation understands.
const (
	SeverityInfo    = "info"
	SeverityWarning = "warning"
	SeverityError   = "error"
)

type relationship struct {
	From  string
	To    string
	Label string
}

// Render emits a schema graph in DOT or Mermaid erDiagram format.
func Render(db *schemamodel.Database, opts Options) ([]byte, error) {
	opts = normalizeOptions(opts)
	if opts.Format != FormatDOT && opts.Format != FormatMermaid {
		return nil, fmt.Errorf("unsupported visualization format %q: expected dot or mermaid", opts.Format)
	}
	if opts.Theme != ThemeLight && opts.Theme != ThemeDark {
		return nil, fmt.Errorf("unsupported visualization theme %q: expected light or dark", opts.Theme)
	}
	if db == nil {
		return nil, fmt.Errorf("schema is required")
	}
	model := buildModel(db, opts.ExcludeTables)
	opts.Unattached = unattachedNotes(model, opts)
	switch opts.Format {
	case FormatDOT:
		return []byte(renderDOT(model, opts)), nil
	default:
		return []byte(renderMermaid(model, opts)), nil
	}
}

type graphModel struct {
	Tables        []schemamodel.Table
	FieldsByTable map[string][]schemamodel.Field
	KeysByTable   map[string]tableKeys
	Relationships []relationship
}

// tableKeys names the key columns of one table, whether the key is declared on
// the column or on the table.
type tableKeys struct {
	primary map[string]bool
	foreign map[string]bool
}

// labels returns the key markers of a column, in the order every format writes
// them.
func (k tableKeys) labels(column string) []string {
	labels := make([]string, 0, 2)
	if k.primary[column] {
		labels = append(labels, "PK")
	}
	if k.foreign[column] {
		labels = append(labels, "FK")
	}
	return labels
}

func normalizeOptions(opts Options) Options {
	opts.Format = strings.ToLower(strings.TrimSpace(opts.Format))
	if opts.Format == "" {
		opts.Format = FormatMermaid
	}
	opts.Theme = strings.ToLower(strings.TrimSpace(opts.Theme))
	if opts.Theme == "" {
		opts.Theme = ThemeLight
	}
	return opts
}

func buildModel(db *schemamodel.Database, excludeTables []string) graphModel {
	excluded := tableSet(excludeTables)
	tables := make([]schemamodel.Table, 0, len(db.Tables))
	tableByStruct := make(map[string]schemamodel.Table)
	tableNames := make(map[string]struct{})
	for _, table := range db.Tables {
		if isExcludedTable(excluded, table.QualifiedName()) {
			continue
		}
		tables = append(tables, table)
		tableByStruct[table.StructName] = table
		tableNames[table.QualifiedName()] = struct{}{}
	}

	fields := schemaexport.DocumentColumns(db)
	fieldsByTable := make(map[string][]schemamodel.Field)
	seenFields := make(map[string]struct{})
	for _, field := range fields {
		table, ok := tableByStruct[field.StructName]
		if !ok {
			continue
		}
		tableName := table.QualifiedName()
		key := tableName + "\x00" + field.Name
		if _, ok := seenFields[key]; ok {
			continue
		}
		seenFields[key] = struct{}{}
		fieldsByTable[tableName] = append(fieldsByTable[tableName], field)
	}

	relationships := fieldRelationships(tables, fieldsByTable, tableNames)
	relationships = append(relationships, constraintRelationships(tables, db.Constraints, tableNames)...)
	relationships = uniqueRelationships(relationships)
	slices.SortFunc(relationships, func(left, right relationship) int {
		for _, cmp := range []int{
			strings.Compare(left.From, right.From),
			strings.Compare(left.To, right.To),
			strings.Compare(left.Label, right.Label),
		} {
			if cmp != 0 {
				return cmp
			}
		}
		return 0
	})

	return graphModel{
		Tables:        tables,
		FieldsByTable: fieldsByTable,
		KeysByTable:   keysByTable(db, tables, fieldsByTable),
		Relationships: relationships,
	}
}

func keysByTable(
	db *schemamodel.Database,
	tables []schemamodel.Table,
	fieldsByTable map[string][]schemamodel.Field,
) map[string]tableKeys {
	keys := make(map[string]tableKeys, len(tables))
	tableByStruct := make(map[string]schemamodel.Table, len(tables))
	for _, table := range tables {
		tableByStruct[table.StructName] = table
		name := table.QualifiedName()
		foreign := make(map[string]bool)
		for _, field := range fieldsByTable[name] {
			if strings.TrimSpace(field.Foreign) != "" {
				foreign[field.Name] = true
			}
		}
		keys[name] = tableKeys{
			primary: schemaexport.DocumentPrimaryKey(db.Tables, table, fieldsByTable[name]),
			foreign: foreign,
		}
	}
	for _, constraint := range db.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		table, ok := tableForConstraint(tables, tableByStruct, constraint)
		if !ok {
			continue
		}
		for _, column := range constraint.Columns {
			keys[table.QualifiedName()].foreign[column] = true
		}
	}
	return keys
}

func fieldRelationships(tables []schemamodel.Table, fieldsByTable map[string][]schemamodel.Field, tableNames map[string]struct{}) []relationship {
	relationships := make([]relationship, 0)
	for _, table := range tables {
		for _, field := range fieldsByTable[table.QualifiedName()] {
			if strings.TrimSpace(field.Foreign) == "" {
				continue
			}
			refTable := schemaexport.ResolveReferenceTable(tables, tableNames, table, field.Foreign)
			if refTable == "" {
				continue
			}
			label := field.ForeignKeyName
			if label == "" {
				label = schemaprep.GenerateForeignKeyName(table.Name, field.Name)
			}
			relationships = append(relationships, relationship{
				From:  table.QualifiedName(),
				To:    refTable,
				Label: label,
			})
		}
	}
	return relationships
}

func constraintRelationships(tables []schemamodel.Table, constraints []schemamodel.Constraint, tableNames map[string]struct{}) []relationship {
	tableByStruct := make(map[string]schemamodel.Table)
	for _, table := range tables {
		tableByStruct[table.StructName] = table
	}
	relationships := make([]relationship, 0)
	for _, constraint := range constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") || constraint.ForeignTable == "" {
			continue
		}
		table, ok := tableForConstraint(tables, tableByStruct, constraint)
		if !ok {
			continue
		}
		refTable := schemaexport.ResolveReferenceTable(tables, tableNames, table, constraint.ForeignTable)
		if refTable == "" {
			continue
		}
		label := constraint.Name
		if label == "" {
			label = schemaprep.GenerateForeignKeyName(table.Name, strings.Join(constraint.Columns, "_"))
		}
		relationships = append(relationships, relationship{
			From:  table.QualifiedName(),
			To:    refTable,
			Label: label,
		})
	}
	return relationships
}

func uniqueRelationships(relationships []relationship) []relationship {
	seen := make(map[relationship]struct{}, len(relationships))
	out := make([]relationship, 0, len(relationships))
	for _, rel := range relationships {
		if _, ok := seen[rel]; ok {
			continue
		}
		seen[rel] = struct{}{}
		out = append(out, rel)
	}
	return out
}

func tableForConstraint(
	tables []schemamodel.Table,
	tableByStruct map[string]schemamodel.Table,
	constraint schemamodel.Constraint,
) (schemamodel.Table, bool) {
	if constraint.Table != "" {
		for _, table := range tables {
			if table.QualifiedName() == constraint.Table {
				return table, true
			}
		}
		ref, ok := tableref.Parse(constraint.Table)
		if !ok || ref.Qualified {
			return schemamodel.Table{}, false
		}
		if table, ok := tableByStruct[constraint.StructName]; ok && table.Name == ref.Name {
			return table, true
		}
		var match schemamodel.Table
		found := false
		for _, table := range tables {
			if table.Name != ref.Name {
				continue
			}
			if found {
				return schemamodel.Table{}, false
			}
			match = table
			found = true
		}
		return match, found
	}
	table, ok := tableByStruct[constraint.StructName]
	return table, ok
}

func renderDOT(model graphModel, opts Options) string {
	var b strings.Builder
	b.WriteString("digraph ptah_schema {\n")
	b.WriteString("  graph [rankdir=LR, pad=0.2, nodesep=0.6, ranksep=0.8")
	if opts.Theme == ThemeDark {
		b.WriteString(", bgcolor=\"#111827\"")
	}
	b.WriteString("];\n")
	if opts.Theme == ThemeDark {
		b.WriteString("  node [shape=plain, margin=0, fontname=\"Helvetica\"];\n")
		b.WriteString("  edge [color=\"#60a5fa\", fontcolor=\"#dbeafe\"];\n")
	} else {
		b.WriteString("  node [shape=plain, margin=0, fontname=\"Helvetica\"];\n")
		b.WriteString("  edge [color=\"#2563eb\", fontcolor=\"#1e3a8a\"];\n")
	}
	for _, table := range model.Tables {
		fmt.Fprintf(&b, "  %q [label=<\n%s\n  >];\n", table.QualifiedName(), dotTableLabel(table, model, opts))
	}
	for _, rel := range model.Relationships {
		fmt.Fprintf(&b, "  %q -> %q [label=%q];\n", rel.From, rel.To, rel.Label)
	}
	for _, note := range opts.Unattached {
		fmt.Fprintf(&b, "  // %s\n", note)
	}
	b.WriteString("}\n")
	return b.String()
}

// annotationColors maps a severity onto the border a marked node is drawn
// with, per theme.
//
// The colors are the ones the rest of this renderer already uses for text and
// edges, darkened or lightened per theme, so a marked node reads as part of the
// diagram rather than as something pasted onto it.
func annotationColor(severity, theme string) string {
	dark := theme == ThemeDark
	switch severity {
	case SeverityError:
		if dark {
			return "#f87171"
		}
		return "#b91c1c"
	case SeverityWarning:
		if dark {
			return "#fbbf24"
		}
		return "#b45309"
	default:
		if dark {
			return "#60a5fa"
		}
		return "#1d4ed8"
	}
}

func dotTableLabel(table schemamodel.Table, model graphModel, opts Options) string {
	borderColor := "#64748b"
	headerColor := "#e2e8f0"
	rowColor := "#f8fafc"
	headerTextColor := "#0f172a"
	rowTextColor := "#334155"
	if opts.Theme == ThemeDark {
		borderColor = "#94a3b8"
		headerColor = "#374151"
		rowColor = "#1f2937"
		headerTextColor = "#f9fafb"
		rowTextColor = "#e5e7eb"
	}
	// A marked node is drawn in its severity's color, so the diagram carries
	// the finding rather than a legend the reader has to hold in their head.
	annotation, marked := opts.Annotations[table.QualifiedName()]
	if marked {
		borderColor = annotationColor(annotation.Severity, opts.Theme)
	}

	var b strings.Builder
	fmt.Fprintf(
		&b,
		"    <TABLE BORDER=\"1\" CELLBORDER=\"1\" CELLSPACING=\"0\" CELLPADDING=\"6\" COLOR=\"%s\">\n",
		borderColor,
	)
	fmt.Fprintf(
		&b,
		"      <TR><TD BGCOLOR=\"%s\"><FONT COLOR=\"%s\"><B>%s</B></FONT></TD></TR>\n",
		headerColor,
		headerTextColor,
		escapeHTML(table.QualifiedName()),
	)
	if marked {
		fmt.Fprintf(
			&b,
			"      <TR><TD ALIGN=\"LEFT\" BGCOLOR=\"%s\"><FONT COLOR=\"%s\">%s</FONT></TD></TR>\n",
			rowColor,
			annotationColor(annotation.Severity, opts.Theme),
			escapeHTML(annotation.Severity+": "+strings.Join(annotation.Labels, " ")),
		)
	}
	if opts.IncludeColumns {
		keys := model.KeysByTable[table.QualifiedName()]
		for _, field := range model.FieldsByTable[table.QualifiedName()] {
			fmt.Fprintf(
				&b,
				"      <TR><TD ALIGN=\"LEFT\" BGCOLOR=\"%s\"><FONT COLOR=\"%s\">%s</FONT></TD></TR>\n",
				rowColor,
				rowTextColor,
				escapeHTML(fieldLabel(field, keys.labels(field.Name))),
			)
		}
	}
	b.WriteString("    </TABLE>")
	return b.String()
}

func renderMermaid(model graphModel, opts Options) string {
	var b strings.Builder
	if opts.Theme == ThemeDark {
		b.WriteString("%%{init: {\"theme\": \"dark\"}}%%\n")
	}
	b.WriteString("erDiagram\n")
	tableNames := make([]string, 0, len(model.Tables))
	for _, table := range model.Tables {
		tableNames = append(tableNames, table.QualifiedName())
	}
	names := mermaidIdentifiers(tableNames, mermaidEntityKeywords)
	for _, table := range model.Tables {
		tableName := table.QualifiedName()
		fmt.Fprintf(&b, "  %s%s {\n", names[tableName], mermaidAlias(names[tableName], tableName))
		if opts.IncludeColumns {
			writeMermaidColumns(&b, model.FieldsByTable[tableName], model.KeysByTable[tableName])
		}
		b.WriteString("  }\n")
	}
	for _, rel := range model.Relationships {
		fmt.Fprintf(&b, "  %s ||--o{ %s : %s\n", names[rel.To], names[rel.From], mermaidText(rel.Label))
	}
	// Mermaid's erDiagram has no row for a finding, so an annotation cannot be
	// drawn on the node the way DOT draws it. It is written as a comment that
	// names the entity it belongs to rather than left out: the file then
	// carries every finding, and a reader who opens it sees which entity each
	// one is about. Use --format dot (or svg) for a diagram that shows them.
	for _, table := range model.Tables {
		annotation, marked := opts.Annotations[table.QualifiedName()]
		if !marked {
			continue
		}
		fmt.Fprintf(&b, "  %%%% %s: %s %s\n",
			names[table.QualifiedName()], annotation.Severity, strings.Join(annotation.Labels, " "))
	}
	for _, note := range opts.Unattached {
		fmt.Fprintf(&b, "  %%%% %s\n", note)
	}
	return b.String()
}

// writeMermaidColumns writes one attribute per column. A column whose name is not
// its identifier has the name in the attribute's comment.
func writeMermaidColumns(b *strings.Builder, fields []schemamodel.Field, keys tableKeys) {
	columnNames := make([]string, 0, len(fields))
	for _, field := range fields {
		columnNames = append(columnNames, field.Name)
	}
	names := mermaidIdentifiers(columnNames, mermaidAttributeKeywords)
	for _, field := range fields {
		name := names[field.Name]
		fmt.Fprintf(b, "    %s %s", mermaidType(field.Type), name)
		if labels := keys.labels(field.Name); len(labels) > 0 {
			b.WriteString(" " + strings.Join(labels, ","))
		}
		if name != field.Name {
			b.WriteString(" " + mermaidText(field.Name))
		}
		b.WriteString("\n")
	}
}

// The words erDiagram reads as syntax, in any letter case, where a table name
// and where a column name stands. One of them written as it is makes the whole
// diagram a syntax error.
var (
	mermaidEntityKeywords = []string{
		"class", "classdef", "end", "erdiagram", "many", "one", "style", "subgraph", "to",
	}
	mermaidAttributeKeywords = []string{"fk", "pk", "uk"}
)

// mermaidIdentifiers gives each of names an identifier of its own. A keyword gets
// an underscore after it, and an identifier that is taken gets a number. A name
// that is an identifier already keeps it, whatever names come before it.
func mermaidIdentifiers(names, keywords []string) map[string]string {
	identifiers := make(map[string]string, len(names))
	taken := make(map[string]bool, len(names))
	var adjusted []string
	for _, name := range names {
		if mermaidIdentifier(name) != name || slices.Contains(keywords, strings.ToLower(name)) {
			adjusted = append(adjusted, name)
			continue
		}
		identifiers[name], taken[name] = name, true
	}
	for _, name := range adjusted {
		base := mermaidIdentifier(name)
		if slices.Contains(keywords, strings.ToLower(base)) {
			base += "_"
		}
		identifier := base
		for suffix := 2; taken[identifier]; suffix++ {
			identifier = fmt.Sprintf("%s_%d", base, suffix)
		}
		identifiers[name], taken[identifier] = identifier, true
	}
	return identifiers
}

// mermaidAlias is the display name of an entity whose identifier is not the name
// of its table, and nothing for any other entity.
func mermaidAlias(identifier, name string) string {
	if identifier == name {
		return ""
	}
	return "[" + mermaidText(name) + "]"
}

// mermaidText quotes text for an entity alias, an attribute comment or a
// relationship label.
//
// Mermaid reads Markdown and HTML inside the quotes and has no backslash
// escape. A character with a meaning there is written as Mermaid's numeric
// entity, so the diagram shows the text as it is. An underscore between two
// ASCII letters or digits opens no emphasis and stays readable in the source.
func mermaidText(text string) string {
	runes := []rune(text)
	var b strings.Builder
	b.WriteByte('"')
	for i, r := range runes {
		plain := unicode.IsLetter(r) || unicode.IsNumber(r) || unicode.IsMark(r) || strings.ContainsRune(" .,:-/()'$@+=", r)
		if r == '_' {
			plain = betweenASCIIWords(runes, i)
		}
		if plain {
			b.WriteRune(r)
			continue
		}
		fmt.Fprintf(&b, "#%d;", r)
	}
	b.WriteByte('"')
	return b.String()
}

// betweenASCIIWords reports whether the run of underscores around position i has
// an ASCII letter or digit on both sides.
func betweenASCIIWords(text []rune, i int) bool {
	start, end := i, i
	for start >= 0 && text[start] == '_' {
		start--
	}
	for end < len(text) && text[end] == '_' {
		end++
	}
	return start >= 0 && end < len(text) && isASCIIWord(text[start]) && isASCIIWord(text[end])
}

func isASCIIWord(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9'
}

func fieldLabel(field schemamodel.Field, labels []string) string {
	suffix := ""
	if len(labels) > 0 {
		suffix = " " + strings.Join(labels, " ")
	}
	return fmt.Sprintf("%s : %s%s", field.Name, field.Type, suffix)
}

func mermaidType(sqlType string) string {
	sqlType = strings.TrimSpace(sqlType)
	if sqlType == "" {
		return "unknown"
	}
	replacer := strings.NewReplacer(" ", "_", "(", "_", ")", "", ",", "_")
	return mermaidIdentifier(replacer.Replace(sqlType))
}

func mermaidIdentifier(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "_"
	}
	var b strings.Builder
	for _, r := range name {
		if isASCIIWord(r) {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('_')
	}
	value := b.String()
	first := value[0]
	if first >= '0' && first <= '9' {
		return "_" + value
	}
	return value
}

func escapeHTML(value string) string {
	return html.EscapeString(value)
}

func tableSet(names []string) map[string]struct{} {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name != "" {
			set[name] = struct{}{}
		}
	}
	return set
}

func isExcludedTable(excluded map[string]struct{}, names ...string) bool {
	if len(excluded) == 0 {
		return false
	}
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, ok := excluded[name]; ok {
			return true
		}
		ref, ok := tableref.Parse(name)
		if !ok || !ref.Qualified {
			continue
		}
		if _, ok := excluded[ref.Name]; ok {
			return true
		}
	}
	return false
}

// A table can be left out of the drawing after the analysis has run.
func unattachedNotes(model graphModel, opts Options) []string {
	if len(opts.Annotations) == 0 {
		return opts.Unattached
	}
	drawn := make(map[string]bool, len(model.Tables))
	for _, table := range model.Tables {
		drawn[table.QualifiedName()] = true
	}
	var extra []string
	for name, annotation := range opts.Annotations {
		if !drawn[name] {
			extra = append(extra, "table "+name+": "+annotation.Severity+" "+strings.Join(annotation.Labels, " "))
		}
	}
	slices.Sort(extra)
	return slices.Concat(opts.Unattached, extra)
}
