package goschema

import (
	"fmt"
	"go/ast"
	"go/token"
	"slices"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
)

// ErrUnhostedField marks a column annotation whose struct has no table, view,
// embedding, or managed-data declaration. The parse error also satisfies
// [ptaherr.ErrMisplacedDirective].
var ErrUnhostedField = fmt.Errorf("%w: Go field has no table or embedding", ptaherr.ErrMisplacedDirective)

// sourceAnnotation keeps the location of declarations that need the whole Go
// root to determine their host or the identity of an expanded column.
type sourceAnnotation struct {
	position   token.Position
	directive  string
	structName string
	name       string
	check      bool
}

func (s *schemaParseState) recordSourceAnnotation(comment *ast.Comment, directive, structName, name string, check bool) {
	if s.inline == nil {
		return
	}
	s.inline.annotations = append(s.inline.annotations, sourceAnnotation{
		position: s.fset.Position(comment.Slash), directive: directive, structName: structName, name: name, check: check,
	})
}

func (a sourceAnnotation) refusal(attribute string, cause error, message string) error {
	return &ptaherr.ParseError{
		File: a.position.Filename, Line: a.position.Line, Column: a.position.Column,
		Directive: a.directive, Attribute: attribute, Err: cause, Message: message,
	}
}

func sourceHasColumnCheck(attributes map[string]string) bool {
	if attributes["check"] != "" {
		return true
	}
	for name, value := range attributes {
		if value != "" && strings.HasPrefix(name, "platform.") && strings.HasSuffix(name, ".check") {
			return true
		}
	}
	return false
}

func (in *inlineTypes) validateDeclarations(db *schemamodel.Database) error {
	tables := make(map[string]schemamodel.Table, len(db.Tables))
	hosts := make(map[string]bool)
	for _, table := range db.Tables {
		tables[table.StructName] = table
		hosts[table.StructName] = true
	}
	for _, view := range db.Views {
		hosts[view.StructName] = true
	}
	for _, view := range db.MaterializedViews {
		hosts[view.StructName] = true
	}
	dataHosts := make(map[string]bool, len(db.ManagedData))
	for _, data := range db.ManagedData {
		dataHosts[data.StructName] = true
	}
	embeddedTypes := make(map[string]bool)
	for _, embedded := range db.EmbeddedFields {
		embeddedTypes[embedded.EmbeddedTypeName] = true
	}
	fields := db.Fields
	if len(db.EmbeddedFields) > 0 {
		fields = schemamodel.ProcessEmbeddedFields(db.EmbeddedFields, fields)
	}
	fieldsByStruct := make(map[string][]schemamodel.Field, len(tables))
	for _, field := range fields {
		fieldsByStruct[field.StructName] = append(fieldsByStruct[field.StructName], field)
	}
	inlined, prefixed := inlineHosts(db)
	for _, a := range in.annotations {
		switch a.directive {
		case "ptah:schema:table":
			if err := validateSourcePrimaryKey(a, tables[a.structName], fieldsByStruct[a.structName]); err != nil {
				return err
			}
		case "ptah:schema:field":
			if !hosts[a.structName] && !embeddedTypes[a.structName] && !dataHosts[a.structName] {
				return a.refusal("", ErrUnhostedField, fmt.Sprintf(
					"//%s for column %q on struct %s has no table or embedding", a.directive, a.name, a.structName))
			}
			if a.check && prefixed[a.structName] {
				return a.refusal("check", ptaherr.ErrInvalidAttributeValue, fmt.Sprintf(
					"//%s check on %s.%s cannot be expanded by a prefixed inline embedding; declare the check on the table with the prefixed column name",
					a.directive, a.structName, a.name))
			}
		case "ptah:schema:index", "ptah:schema:constraint":
			if !hosts[a.structName] && inlined[a.structName] {
				return a.refusal("", ptaherr.ErrMisplacedDirective, fmt.Sprintf(
					"//%s %q on inline helper struct %s has no table; declare it on the embedding table",
					a.directive, a.name, a.structName))
			}
		}
	}
	return nil
}

// inlineHosts marks every helper used by a table, including descendants that
// inherit a prefix from a containing embedding.
func inlineHosts(db *schemamodel.Database) (inlined, prefixed map[string]bool) {
	inlined = make(map[string]bool)
	prefixed = make(map[string]bool)
	byHost := make(map[string][]schemamodel.EmbeddedField)
	for _, embedded := range db.EmbeddedFields {
		if embedded.Mode == "" || embedded.Mode == "inline" {
			byHost[embedded.StructName] = append(byHost[embedded.StructName], embedded)
		}
	}
	type use struct {
		name     string
		prefixed bool
	}
	seen := make(map[use]bool)
	var visit func(use)
	visit = func(current use) {
		if seen[current] {
			return
		}
		seen[current] = true
		for _, embedded := range byHost[current.name] {
			child := use{name: embedded.EmbeddedTypeName, prefixed: current.prefixed || embedded.Prefix != ""}
			inlined[child.name] = true
			if child.prefixed {
				prefixed[child.name] = true
			}
			visit(child)
		}
	}
	for _, table := range db.Tables {
		visit(use{name: table.StructName})
	}
	return inlined, prefixed
}

func validateSourcePrimaryKey(a sourceAnnotation, table schemamodel.Table, fields []schemamodel.Field) error {
	columns := make(map[string]bool, len(fields))
	var inline []string
	for _, field := range fields {
		if field.Primary && !slices.Contains(inline, field.Name) {
			inline = append(inline, field.Name)
		}
		columns[field.Name] = true
	}
	for _, name := range table.PrimaryKey {
		if !columns[name] {
			return a.refusal("primary_key", ptaherr.ErrInvalidAttributeValue, fmt.Sprintf(
				"primary_key on table %q names unknown column %q", table.QualifiedName(), name))
		}
	}
	if len(table.PrimaryKey) == 0 && len(inline) > 1 {
		return a.refusal("primary_key", ptaherr.ErrInvalidAttributeValue, fmt.Sprintf(
			"table %q has primary=true on multiple columns (%s); declare one primary_key on //ptah:schema:table",
			table.QualifiedName(), strings.Join(inline, ", ")))
	}
	for _, name := range inline {
		if len(table.PrimaryKey) > 0 && !slices.Contains(table.PrimaryKey, name) {
			return a.refusal("primary_key", ptaherr.ErrInvalidAttributeValue, fmt.Sprintf(
				"primary_key on table %q conflicts with primary=true on column %q", table.QualifiedName(), name))
		}
	}
	return nil
}
