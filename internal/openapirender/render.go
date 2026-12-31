// Package openapirender renders a Ptah schema as an OpenAPI 3.0 document whose
// components.schemas holds one Schema Object per table. The output is a minimal
// but valid OpenAPI document (empty paths) so it passes an OpenAPI linter and can
// be $ref'd or merged into a hand-authored spec.
package openapirender

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"

	yaml "go.yaml.in/yaml/v3"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/schemaexport"
)

const (
	openAPIVersion = "3.0.3"
	defaultTitle   = "Ptah Exported Schema"
	defaultVersion = "1.0.0"
)

var (
	openAPIComponentNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	openAPIComponentNameInvalid = regexp.MustCompile(`[^A-Za-z0-9._-]`)
)

// withheldOnly keeps the diagnostics whose column reached neither shape.
func withheldOnly(diagnostics []schemaexport.Diagnostic, emitted []schemamodel.Field) []schemaexport.Diagnostic {
	present := make(map[string]bool, len(emitted))
	for _, field := range emitted {
		present[field.Name] = true
	}
	kept := make([]schemaexport.Diagnostic, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		column := diagnostic.Path[strings.LastIndex(diagnostic.Path, ".")+1:]
		if present[column] {
			continue
		}
		kept = append(kept, diagnostic)
	}
	return kept
}

// mergeWriteOnly folds the write shape into the read shape, and reports which
// columns belong to only one of them.
//
// OpenAPI publishes one schema per table, so a column a caller may send but
// never receives has to appear in that schema marked writeOnly rather than be
// absent from it. The returned order keeps the read columns in their schema
// order and appends the write-only ones, so a document does not reshuffle when
// an exposure changes.
func mergeWriteOnly(read, write []schemamodel.Field) (all []schemamodel.Field, writeOnly, readOnly map[string]bool) {
	readNames := make(map[string]bool, len(read))
	for _, field := range read {
		readNames[field.Name] = true
	}
	writeNames := make(map[string]bool, len(write))
	for _, field := range write {
		writeNames[field.Name] = true
	}
	all = append([]schemamodel.Field(nil), read...)
	writeOnly = make(map[string]bool)
	readOnly = make(map[string]bool)
	for _, field := range write {
		if !readNames[field.Name] {
			all = append(all, field)
			writeOnly[field.Name] = true
		}
	}
	for _, field := range read {
		if !writeNames[field.Name] {
			readOnly[field.Name] = true
		}
	}
	return all, writeOnly, readOnly
}

// Options controls the OpenAPI export.
type Options struct {
	IncludeTables []string
	ExcludeTables []string
	// Title and Version populate the required info block. Both fall back to
	// sensible defaults when empty.
	Title   string
	Version string
	// FieldPolicy decides what an undeclared column means. The zero value is
	// the historical behavior: every column of an exported table is exported.
	FieldPolicy schemaexport.FieldPolicy
}

// Result is the rendered OpenAPI YAML plus any lossy-export diagnostics.
type Result struct {
	Data        []byte
	Diagnostics []schemaexport.Diagnostic
	// Contents counts the component schemas, their properties, and the enum
	// types the properties list the values of.
	Contents schemaexport.Contents
}

type tableSchemaResult struct {
	properties int
	// enums identifies the enum type of every property that has one. A type
	// with inline values has no name to share, so it counts per column.
	enums       []string
	schema      *schemaObject
	diagnostics []schemaexport.Diagnostic
}

// Render renders db as a deterministic OpenAPI 3.0 YAML document.
func Render(db *schemamodel.Database, opts Options) (Result, error) {
	if db == nil {
		return Result{}, fmt.Errorf("schema database is nil")
	}
	db = declaredenum.NameColumns(db)

	tables := schemaexport.SelectTables(db, schemaexport.Options{
		IncludeTables: opts.IncludeTables,
		ExcludeTables: opts.ExcludeTables,
	})
	if err := validateComponentNames(tables); err != nil {
		return Result{}, err
	}
	// Refused before anything is written, for the same reason a field
	// collision is: a table that shadows another drops it from the document,
	// and the document cannot record that it lost one.
	if err := schemaexport.ValidateTableAPINames(tables, schemaexport.TargetOpenAPI); err != nil {
		return Result{}, err
	}
	enums := schemaexport.EnumIndex(db)

	names, diagnostics := componentNames(tables)
	policy := opts.FieldPolicy
	if policy == "" {
		policy = schemaexport.FieldPolicyAll
	}
	schemas := newOrderedMap()
	contents := schemaexport.Contents{Tables: len(tables)}
	usedEnums := make(map[string]bool)
	for _, table := range tables {
		result, err := renderTableSchema(db, table, names[table.QualifiedName()], policy, enums)
		if err != nil {
			return Result{}, err
		}
		diagnostics = append(diagnostics, result.diagnostics...)
		contents.Fields += result.properties
		for _, enum := range result.enums {
			usedEnums[enum] = true
		}
		schemas.set(names[table.QualifiedName()], result.schema)
	}

	contents.Enums = len(usedEnums)

	doc := document{
		OpenAPI: openAPIVersion,
		Info: info{
			Title:   firstNonEmpty(opts.Title, defaultTitle),
			Version: firstNonEmpty(opts.Version, defaultVersion),
		},
		Servers:    []server{{URL: "/"}},
		Paths:      make(map[string]any),
		Components: components{Schemas: schemas},
	}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return Result{}, fmt.Errorf("encode OpenAPI document: %w", err)
	}
	if err := enc.Close(); err != nil {
		return Result{}, fmt.Errorf("finalize OpenAPI document: %w", err)
	}
	return Result{Data: buf.Bytes(), Diagnostics: diagnostics, Contents: contents}, nil
}

func validateComponentNames(tables []schemamodel.Table) error {
	for _, table := range tables {
		attribute, declared := "openapi_name", table.APINames.OpenAPI
		if declared == "" && table.APIName != "" {
			attribute, declared = "api_name", table.APIName
		}
		if declared != "" && !openAPIComponentNamePattern.MatchString(
			schemaexport.TableAPIName(table, schemaexport.TargetOpenAPI),
		) {
			return fmt.Errorf(
				"table %q declares %s %q, which is not a valid OpenAPI component name",
				table.Name,
				attribute,
				declared,
			)
		}
	}
	return nil
}

// componentNames gives every table its key under components.schemas, by
// qualified table name.
//
// A key takes only the characters OpenAPI allows. A declared name is refused
// before this point when it has any other, but a table name is not a contract
// the author wrote, so it is adjusted and the export says so. The adjusted keys
// are given last and step aside with a number, so a table whose name is a valid
// key never loses it to one whose name is not.
func componentNames(tables []schemamodel.Table) (map[string]string, []schemaexport.Diagnostic) {
	names := make(map[string]string, len(tables))
	taken := make(map[string]bool, len(tables))
	var adjusted []schemamodel.Table
	for _, table := range tables {
		name := schemaexport.TableAPIName(table, schemaexport.TargetOpenAPI)
		if !openAPIComponentNamePattern.MatchString(name) {
			adjusted = append(adjusted, table)
			continue
		}
		names[table.QualifiedName()] = name
		taken[name] = true
	}
	var diagnostics []schemaexport.Diagnostic
	for _, table := range adjusted {
		base := openAPIComponentNameInvalid.ReplaceAllString(table.Name, "_")
		name := base
		for number := 2; taken[name]; number++ {
			name = fmt.Sprintf("%s_%d", base, number)
		}
		names[table.QualifiedName()] = name
		taken[name] = true
		diagnostics = append(diagnostics, schemaexport.Diagnostic{
			Severity: schemaexport.SeverityWarning,
			Path:     "components.schemas." + name,
			Message: fmt.Sprintf("the name of table %q is not a valid OpenAPI component name, so its key is %q; "+
				"declare an openapi_name to choose the key", table.Name, name),
		})
	}
	return names, diagnostics
}

func renderTableSchema(
	db *schemamodel.Database,
	table schemamodel.Table,
	name string,
	policy schemaexport.FieldPolicy,
	enums map[string][]string,
) (tableSchemaResult, error) {
	// One schema per table carries both contract directions, so the read
	// shape decides membership and the write-only columns are added to it
	// below. OpenAPI 3.0 says a writeOnly property is still declared and
	// merely not returned, which is why this is a shape declaration rather
	// than a second document.
	fields, exposureDiagnostics, err := schemaexport.ExposedFields(
		db, table, schemaexport.ShapeRead, policy)
	if err != nil {
		return tableSchemaResult{}, err
	}
	writable, _, err := schemaexport.ExposedFields(db, table, schemaexport.ShapeWrite, policy)
	if err != nil {
		return tableSchemaResult{}, err
	}
	fields, writeOnly, readOnlyNames := mergeWriteOnly(fields, writable)
	// The shared model reports per shape, and this target publishes one
	// schema carrying both. A column the read shape withheld but the write
	// shape kept IS in the document, marked writeOnly, so reporting it as
	// omitted would describe something the reader can see is there.
	diagnostics := withheldOnly(exposureDiagnostics, fields)
	// Refused before anything is written: an alias that shadows another
	// column would drop it from the document, and the reader of the
	// document has nothing left to notice the loss with. It reads the
	// EXPORTED set, so two columns colliding on api_name where a policy
	// publishes only one of them is not a collision.
	if err := schemaexport.ValidateFieldAPINames(table, fields, schemaexport.TargetOpenAPI); err != nil {
		return tableSchemaResult{}, err
	}
	pk := schemaexport.PrimaryKeySet(table, fields)
	obj := &schemaObject{Type: "object", Description: table.Comment}
	properties := newOrderedMap()
	var required, enumTypes []string
	for _, field := range fields {
		// The API type is substituted once here, so the mapping, the array
		// detection and the enum lookup below all read one answer.
		projected := schemaexport.ProjectedField(field)
		if err := schemaexport.RefuseUnknownAPIType(
			table, field, schemaexport.TargetOpenAPI, enums,
			func(t string) bool { return mapOpenAPIType(t).Known },
		); err != nil {
			return tableSchemaResult{}, err
		}
		property, diag := columnSchema(name, projected, enums, pk)
		if diag != nil {
			diagnostics = append(diagnostics, *diag)
		}
		element, _ := schemaexport.ElementType(projected.Type)
		if len(property.Enum) > 0 || property.Items != nil && len(property.Items.Enum) > 0 {
			if _, named := enums[element]; !named {
				element = name + "." + field.Name
			}
			enumTypes = append(enumTypes, element)
		}
		// readOnly and writeOnly are OpenAPI's own words for the two
		// directions, so the shape is declared on the property rather than
		// by emitting a second schema. They are set on the property and
		// never on an items sub-schema, where the specification says they
		// mean nothing.
		property.ReadOnly = readOnlyNames[field.Name]
		property.WriteOnly = writeOnly[field.Name]
		apiName := schemaexport.FieldAPIName(field, schemaexport.TargetOpenAPI)
		properties.set(apiName, property)
		// The membership test inside stays on the COLUMN name: the primary
		// key is a property of the table, not of what the column is
		// published as.
		if !schemaexport.Nullable(field, pk) {
			required = append(required, apiName)
		}
	}
	obj.Required = required
	if properties.len() > 0 {
		obj.Properties = properties
	}
	return tableSchemaResult{
		properties:  properties.len(),
		enums:       enumTypes,
		schema:      obj,
		diagnostics: diagnostics,
	}, nil
}

// columnSchema builds the Schema Object for one column, resolving enums and
// mapping the SQL type. It returns a diagnostic when a type could not be
// resolved and was defaulted to string.
func columnSchema(component string, field schemamodel.Field, enums map[string][]string, pk map[string]bool) (*schemaObject, *schemaexport.Diagnostic) {
	nullable := schemaexport.Nullable(field, pk)

	// An array column maps to an array schema whose items are the element type.
	if element, isArray := schemaexport.ElementType(field.Type); isArray {
		elementField := field
		elementField.Type = element
		elementField.Nullable = false // the items schema carries its own (non-null) shape
		items, diag := columnSchema(component, elementField, enums, pk)
		return &schemaObject{
			Type:        "array",
			Items:       items,
			Description: field.Comment,
			Nullable:    nullable,
		}, diag
	}

	obj := &schemaObject{Description: field.Comment, Nullable: nullable}

	if values, ok := schemaexport.ResolveEnumValues(field, enums); ok {
		obj.Type = "string"
		obj.Enum = toAnySlice(values)
		// Under OpenAPI 3.0 `nullable: true` alone does not permit null against an
		// enum constraint, so null must be an explicit member.
		if nullable {
			obj.Enum = append(obj.Enum, nil)
		}
		return obj, nil
	}

	mapped := mapOpenAPIType(field.Type)
	obj.Type = mapped.Type
	obj.Format = mapped.Format
	obj.MaxLength = mapped.MaxLength
	obj.Minimum = mapped.Minimum
	if !mapped.Known {
		// The path is a coordinate INSIDE the document, so it spells the names
		// the document uses. A reader who resolves it against the output finds
		// the property; the source names would point at nothing there.
		return obj, &schemaexport.Diagnostic{
			Severity: schemaexport.SeverityWarning,
			Path: "components.schemas." + component +
				".properties." + schemaexport.FieldAPIName(field, schemaexport.TargetOpenAPI),
			Message: fmt.Sprintf("unknown column type %q mapped to string", field.Type),
		}
	}
	return obj, nil
}

func toAnySlice(values []string) []any {
	out := make([]any, len(values))
	for i, value := range values {
		out[i] = value
	}
	return out
}

func firstNonEmpty(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
