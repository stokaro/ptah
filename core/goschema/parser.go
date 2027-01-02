package goschema

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/annotation"
	"ptah.run/core/coverage"
	"ptah.run/core/goschema/internal/parseutils"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/annotationparse"
	"ptah.run/internal/constraintkind"
	"ptah.run/internal/dialectscope"
	"ptah.run/internal/grantsource"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/mysqlviewsecurity"
	"ptah.run/internal/objectowner"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/routinesetting"
	"ptah.run/internal/schemaattr"
	"ptah.run/internal/tableref"
	"ptah.run/internal/temporalkeys"
	"ptah.run/internal/viewcheck"
	"ptah.run/internal/viewoptions"
)

// annotationErrorContext locates one annotation in the source being parsed, so
// a diagnostic can name the file, line, and directive it came from.
type annotationErrorContext struct {
	file      string
	line      int
	directive string
	location  string
	// catalog is the directives the parse knows, the selected owners' among
	// them, against which the attributes are validated.
	catalog annotationmeta.Catalog
}

// validateAttributes rejects any key the directive does not recognize, and a
// boolean attribute whose value is neither true nor false. Platform-specific
// overrides are accepted only for directives whose schema IR retains them.
// This catches typos and unsupported overrides at parse time instead of
// silently dropping them and producing wrong SQL.
func validateAttributes(kv map[string]string, ctx annotationErrorContext) error {
	directive := strings.TrimPrefix(ctx.directive, "//")
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		// A retired attribute is checked before the unknown one, and sorted so
		// a directive carrying two of them names the same one every run. It is
		// still RECOGNIZED -- that is what put a bareword spelling in this map
		// at all -- so without this branch it would pass validation and be
		// dropped without a word (stokaro/ptah#1625).
		if reason, retired := ctx.catalog.RetiredAttribute(directive, k); retired {
			slog.Error("retired annotation attribute",
				"directive", ctx.directive,
				"attribute", k,
				"location", ctx.location,
			)
			return &ptaherr.ParseError{
				File:      ctx.file,
				Line:      ctx.line,
				Directive: directive,
				Attribute: k,
				Err:       ptaherr.ErrRetiredAttribute,
				Message:   fmt.Sprintf("%s on %s at %s: %s", k, ctx.directive, ctx.location, reason),
			}
		}
		if !ctx.catalog.AllowsAttribute(directive, k) {
			return unknownAttributeError(ctx, k)
		}
		if err := checkBooleanValue(kv, k, ctx); err != nil {
			return err
		}
	}
	if err := checkOneSpelling(kv, ctx); err != nil {
		return err
	}
	return checkDependencies(kv, ctx)
}

// checkOneSpelling refuses an attribute written under two of its spellings,
// such as createdb and create_db. A reader takes one spelling, or either of
// them, so the other is dropped or overrides it: read either way,
// createdb="false" create_db declares CREATEDB.
func checkOneSpelling(kv map[string]string, ctx annotationErrorContext) error {
	directive := strings.TrimPrefix(ctx.directive, "//")
	spelledAs := make(map[string]string, len(kv))
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		canonical := k
		if declared, ok := ctx.catalog.Attribute(directive, k); ok && declared.AliasFor != "" {
			canonical = declared.AliasFor
		}
		first, seen := spelledAs[canonical]
		if !seen {
			spelledAs[canonical] = k
			continue
		}
		slog.Error("annotation attribute written twice",
			"directive", ctx.directive,
			"attribute", canonical,
			"location", ctx.location,
		)
		return &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: directive,
			Attribute: k,
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("%q and %q on %s at %s spell one attribute; write one of them",
				first, k, ctx.directive, ctx.location),
		}
	}
	return nil
}

// checkBooleanValue refuses a boolean attribute written with a value other
// than exactly true or false. It is the one check of every boolean attribute
// of every directive, an owner's included, so a reader can compare the value
// with "true": without it TRUE, yes and an empty value read as false and
// declare the opposite of what their author wrote.
func checkBooleanValue(kv map[string]string, key string, ctx annotationErrorContext) error {
	directive := strings.TrimPrefix(ctx.directive, "//")
	declared, ok := ctx.catalog.Attribute(directive, key)
	if !ok || !declared.Boolean {
		return nil
	}
	if _, _, err := annotationparse.BoolAttribute(kv, key); err == nil {
		return nil
	}
	slog.Error("invalid boolean annotation attribute",
		"directive", ctx.directive,
		"attribute", key,
		"location", ctx.location,
	)
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: directive,
		Attribute: key,
		Err:       ptaherr.ErrInvalidAttributeValue,
		Message:   fmt.Sprintf("invalid %q value %q on %s at %s: %v", key, kv[key], ctx.directive, ctx.location, annotationparse.ErrNotBoolean),
	}
}

// unknownAttributeError refuses key, which directive does not declare.
func unknownAttributeError(ctx annotationErrorContext, k string) error {
	slog.Error("unknown annotation attribute",
		"directive", ctx.directive,
		"attribute", k,
		"location", ctx.location,
	)
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: strings.TrimPrefix(ctx.directive, "//"),
		Attribute: k,
		Err:       ptaherr.ErrUnknownAttribute,
		Message:   fmt.Sprintf("unknown annotation attribute %q on %s at %s", k, ctx.directive, ctx.location),
	}
}

// parseDialectScope resolves the `dialects=` attribute of a directive that
// declares a standalone schema object.
//
// It is one helper rather than one expression per directive because a scope
// that is read differently in one place is a scope that omits an object from a
// target its author named. A value naming no supported dialect is a parse
// error: the alternative reading -- "belongs to nothing" -- turns a typo into
// an object silently missing from every target, with every command still
// exiting 0.
func parseDialectScope(kv map[string]string, ctx annotationErrorContext) ([]string, error) {
	raw, ok := kv[dialectscope.Attribute]
	if !ok {
		return nil, nil
	}
	scope, err := dialectscope.Parse(raw)
	if err == nil {
		return scope, nil
	}
	slog.Error("invalid annotation dialect scope",
		"directive", ctx.directive,
		"attribute", dialectscope.Attribute,
		"location", ctx.location,
	)
	return nil, &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: strings.TrimPrefix(ctx.directive, "//"),
		Attribute: dialectscope.Attribute,
		Err:       ptaherr.ErrInvalidAttributeValue,
		Message: fmt.Sprintf(
			"invalid %q value %q on %s at %s: %s",
			dialectscope.Attribute, raw, ctx.directive, ctx.location, err.Error(),
		),
	}
}

// invalidAttributeValue refuses the value written for the attribute key of the
// directive ctx describes. problem names the value, and detail, unless it is
// empty, says after the position what is wrong with it.
func invalidAttributeValue(ctx annotationErrorContext, key, problem, detail string) *ptaherr.ParseError {
	message := fmt.Sprintf("%s on %s at %s", problem, ctx.directive, ctx.location)
	if detail != "" {
		message += ": " + detail
	}
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: strings.TrimPrefix(ctx.directive, "//"),
		Attribute: key,
		Err:       ptaherr.ErrInvalidAttributeValue,
		Message:   message,
	}
}

// integerAttribute reads the attribute key as an integer, and returns nil where
// the directive leaves it out or empty. White space alone is refused: it is a
// value the author wrote, and read as none it would drop what it declares, such
// as the identity of a column.
func integerAttribute(kv map[string]string, key string, ctx annotationErrorContext) (*int64, error) {
	if kv[key] == "" {
		return nil, nil //nolint:nilnil // nil pointer + nil error means "attribute absent"
	}
	value, err := strconv.ParseInt(strings.TrimSpace(kv[key]), 10, 64)
	if err != nil {
		return nil, invalidAttributeValue(ctx, key, fmt.Sprintf("invalid integer value %q for %q", kv[key], key), "")
	}
	return &value, nil
}

// identityOption reads an identity option as the integer the server takes, in
// the text form the model keeps.
func identityOption(kv map[string]string, key string, ctx annotationErrorContext) (string, error) {
	value, err := integerAttribute(kv, key, ctx)
	if err != nil || value == nil {
		return "", err
	}
	return strconv.FormatInt(*value, 10), nil
}

// columnList reads the comma-separated columns raw that the attribute key
// writes, and refuses an empty item: it names no column, and rendered it is an
// empty identifier. list is what the refusal calls the value.
func columnList(raw, key, list string, ctx annotationErrorContext) ([]string, error) {
	columns := strings.Split(raw, ",")
	for i, column := range columns {
		columns[i] = strings.TrimSpace(column)
		if columns[i] != "" {
			continue
		}
		return nil, invalidAttributeValue(ctx, key, fmt.Sprintf("invalid %s for %q", list, key),
			fmt.Sprintf("column %d is empty; expected non-empty comma-separated column names", i+1))
	}
	return columns, nil
}

func requireAttributes(kv map[string]string, ctx annotationErrorContext) error {
	if missing := ctx.catalog.MissingRequiredAttributes(ctx.directive, kv); len(missing) > 0 {
		return missingAttribute(ctx, missing[0])
	}
	return nil
}

func missingAttribute(ctx annotationErrorContext, key string) *ptaherr.ParseError {
	slog.Error("missing required annotation attribute",
		"directive", ctx.directive,
		"attribute", key,
		"location", ctx.location,
	)
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: strings.TrimPrefix(ctx.directive, "//"),
		Attribute: key,
		Err:       ptaherr.ErrMissingRequiredAttribute,
		Message:   fmt.Sprintf("missing required annotation attribute %q on %s at %s", key, ctx.directive, ctx.location),
	}
}

func (s *schemaParseState) parseFieldComment(
	comment *ast.Comment,
	field *ast.Field,
	structName string,
) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}

	// Validate the directive before its carrier so mistyped attributes receive
	// the same diagnostic on anonymous and named fields.
	location := structName
	if len(field.Names) > 0 {
		location = structName + "." + field.Names[0].Name
	}
	if err := validateAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:field", location),
	); err != nil {
		return err
	}
	if len(field.Names) == 0 {
		position := s.fset.Position(comment.Slash)
		return &ptaherr.ParseError{
			File: position.Filename, Line: position.Line, Column: position.Column,
			Directive: "ptah:schema:field", Err: ptaherr.ErrMisplacedDirective,
			Message: "//ptah:schema:field requires a named field",
		}
	}

	// The attributes owners add to the directive are read per file, since the
	// owner answers once the file's tables are known.
	if err := s.declareOwnerAttributes(comment, "ptah:schema:field", kv,
		annotation.Subject{Kind: annotation.SubjectColumn, Struct: structName, Name: kv["name"]}, location); err != nil {
		return err
	}
	s.recordSourceAnnotation(comment, "ptah:schema:field", structName, kv["name"], sourceHasColumnCheck(kv))

	ctx := s.annotationContext(comment, "//ptah:schema:field", location)
	identityStart, err := identityOption(kv, "identity_start", ctx)
	if err != nil {
		return err
	}
	identityIncrement, err := identityOption(kv, "identity_increment", ctx)
	if err != nil {
		return err
	}

	for _, name := range field.Names {
		enumRaw := kv["enum"]
		// enum= reads its list as values= on //ptah:schema:enum does, so one
		// list declares one enum wherever it is written: an empty item, such
		// as the one a doubled comma leaves, declares nothing. Kept, it would
		// declare the empty string, which a non-strict MySQL sql_mode also
		// stores for an invalid value.
		enum := splitCommaList(enumRaw)

		// Determine the field type - if it's ENUM with enum values, use the generated enum name
		fieldType := kv["type"]
		if len(enumRaw) > 0 && kv["type"] == "ENUM" {
			enumName := "enum_" + strings.ToLower(structName) + "_" + strings.ToLower(name.Name)
			s.enums = append(s.enums, schemamodel.Enum{
				Name:   enumName,
				Values: enum,
			})
			// Update the field type to use the generated enum name
			fieldType = enumName
		}

		identityGeneration := normalizeIdentityGeneration(kv["identity_generation"])
		if kv["identity_generation"] != "" && identityGeneration == "" {
			return &ptaherr.ParseError{
				File:      s.filename,
				Line:      s.annotationContext(comment, "//ptah:schema:field", location).line,
				Directive: "ptah:schema:field",
				Attribute: "identity_generation",
				Err:       ptaherr.ErrInvalidAttributeValue,
				Message:   fmt.Sprintf("invalid identity_generation %q on //ptah:schema:field at %s", kv["identity_generation"], location),
			}
		}
		if identityGeneration == "" && (identityStart != "" || identityIncrement != "" || kv["identity_options"] != "") {
			identityGeneration = "BY_DEFAULT"
		}
		_, defaultSet := kv["default"]
		s.schemaFields = append(s.schemaFields, schemamodel.Field{
			StructName:          structName,
			FieldName:           name.Name,
			Name:                kv["name"],
			APIName:             kv["api_name"],
			APINames:            targetNames(kv),
			APIType:             kv["api_type"],
			APIExpose:           kv["api_expose"],
			Type:                fieldType,
			Collate:             kv["collate"],
			Nullable:            kv["not_null"] != "true",
			Primary:             kv["primary"] == "true",
			AutoInc:             kv["auto_increment"] == "true" || identityGeneration != "",
			IdentityGeneration:  identityGeneration,
			IdentityStart:       identityStart,
			IdentityIncrement:   identityIncrement,
			IdentityOptions:     kv["identity_options"],
			Unique:              kv["unique"] == "true",
			UniqueExpr:          kv["unique_expr"],
			Default:             kv["default"],
			DefaultSet:          defaultSet,
			DefaultExpr:         kv["default_expr"],
			Foreign:             kv["foreign"],
			ForeignKeyName:      kv["foreign_key_name"],
			OnDelete:            kv["on_delete"],
			OnUpdate:            kv["on_update"],
			Enum:                enum,
			Check:               kv["check"],
			CheckName:           kv["check_name"],
			GeneratedExpression: kv["generated"],
			GeneratedKind:       generatedColumnKind(kv),
			Comment:             kv["comment"],
			Overrides:           parseutils.ParsePlatformSpecific(s.hostAttributes("ptah:schema:field", kv)),
		})
	}
	return nil
}

// generatedColumnKind is the generated kind a field declares: generated_kind,
// or STORED or VIRTUAL from stored. A generated_kind without generated is kept,
// and the render decides whether the target takes the kind without an
// expression, as ClickHouse takes EPHEMERAL; stored without generated is
// ignored.
func generatedColumnKind(kv map[string]string) string {
	if kind := strings.TrimSpace(kv["generated_kind"]); kind != "" {
		return strings.ToUpper(kind)
	}
	if strings.TrimSpace(kv["generated"]) == "" {
		return ""
	}
	switch kv["stored"] {
	case "true":
		return "STORED"
	case "false":
		return "VIRTUAL"
	default:
		return ""
	}
}

func (s *schemaParseState) parseEmbeddedComment(comment *ast.Comment, field *ast.Field, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:embedded", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	mode, hasMode := kv["mode"]
	if !hasMode {
		mode = "inline"
	}
	switch mode {
	case "inline", "json", "skip":
	case "relation":
		for _, key := range []string{"field", "ref"} {
			if strings.TrimSpace(kv[key]) == "" {
				err := missingAttribute(ctx, key)
				err.Column = s.fset.Position(comment.Slash).Column
				return err
			}
		}
	default:
		return &ptaherr.ParseError{
			File: ctx.file, Line: ctx.line, Column: s.fset.Position(comment.Slash).Column,
			Directive: "ptah:embedded", Attribute: "mode", Err: ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("invalid mode %q on //ptah:embedded; use inline, json, relation, or skip", mode),
		}
	}
	fieldType := field.Type
	if pointer, ok := fieldType.(*ast.StarExpr); ok {
		fieldType = pointer.X
	}
	var fieldTypeName string
	if name, ok := fieldType.(*ast.Ident); ok {
		fieldTypeName = name.Name
	}
	if mode == "inline" {
		position := s.fset.Position(comment.Slash)
		if fieldTypeName == "" {
			return inlineTypeError(position, types.ExprString(field.Type))
		}
		if s.inline != nil {
			s.inline.references = append(s.inline.references, inlineTypeReference{
				name: fieldTypeName, position: position, scope: s.packageScope,
			})
		}
	}

	goName := fieldTypeName
	if len(field.Names) > 0 {
		goName = field.Names[0].Name
	}
	s.embeddedFields = append(s.embeddedFields, schemamodel.EmbeddedField{
		FieldName:        goName,
		StructName:       structName,
		Mode:             kv["mode"],
		Prefix:           kv["prefix"],
		Name:             kv["name"],
		Type:             kv["type"],
		Nullable:         kv["nullable"] == "true",
		Field:            kv["field"],
		Ref:              kv["ref"],
		OnDelete:         kv["on_delete"],
		OnUpdate:         kv["on_update"],
		Comment:          kv["comment"],
		EmbeddedTypeName: fieldTypeName,
		Overrides:        parseutils.ParsePlatformSpecific(kv),
	})
	return nil
}

func (s *schemaParseState) parseIndexComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	if err := validateAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:index", structName),
	); err != nil {
		return err
	}

	// "columns=" is a legacy synonym for "fields=" (several integration
	// fixtures still spell it that way); prefer the modern name and fall
	// back to the legacy form so neither is silently dropped.
	fieldsKey := "fields"
	if kv[fieldsKey] == "" && kv["columns"] != "" {
		fieldsKey = "columns"
	}

	ctx := s.annotationContext(comment, "//ptah:schema:index", structName)
	var includeColumns []string
	if includeRaw, present := kv["include"]; present {
		if includeColumns, err = columnList(includeRaw, "include", "include list", ctx); err != nil {
			return err
		}
	}

	// Determine target table name - use 'table' attribute if specified, otherwise leave empty for later resolution
	tableName := kv["table"]
	if tableName == "" {
		s.recordSourceAnnotation(comment, "ptah:schema:index", structName, kv["name"], false)
	}

	// The attributes owners add to the directive, such as YDB's partitioning
	// and full-text options and the MySQL block-size hint, are read by their
	// owners into settings and options of the index.
	// An index of a type an owner reads in place of the frontend is the
	// owner's: no common index is built, and the owner reads the whole
	// declaration.
	if _, owned, err := s.annotations.IndexOwner(kv["type"]); err != nil {
		return ownerAttributeError(ctx, err)
	} else if owned {
		return s.declareOwnedIndex(comment, kv, structName, ctx)
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	fields, parts, err := indexkey.Annotation(kv[fieldsKey])
	if err != nil {
		return invalidAttributeValue(ctx, fieldsKey, fmt.Sprintf("invalid %q value %q", fieldsKey, kv[fieldsKey]), err.Error())
	}
	facets, err := s.annotations.DecodeAttributes("ptah:schema:index", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	options, err := s.annotations.DecodeParameters("ptah:schema:index", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	if err := s.declareOwnerAttributes(comment, "ptah:schema:index", kv,
		annotation.Subject{Kind: annotation.SubjectIndex, Struct: structName, Name: kv["name"], Table: tableName}, structName); err != nil {
		return err
	}
	s.schemaIndexes = append(s.schemaIndexes, schemamodel.Index{
		Facets:         facets,
		StructName:     structName,
		Name:           kv["name"],
		Fields:         fields,
		Parts:          parts,
		Unique:         kv["unique"] == "true",
		Comment:        kv["comment"],
		Overrides:      parseutils.ParsePlatformProperties(s.hostAttributes("ptah:schema:index", kv)),
		Invisible:      kv["invisible"] == "true",
		Type:           kv["type"],                                  // PG: GIN/GIST/BTREE/HASH; the ClickHouse owner consumes it as the skipping-index type
		Condition:      firstNonEmpty(kv["where"], kv["condition"]), // PG/SQLite partial and SQL Server filtered indexes: WHERE clause
		Operator:       kv["ops"],                                   // PG only: operator class (gin_trgm_ops, etc.)
		IncludeColumns: includeColumns,
		NullsDistinct:  optionalBool(kv, "nulls_distinct"),
		TableName:      tableName, // Target table name
		StorageParams:  options,
		Unstated:       schemamodel.UnstatedIndexClauses(),
	})
	return nil
}

// declareOwnedIndex hands an index declaration whose type an owner reads in
// place of the frontend to that owner, with every attribute it writes and the
// index as its subject. The facets the owner returns attach to the table once
// the file is read. The owner names the index by its name, so the
// declaration needs one.
func (s *schemaParseState) declareOwnedIndex(comment *ast.Comment, kv map[string]string, structName string, ctx annotationErrorContext) error {
	if kv["name"] == "" {
		return &ptaherr.ParseError{File: ctx.file, Line: ctx.line, Directive: "ptah:schema:index", Attribute: "name", Err: ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("//ptah:schema:index at %s of type %q needs a name attribute: its owner reads the index by its name", structName, kv["type"])}
	}
	declaration := annotation.Declaration{Directive: "ptah:schema:index", Attributes: kv, Struct: structName, Line: ctx.line, File: ctx.file,
		Subject: annotation.Subject{Kind: annotation.SubjectIndex, Struct: structName, Name: kv["name"], Table: kv["table"]}}
	declaration.Start, declaration.End, declaration.FileSize = s.commentSpan(comment)
	contributions, err := s.owners.DecodeIndex(declaration)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	if len(contributions) == 0 {
		return nil
	}
	return s.contribute(declaration, contributions)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (s *schemaParseState) parseConstraintComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:constraint", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	var columns []string
	if kv["columns"] != "" {
		if columns, err = columnList(kv["columns"], "columns", "column list", ctx); err != nil {
			return err
		}
	}
	// The attributes owners add to the directive, such as the MySQL
	// block-size hint of a primary key, are read by their owners into
	// settings of the constraint.
	facets, err := s.annotations.DecodeAttributes("ptah:schema:constraint", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	constraint := parseConstraintComment(kv, structName, columns)
	if constraint.Table == "" {
		s.recordSourceAnnotation(comment, "ptah:schema:constraint", structName, constraint.Name, false)
	}
	if schemaext.IsAssumptionConstraint(constraint.Type) {
		if err := declaredAssumption(constraint); err != nil {
			return ownerAttributeError(ctx, err)
		}
	} else if !constraintkind.Valid(constraint.Type) {
		return ownerAttributeError(ctx,
			fmt.Errorf("%w: constraint %q has unsupported common kind %q", ptaherr.ErrUnsupportedFeature, constraint.Name, constraint.Type))
	}
	constraint.Facets = facets
	constraint.NullsDistinct = optionalBool(kv, "nulls_distinct")
	// WITHOUT OVERLAPS qualifies the last column of a PRIMARY KEY or UNIQUE,
	// and PERIOD the last columns of a FOREIGN KEY.
	constraint.WithoutOverlaps = kv["without_overlaps"] == "true"
	constraint.Period = kv["period"] == "true"
	if err := temporalkeys.CheckConstraint(constraint); err != nil {
		return ownerAttributeError(ctx, err)
	}
	s.schemaConstraints = append(s.schemaConstraints, constraint)
	return nil
}

// declaredAssumption refuses an ASSUME constraint without a name or a check,
// and one that states an attribute the constraint does not have.
func declaredAssumption(constraint schemamodel.Constraint) error {
	if err := (schemaext.TableAssumption{Name: constraint.Name, Expression: constraint.CheckExpression}).Validate(); err != nil {
		return err
	}
	if constraint.Comment != "" || constraint.UsingMethod != "" || len(constraint.Columns)+len(constraint.IncludeColumns) > 0 {
		return fmt.Errorf("%w: ASSUME constraint %q takes a name, a table and a check alone", ptaherr.ErrUnsupportedFeature, constraint.Name)
	}
	return nil
}

func parseConstraintComment(kv map[string]string, structName string, columns []string) schemamodel.Constraint {
	foreignColumns := splitCommaList(kv["foreign_columns"])
	if len(foreignColumns) == 0 && kv["foreign_column"] != "" {
		foreignColumns = []string{kv["foreign_column"]}
	}

	// Determine target table name - use 'table' attribute if specified, otherwise leave empty for later resolution
	tableName := kv["table"]

	return schemamodel.Constraint{
		StructName: structName,
		Name:       kv["name"],
		Type:       strings.ToUpper(strings.TrimSpace(kv["type"])),
		Table:      tableName,

		UsingMethod: kv["using"], // Primary-key index method.

		// CHECK constraint specific fields
		CheckExpression: kv["check"], // Check expression

		// UNIQUE/PRIMARY KEY constraint specific fields
		Columns:        columns, // Column names
		IncludeColumns: splitCommaList(kv["include"]),

		// FOREIGN KEY constraint specific fields
		ForeignTable:   kv["foreign_table"],  // Referenced table
		ForeignColumn:  kv["foreign_column"], // Referenced column
		ForeignColumns: foreignColumns,
		OnDelete:       kv["on_delete"], // ON DELETE action
		OnUpdate:       kv["on_update"], // ON UPDATE action

		Comment: kv["comment"], // Constraint comment
	}
}

// normalizeIdentityGeneration folds the identity_generation attribute to the
// two spellings the model records, and to the empty string for anything else.
func normalizeIdentityGeneration(value string) string {
	switch strings.ToUpper(strings.ReplaceAll(value, " ", "_")) {
	case "ALWAYS":
		return "ALWAYS"
	case "BY_DEFAULT":
		return "BY_DEFAULT"
	default:
		return ""
	}
}

// optionalBool reads a boolean attribute whose absence leaves the engine's
// default, as nulls_distinct does. validateAttributes has refused every value
// other than true and false.
func optionalBool(kv map[string]string, name string) *bool {
	written, present := kv[name]
	if !present {
		return nil
	}
	return new(written == "true")
}

// extensionDirective is the frontend's extension directive, which a selected
// extension owner reads by its target scope.
const extensionDirective = "ptah:schema:extension"

// refuseUnhostedScope refuses a scope that names a target no selected owner
// reads declarations of directive for, naming the targets one does. It
// refuses nothing when no selected owner reads the directive at all: the
// parse then reads no declaration of it, as it reads no directive of an owner
// it did not select.
func (s *schemaParseState) refuseUnhostedScope(directive string, scope []string) error {
	if len(scope) == 0 || !slices.Contains(s.annotations.TargetScopedDirectives(), directive) {
		return nil
	}
	var hosts, unhosted []string
	for _, spelling := range platform.DialectSpellings() {
		if platform.NormalizeDialect(spelling) != spelling {
			continue
		}
		if _, owned, err := s.annotations.TargetOwner(directive, []string{spelling}); err == nil && owned {
			hosts = append(hosts, spelling)
		}
	}
	for _, target := range scope {
		if !slices.Contains(hosts, platform.NormalizeDialect(target)) {
			unhosted = append(unhosted, target)
		}
	}
	if len(unhosted) == 0 {
		return nil
	}
	slices.Sort(hosts)
	return fmt.Errorf("%w: the scope names %s, which cannot host an %s; scope the declaration to %s, "+
		"or leave %s out to declare it for every target",
		ptaherr.ErrInvalidAttributeValue, strings.Join(unhosted, ","), strings.TrimPrefix(directive, "ptah:schema:"),
		strings.Join(hosts, ","), dialectscope.Attribute)
}

func (s *schemaParseState) parseExtensionComment(comment *ast.Comment) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:extension", kv["name"])
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	// An extension a selected owner reads is the owner's: one without a
	// scope, or scoped to the targets the owner reads. A declaration without
	// a scope reaches every target, and a target that cannot host an
	// extension skips it with a note, or refuses it where skipping would let
	// an apply succeed without it: a tree shared by several targets may
	// declare an extension only some of them host. A scope is different. It
	// is the author naming the targets, and one that names a target no owner
	// reads an extension for asks for an extension where none can exist, so
	// it is refused here rather than skipped there.
	if err := s.refuseUnhostedScope(extensionDirective, scope); err != nil {
		return s.targetScopeError(ctx, dialectscope.Attribute, err)
	}
	_, owned, err := s.annotations.TargetOwner(extensionDirective, scope)
	if err != nil {
		return s.targetScopeError(ctx, dialectscope.Attribute, err)
	}
	if !owned {
		// No selected owner reads extensions, so the parse claims nothing
		// about them, as it claims nothing about the directives of an owner
		// it did not select. Every scope an owner could refuse was refused
		// above, so this is a parse without the extension owner.
		return nil
	}
	// The extension is the declaration's subject wherever it is written, so a
	// refusal names it there.
	return s.handToOwner(extensionDirective, kv, kv["name"], scope, ctx)
}

// parseNotDescribedComment records an object family, or one object in it, that
// this description declines to describe.
//
// A Go schema is not a serialized document, so it carries no leading comment
// header for the `ptah:not-described` directive that an HCL or SQL description
// uses. This is the same statement in the grammar Go annotations already have.
// Common families use [coverage.Set]. Standalone YDB limits use their owners'
// feature coverage so they cannot recreate a shared dialect model.
//
// `kind` is required and names a common coverage kind or an owned YDB family;
// an unknown one is refused rather than ignored, because ignoring it turns the
// absence it was protecting into a removal. `name` is optional: without it the
// whole family is declined, which is what a bare directive means in the
// serialized grammar too.
//
// Omitted provenance is [coverage.Declared]. Explicit reason and provenance
// preserve the evidence of an exported source, including unknown provenance.
func (s *schemaParseState) parseNotDescribedComment(comment *ast.Comment) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:notdescribed", kv["kind"])
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	limit := coverage.Object{Kind: coverage.Kind(kv["kind"]), Name: kv["name"], Provenance: coverage.Declared}
	if reason, present := kv["reason"]; present {
		limit.Reason = coverage.Reason(reason)
		if !limit.Reason.Valid() {
			return invalidAttributeValue(ctx, "reason", fmt.Sprintf("invalid not-described reason %q", reason), "")
		}
	}
	if provenance, present := kv["provenance"]; present {
		limit.Provenance = coverage.Provenance(provenance)
		if !limit.Provenance.Valid() {
			return invalidAttributeValue(ctx, "provenance", fmt.Sprintf("invalid not-described provenance %q", provenance), "")
		}
	}
	if _, owned := s.annotations.LimitOwner(kv["kind"]); owned {
		s.limits = append(s.limits, limit)
		return nil
	}
	kind, err := s.annotations.CoverageVocabulary().ParseKind(kv["kind"])
	if err != nil {
		return invalidAttributeValue(ctx, "kind", err.Error(), "")
	}

	limit.Kind = kind
	s.notDescribed = append(s.notDescribed, limit)
	return nil
}

func (s *schemaParseState) parseSchemaComment(comment *ast.Comment) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	if err := validateAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:schema", kv["name"]),
	); err != nil {
		return err
	}
	if err := requireAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:schema", kv["name"]),
	); err != nil {
		return err
	}

	// The name of this directive names a schema, so [schemaattr.Read]
	// has read it as it reads a schema attribute.
	s.schemas = append(s.schemas, schemamodel.Schema{
		Name:    kv["name"],
		Comment: kv["comment"],
		Engine:  kv["engine"],
	})
	return nil
}

func (s *schemaParseState) parseTableComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	schemaName, tableName, err := annotation.QualifiedName(kv["schema"], kv["name"])
	if err != nil {
		return ownerAttributeError(s.annotationContext(comment, "//ptah:schema:table", structName), err)
	}
	if err := validateAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:table", structName),
	); err != nil {
		return err
	}
	// The attributes owners add to the directive, such as a YDB table's
	// partitioning, are read by their owners into settings of the table, and
	// those of its primary key, such as the MySQL block-size hint, into
	// settings of the key.
	ctx := s.annotationContext(comment, "//ptah:schema:table", structName)
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	facets, err := s.annotations.DecodeAttributes("ptah:schema:table", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	keyFacets, err := s.annotations.DecodePrimaryKeyAttributes("ptah:schema:table", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	if err := s.declareOwnerAttributes(comment, "ptah:schema:table", kv,
		annotation.Subject{Kind: annotation.SubjectTable, Struct: structName}, structName); err != nil {
		return err
	}
	primaryKey := splitCSVAttribute(kv["primary_key"])
	checks, err := splitTableChecks(kv["checks"])
	if err != nil {
		return &ptaherr.ParseError{
			File: ctx.file, Line: ctx.line, Column: s.fset.Position(comment.Slash).Column,
			Directive: "ptah:schema:table", Attribute: "checks", Err: ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("invalid checks on //ptah:schema:table for %s: %v", structName, err),
		}
	}
	if !keyFacets.IsZero() && len(primaryKey) == 0 {
		// A setting of the key needs the key written where it can hang:
		// a field's `primary` renders as a column's PRIMARY KEY, which has
		// no place for one.
		return ownerAttributeError(ctx, errors.New("a setting of the primary key needs the key declared with primary_key"))
	}
	declared := schemamodel.Table{
		StructName:        structName,
		Name:              tableName,
		APIName:           kv["api_name"],
		APINames:          targetNames(kv),
		Schema:            schemaName,
		Engine:            kv["engine"],
		Collate:           kv["collate"],
		Comment:           kv["comment"],
		PrimaryKey:        primaryKey,
		PrimaryKeyComment: kv["primary_key_comment"],
		PrimaryKeyFacets:  keyFacets,
		Checks:            checks,
		DependsOn:         splitDependsOn(kv["depends_on"]),
		CustomSQL:         kv["custom"],
		Facets:            facets,
		Overrides:         parseutils.ParsePlatformSpecific(s.hostAttributes("ptah:schema:table", kv)),
	}
	declared.PrimaryKeyWithoutOverlaps = kv["primary_key_without_overlaps"] == "true"
	if err := temporalkeys.CheckPrimaryKey(declared); err != nil {
		return ownerAttributeError(ctx, err)
	}
	s.recordSourceAnnotation(comment, "ptah:schema:table", structName, tableName, false)
	s.tableDirectives = append(s.tableDirectives, declared)
	return nil
}

func splitCSVAttribute(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			values = append(values, part)
		}
	}
	return values
}

type schemaParseState struct {
	inline       *inlineTypes
	packageScope packageScope
	// annotations are the owners the caller selected, and catalog and kv
	// read their directives beside the frontend's own.
	annotations annotation.Set
	// owners reads this file's owner declarations, and limits are the
	// not-described declarations an owner reads rather than the frontend.
	owners            *annotation.Reader
	limits            []coverage.Object
	catalog           annotationmeta.Catalog
	kv                annotationparse.KeyValueParser
	featureObjects    schemaext.Objects
	featureCoverage   schemaext.Coverage
	filename          string
	fset              *token.FileSet
	enums             []schemamodel.Enum
	embeddedFields    []schemamodel.EmbeddedField
	schemaFields      []schemamodel.Field
	schemaIndexes     []schemamodel.Index
	schemaConstraints []schemamodel.Constraint
	tableDirectives   []schemamodel.Table
	functions         []schemamodel.Function
	sequences         []schemamodel.Sequence
	views             []schemamodel.View
	materializedViews []schemamodel.MaterializedView
	triggers          []schemamodel.Trigger
	rlsPolicies       []rlsPolicyDeclaration
	rlsEnabledTables  []rlsSwitchDeclaration
	pendingFacets     []pendingFacet
	roles             []schemamodel.Role
	grants            []schemamodel.Grant
	revokedGrants     []schemamodel.Grant
	managedData       []schemamodel.ManagedData
	schemas           []schemamodel.Schema
	notDescribed      []coverage.Object
}

type structDeclaration struct {
	name       string
	doc        *ast.CommentGroup
	structType *ast.StructType
}

type schemaCommentTarget struct {
	structName string
	field      *ast.Field
	// group is the comment group the comment is in, which a directive that
	// describes a column or an index reads its subject from.
	group *ast.CommentGroup
}

func newSchemaParseState(filename string, fset *token.FileSet, selection parseSelection) *schemaParseState {
	return &schemaParseState{
		annotations: selection.annotations,
		owners:      selection.annotations.Reader(),
		catalog:     selection.catalog,
		kv:          annotationparse.NewKeyValueParser(selection.catalog),
		filename:    filename,
		fset:        fset,
	}
}

func (s *schemaParseState) annotationContext(
	comment *ast.Comment,
	directive,
	location string,
) annotationErrorContext {
	ctx := annotationErrorContext{
		file:      s.filename,
		directive: directive,
		location:  location,
		catalog:   s.catalog,
	}
	if s.fset != nil && comment != nil {
		ctx.line = s.fset.Position(comment.Slash).Line
	}
	return ctx
}

// attributes splits comment into its attributes. A bare word naming an
// attribute that takes a value is refused here, where the word is still
// visible: in the map it would be either missing or a value nobody wrote.
//
// Each value that names a schema is read here, so every directive reads it
// the same way, and the annotation cleanup reads the tag it removes with the
// same function; see [schemaattr.Read].
func (s *schemaParseState) attributes(comment *ast.Comment) (map[string]string, error) {
	kv, err := s.kv.ParseKeyValueComment(comment.Text)
	var invalid *annotationparse.AttributeError
	if !errors.As(err, &invalid) {
		directive, _ := s.catalog.MatchCommentDirective(comment.Text)
		if spacedErr := schemaattr.Read(directive.Name, kv); spacedErr != nil {
			return nil, s.spacedSchemaError(comment, spacedErr)
		}
		return kv, err
	}
	ctx := s.annotationContext(comment, "//"+invalid.Directive, "")
	slog.Error("invalid annotation attribute",
		"directive", ctx.directive,
		"attribute", invalid.Attribute,
		"file", ctx.file,
		"line", ctx.line,
	)
	return nil, &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: invalid.Directive,
		Attribute: invalid.Attribute,
		Err:       ptaherr.ErrInvalidAttributeValue,
		Message:   fmt.Sprintf("%s at %s:%d", invalid.Error(), ctx.file, ctx.line),
	}
}

// spacedSchemaError is the parse error of comment for err, a refusal of
// [schemaattr.Read].
func (s *schemaParseState) spacedSchemaError(comment *ast.Comment, err error) error {
	directive, _ := s.catalog.MatchCommentDirective(comment.Text)
	ctx := s.annotationContext(comment, "//"+directive.Name, "")
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: directive.Name,
		Err:       fmt.Errorf("%w: %w", ptaherr.ErrInvalidAttributeValue, err),
		Message:   fmt.Sprintf("%s at %s:%d", err, ctx.file, ctx.line),
	}
}

func (s *schemaParseState) parseStructComment(comment *ast.Comment, target schemaCommentTarget) error {
	return s.parseAttachedComment(comment, annotationmeta.ScopeStruct, target)
}

func (s *schemaParseState) parseStructFieldComment(comment *ast.Comment, target schemaCommentTarget) error {
	return s.parseAttachedComment(comment, annotationmeta.ScopeField, target)
}

func (s *schemaParseState) parseAttachedComment(
	comment *ast.Comment,
	scope annotationmeta.Scope,
	target schemaCommentTarget,
) error {
	directive, ok := s.catalog.MatchCommentDirective(comment.Text)
	if !ok {
		return s.refuseUnknownDirective(comment, target)
	}
	if !annotationmeta.AllowsScope(directive, scope) {
		return s.refuseMisplacedDirective(comment, directive, scope, target)
	}
	if handled, err := s.parsePlacementDirective(comment, directive.Name, target); handled || err != nil {
		return err
	}
	if _, owned := s.annotations.Owner(directive.Name); owned {
		return s.parseOwnerDirective(comment, directive, target)
	}
	return s.parseSharedDirective(comment, directive.Name, target)
}

// refuseUnknownDirective refuses a `//ptah:` comment that names no directive
// the parse knows: not one of the frontend's own, and not one a selected
// owner declares. Read as documentation, a misspelled directive declares
// nothing -- `//ptah:schema:column` leaves a table without its column,
// `//ptah:schema:tabel` leaves out the table -- and the render that follows
// succeeds. A comment that is not written as a directive is documentation and
// is left alone.
//
// Only an [annotation.Set.Exhaustive] selection refuses: a caller that selects
// some owners reads the directives of the others as documentation.
func (s *schemaParseState) refuseUnknownDirective(comment *ast.Comment, target schemaCommentTarget) error {
	location := target.structName
	if target.field != nil && len(target.field.Names) > 0 {
		location += "." + target.field.Names[0].Name
	}
	return s.unknownDirectiveRefusal(comment, location, "on "+location)
}

// refuseUnknownFileDirective is [schemaParseState.refuseUnknownDirective] for
// a comment no struct and no field owns. A known directive there is refused
// as detached ([schemaParseState.refuseDetachedDirective]); an unknown one is
// refused as unknown, as on a field, since read nowhere it declares nothing:
// `//ptah:schema:indx` below a struct leaves the table without its index, and
// the render that follows succeeds.
func (s *schemaParseState) refuseUnknownFileDirective(f *ast.File, comment *ast.Comment) error {
	place := "in a comment outside any struct"
	if name, inside := enclosingStruct(f, comment.Pos()); inside {
		place = fmt.Sprintf("in a comment inside struct %s that no field owns", name)
	}
	return s.unknownDirectiveRefusal(comment, "", place)
}

// unknownDirectiveRefusal is the refusal of comment when it is written as a
// `//ptah:` directive and names none the parse knows, under an
// [annotation.Set.Exhaustive] selection, and nil otherwise. location names
// the struct or field that owns the comment, empty for one nobody owns, and
// place says where the comment is.
func (s *schemaParseState) unknownDirectiveRefusal(comment *ast.Comment, location, place string) error {
	name, written := annotationmeta.CommentDirectiveName(comment.Text)
	if !written || !s.annotations.IsExhaustive() {
		return nil
	}
	ctx := s.annotationContext(comment, "//"+name, location)
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: name,
		Err:       ptaherr.ErrUnknownDirective,
		Message: fmt.Sprintf("unknown annotation directive %q %s at %s:%d: neither Ptah nor a selected provider declares it",
			"//"+name, place, ctx.file, ctx.line),
	}
}

func (s *schemaParseState) parsePlacementDirective(
	comment *ast.Comment,
	directive string,
	target schemaCommentTarget,
) (bool, error) {
	switch directive {
	case "ptah:schema:field":
		return true, s.parseFieldComment(comment, target.field, target.structName)
	case "ptah:embedded":
		return true, s.parseEmbeddedComment(comment, target.field, target.structName)
	case "ptah:schema:index":
		return true, s.parseIndexComment(comment, target.structName)
	case "ptah:schema:table":
		return true, s.parseTableComment(comment, target.structName)
	case "ptah:schema:schema":
		return true, s.parseSchemaComment(comment)
	default:
		return false, nil
	}
}

// sharedDirectiveParser reads one schema directive. Every parser takes the
// struct the comment was attached to, and the two that have no use for it are
// adapted by [ignoringStruct] rather than given a signature of their own.
type sharedDirectiveParser func(*schemaParseState, *ast.Comment, string) error

// sharedDirectiveParsers is the directive dispatch every schema comment target
// shares: a struct's doc comment and a field's carry the same set.
//
// It is a table rather than a run of switch arms because the switch reached
// twenty-one of them, all identical in shape. A table says which directive
// belongs to which parser and nothing else, and a new object family adds one
// line instead of pushing the function past the complexity gate.
var sharedDirectiveParsers = map[string]sharedDirectiveParser{
	"ptah:schema:constraint":   (*schemaParseState).parseConstraintComment,
	"ptah:schema:enum":         ignoringStruct((*schemaParseState).parseEnumComment),
	"ptah:schema:extension":    ignoringStruct((*schemaParseState).parseExtensionComment),
	"ptah:schema:function":     (*schemaParseState).parseFunctionComment,
	"ptah:schema:procedure":    (*schemaParseState).parseProcedureComment,
	"ptah:schema:sequence":     (*schemaParseState).parseSequenceComment,
	"ptah:schema:domain":       (*schemaParseState).parseDomainComment,
	"ptah:schema:composite":    (*schemaParseState).parseCompositeComment,
	"ptah:schema:view":         (*schemaParseState).parseViewComment,
	"ptah:schema:matview":      (*schemaParseState).parseMaterializedViewComment,
	"ptah:schema:trigger":      (*schemaParseState).parseTriggerComment,
	"ptah:schema:rls:policy":   (*schemaParseState).parseRLSPolicyComment,
	"ptah:schema:rls:enable":   (*schemaParseState).parseRLSEnableComment,
	"ptah:schema:role":         (*schemaParseState).parseRoleComment,
	"ptah:schema:grant":        (*schemaParseState).parseGrantComment,
	"ptah:schema:revoke":       (*schemaParseState).parseRevokeComment,
	"ptah:schema:data":         (*schemaParseState).parseManagedDataComment,
	"ptah:schema:notdescribed": ignoringStruct((*schemaParseState).parseNotDescribedComment),
}

// ignoringStruct adapts a parser that does not need the owning struct's name.
func ignoringStruct(
	parse func(*schemaParseState, *ast.Comment) error,
) sharedDirectiveParser {
	return func(s *schemaParseState, comment *ast.Comment, _ string) error {
		return parse(s, comment)
	}
}

func (s *schemaParseState) parseSharedDirective(
	comment *ast.Comment,
	directive string,
	target schemaCommentTarget,
) error {
	parse, known := sharedDirectiveParsers[directive]
	if !known {
		return nil
	}
	return parse(s, comment, target.structName)
}

// refuseMisplacedDirective refuses a directive written at a scope it does not
// take, naming where it belongs. Read nowhere, it declares nothing:
// `//ptah:schema:field` in a struct's doc comment adds no column, and
// `//ptah:schema:table` on a field adds no table, while the render that
// follows succeeds.
func (s *schemaParseState) refuseMisplacedDirective(
	comment *ast.Comment,
	directive annotationmeta.Directive,
	scope annotationmeta.Scope,
	target schemaCommentTarget,
) error {
	location := target.structName
	if target.field != nil && len(target.field.Names) > 0 {
		location += "." + target.field.Names[0].Name
	}
	ctx := s.annotationContext(comment, "//"+directive.Name, location)
	belongs := make([]string, 0, len(directive.Scopes))
	for _, allowed := range directive.Scopes {
		belongs = append(belongs, scopePlace(allowed))
	}
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: directive.Name,
		Err:       ptaherr.ErrMisplacedDirective,
		Message: fmt.Sprintf("annotation directive %q on %s at %s:%d is not read %s; write it %s",
			"//"+directive.Name, location, ctx.file, ctx.line, scopePlace(scope), strings.Join(belongs, " or ")),
	}
}

// scopePlace names where a comment of scope sits, for a refusal.
func scopePlace(scope annotationmeta.Scope) string {
	switch scope {
	case annotationmeta.ScopeField:
		return "on a struct field"
	case annotationmeta.ScopeStruct:
		return "in a struct's doc comment"
	default:
		return "in a comment of its own at file level"
	}
}

func (s *schemaParseState) parseEnumComment(comment *ast.Comment) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	if err := validateAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:enum", kv["name"]),
	); err != nil {
		return err
	}
	if err := requireAttributes(
		kv,
		s.annotationContext(comment, "//ptah:schema:enum", kv["name"]),
	); err != nil {
		return err
	}

	s.enums = append(s.enums, schemamodel.Enum{
		Name:    kv["name"],
		Values:  splitCommaList(kv["values"]),
		Comment: kv["comment"],
	})
	return nil
}

func (s *schemaParseState) processStructComments(structDecl structDeclaration) error {
	if structDecl.doc == nil {
		return nil
	}

	target := schemaCommentTarget{structName: structDecl.name, group: structDecl.doc}
	for _, comment := range structDecl.doc.List {
		if err := s.parseStructComment(comment, target); err != nil {
			return err
		}
	}
	return nil
}

func (s *schemaParseState) processFieldComments(structDecl structDeclaration) error {
	for _, field := range structDecl.structType.Fields.List {
		if field.Doc == nil {
			continue
		}
		target := schemaCommentTarget{
			structName: structDecl.name,
			field:      field,
			group:      field.Doc,
		}
		for _, comment := range field.Doc.List {
			if err := s.parseStructFieldComment(comment, target); err != nil {
				return err
			}
		}
	}
	return nil
}

// ParseFile parses one annotated Go file and returns the schema it declares.
//
// It is the single-file member of the parse family: [ParseSource] takes the
// same file as bytes a caller already holds, and [ParseDir], [ParseDirs] and
// [ParseFS] walk a tree. A file naming another file's struct declares a schema
// that is incomplete on purpose -- the join is by struct name -- so a caller
// reading one file of a package gets that package's fields and no others.
//
// annotations selects the feature owners whose directives the parse reads,
// usually the set of the runtime the caller renders and compares with. With a
// set that is [annotation.Set.Exhaustive], as a runtime's is, a //ptah:
// directive that neither the frontend nor a selected owner declares is
// refused with [ptaherr.ErrUnknownDirective], naming the directive and its
// line. With any other set such a directive is read as documentation, as a
// directive of an owner the caller did not select is, so a caller that wants
// the frontend's own directives only passes [annotation.None]. The zero set is
// refused with [annotation.ErrUnselected].
//
// A file that does not parse as Go returns a [ptaherr.ParseError] naming it.
func ParseFile(annotations annotation.Set, filename string) (schemamodel.Database, error) {
	selection, err := selectAnnotations(annotations)
	if err != nil {
		return schemamodel.Database{}, err
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, nil, parser.ParseComments)
	if err != nil {
		slog.Error("Failed to parse file", "error", err)
		return schemamodel.Database{}, &ptaherr.ParseError{
			File:    filename,
			Err:     err,
			Message: fmt.Sprintf("parse Go file %q: %v", filename, err),
		}
	}

	return parseFileAST(filename, fset, f, selection)
}

// ParseSource parses Go source a caller already holds and returns the schema
// it declares. It is [ParseFile] for in-memory source: source can be a
// string, []byte, or io.Reader, and filename is not opened -- it names the
// source in diagnostics and in the File field of a returned
// [ptaherr.ParseError], and its directory becomes the relative
// [schemamodel.ManagedData.SourceDir] of any managed-data annotation the
// source declares.
//
// The result is un-finalized exactly as ParseFile's is -- embedded fields not
// expanded, nothing deduplicated: one file is not a schema. Run it through
// [schemamodel.Merge] or [schemamodel.Finalize] before handing it to a
// renderer or a diff. Source that does not parse as Go, and an annotation the
// parser refuses -- an unknown, retired, or missing required attribute, or an
// invalid value -- both return a [ptaherr.ParseError]; errors.Is against the
// ptaherr sentinels tells the refusals apart. annotations selects the feature
// owners whose directives the parse reads, as it does for ParseFile.
func ParseSource(annotations annotation.Set, filename string, source any) (schemamodel.Database, error) {
	selection, err := selectAnnotations(annotations)
	if err != nil {
		return schemamodel.Database{}, err
	}
	return parseSource(filename, source, selection)
}

func parseSource(filename string, source any, selection parseSelection) (schemamodel.Database, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, source, parser.ParseComments)
	if err != nil {
		slog.Error("Failed to parse file", "error", err)
		return schemamodel.Database{}, &ptaherr.ParseError{
			File:    filename,
			Err:     err,
			Message: fmt.Sprintf("parse Go source %q: %v", filename, err),
		}
	}

	return parseFileAST(filename, fset, f, selection)
}

// parseSelection is the owners one parse reads and the directive catalog that
// joins their directives to the frontend's own.
type parseSelection struct {
	inline      *inlineTypes
	annotations annotation.Set
	catalog     annotationmeta.Catalog
}

func selectAnnotations(annotations annotation.Set) (parseSelection, error) {
	catalog, err := annotationmeta.NewCatalog(annotations)
	if err != nil {
		return parseSelection{}, fmt.Errorf("select Go annotation owners: %w", err)
	}
	return parseSelection{annotations: annotations, catalog: catalog}, nil
}

func parseFileAST(filename string, fset *token.FileSet, f *ast.File, selection parseSelection) (schemamodel.Database, error) {
	state := newSchemaParseState(filename, fset, selection)
	state.inline = selection.inline
	state.packageScope = packageScope{directory: filepath.Dir(filename), name: f.Name.Name}
	if err := state.processFileAST(f); err != nil {
		return schemamodel.Database{}, err
	}
	// Row-level security is dispatched first: a declaration an owner reads by
	// its target scope joins that owner's file before the owners finish.
	policies, switches, err := state.attachRowSecurity()
	if err != nil {
		return schemamodel.Database{}, err
	}
	if err := state.finishOwnerDirectives(); err != nil {
		return schemamodel.Database{}, err
	}
	if err := state.attachOwnerFacets(); err != nil {
		return schemamodel.Database{}, err
	}
	known, err := sourceCoverage(state.annotations, state.limits...)
	if err != nil {
		return schemamodel.Database{}, err
	}
	if state.featureCoverage, err = state.owners.Cover(known); err != nil {
		return schemamodel.Database{}, err
	}

	// Keep every definition for conflict validation during finalization.
	slices.SortStableFunc(state.enums, func(a, b schemamodel.Enum) int { return strings.Compare(a.Name, b.Name) })

	result := schemamodel.Database{
		FeatureObjects:    state.featureObjects,
		FeatureCoverage:   state.featureCoverage,
		Schemas:           state.schemas,
		Tables:            state.tableDirectives,
		Fields:            state.schemaFields,
		Indexes:           state.schemaIndexes,
		Constraints:       state.schemaConstraints,
		Enums:             state.enums,
		EmbeddedFields:    state.embeddedFields,
		Functions:         state.functions,
		Sequences:         state.sequences,
		Views:             state.views,
		MaterializedViews: state.materializedViews,
		Triggers:          state.triggers,
		RLSPolicies:       policies,
		RLSEnabledTables:  switches,
		Roles:             state.roles,
		Grants:            state.grants,
		RevokedGrants:     state.revokedGrants,
		ManagedData:       state.managedData,
		NotDescribed:      coverage.Set{}.With(state.notDescribed...),
		Dependencies:      make(map[string][]string),
	}
	schemamodel.NormalizeTableScopedNames(&result)
	schemamodel.BuildDependencyGraph(&result)
	return result, nil
}

// processFileAST processes the entire AST file.
func (s *schemaParseState) processFileAST(f *ast.File) error {
	structDecls := collectStructDeclarations(f)
	if s.inline != nil {
		for _, declared := range structDecls {
			s.inline.record(declared.name, s.packageScope, s.fset.Position(declared.structType.Pos()))
		}
	}

	// Process all struct declarations
	if err := s.processDeclarations(structDecls); err != nil {
		return err
	}

	// Read the comments no struct and no field owns.
	return s.processAllFileComments(f)
}

func collectStructDeclarations(f *ast.File) []structDeclaration {
	var structDecls []structDeclaration
	for _, decl := range f.Decls {
		genDecl, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range genDecl.Specs {
			typeSpec, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			structType, ok := typeSpec.Type.(*ast.StructType)
			if !ok {
				continue
			}
			structDecls = append(structDecls, structDeclaration{
				name:       typeSpec.Name.Name,
				doc:        annotationmeta.StructDoc(genDecl, typeSpec),
				structType: structType,
			})
		}
	}
	return structDecls
}

// processDeclarations processes all struct declarations in the file.
func (s *schemaParseState) processDeclarations(structDecls []structDeclaration) error {
	for _, structDecl := range structDecls {
		if err := s.processDeclaration(structDecl); err != nil {
			return err
		}
	}
	return nil
}

func (s *schemaParseState) processDeclaration(structDecl structDeclaration) error {
	if err := s.processStructComments(structDecl); err != nil {
		return err
	}
	return s.processFieldComments(structDecl)
}

// processAllFileComments reads the comments no struct and no field owns: the
// RLS annotations written apart from a struct, the refusal of every other
// directive there ([schemaParseState.refuseDetachedDirective]), and the
// refusal of a name no directive has ([schemaParseState.refuseUnknownFileDirective]).
func (s *schemaParseState) processAllFileComments(f *ast.File) error {
	placements := annotationmeta.CommentPlacements(f)

	for _, commentGroup := range f.Comments {
		for _, comment := range commentGroup.List {
			if placements[comment].Scope != annotationmeta.ScopeFile {
				continue
			}
			directive, ok := s.catalog.MatchCommentDirective(comment.Text)
			if !ok {
				if err := s.refuseUnknownFileDirective(f, comment); err != nil {
					return err
				}
				continue
			}
			if !annotationmeta.AllowsScope(directive, annotationmeta.ScopeFile) {
				return s.refuseDetachedDirective(f, comment, directive)
			}
			if err := s.parseFileScopedRLSComment(comment); err != nil {
				return err
			}
		}
	}
	return nil
}

// refuseDetachedDirective refuses a directive written in a comment no struct
// and no field owns, when the directive is not read at file level, naming
// where it belongs. Such a comment is one a blank line separates from the
// field below it, a comment after a field on its line, a comment in a struct
// nested in a field, or one outside any declaration. Read nowhere, it
// declares nothing: an index or a trigger written there was left out of the
// model, and a plan against a database that held the object dropped it.
func (s *schemaParseState) refuseDetachedDirective(
	f *ast.File,
	comment *ast.Comment,
	directive annotationmeta.Directive,
) error {
	ctx := s.annotationContext(comment, "//"+directive.Name, "")
	belongs := make([]string, 0, len(directive.Scopes))
	for _, allowed := range directive.Scopes {
		belongs = append(belongs, scopePlace(allowed))
	}
	place := "outside any struct"
	if name, inside := enclosingStruct(f, comment.Pos()); inside {
		place = fmt.Sprintf("inside struct %s, where no field owns it (a blank line between a comment and "+
			"the field below it leaves the comment to no field)", name)
	}
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: directive.Name,
		Err:       ptaherr.ErrMisplacedDirective,
		Message: fmt.Sprintf("annotation directive %q at %s:%d is in a comment %s, and is not read there; write it %s",
			"//"+directive.Name, ctx.file, ctx.line, place, strings.Join(belongs, " or ")),
	}
}

// enclosingStruct names the struct type declared in f whose braces hold pos.
func enclosingStruct(f *ast.File, pos token.Pos) (string, bool) {
	for _, structDecl := range collectStructDeclarations(f) {
		fields := structDecl.structType.Fields
		if fields != nil && fields.Opening < pos && pos < fields.Closing {
			return structDecl.name, true
		}
	}
	return "", false
}

func (s *schemaParseState) parseFileScopedRLSComment(comment *ast.Comment) error {
	directive, ok := s.catalog.MatchCommentDirective(comment.Text)
	if !ok {
		return nil
	}
	switch directive.Name {
	case "ptah:schema:rls:policy":
		return s.parseFileScopedRLSPolicyComment(comment)
	case "ptah:schema:rls:enable":
		return s.parseFileScopedRLSEnableComment(comment)
	}
	return nil
}

func (s *schemaParseState) parseFileScopedRLSPolicyComment(comment *ast.Comment) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:rls:policy", fmt.Sprintf("%s:%d", s.filename, s.fset.Position(comment.Slash).Line))
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	policyName := kv["name"]
	tableName := kv["table"]
	if strings.TrimSpace(policyName) == "" {
		return missingAttribute(ctx, "name")
	}
	if strings.TrimSpace(tableName) == "" {
		return missingAttribute(ctx, "table")
	}
	tableIndex, err := s.ownerTable("", tableName, ctx, rlsPolicyDirective, "row-level security")
	if err != nil {
		return err
	}
	structName := s.tableDirectives[tableIndex].StructName

	restrictive, err := rlsPolicyRestrictive(kv, ctx)
	if err != nil {
		return err
	}
	s.rlsPolicies = append(s.rlsPolicies, rlsPolicyDeclaration{ctx: ctx, attributes: kv, policy: schemamodel.RLSPolicy{
		StructName:          structName,
		Name:                policyName,
		Table:               tableName,
		PolicyFor:           kv["for"],
		ToRoles:             kv["to"],
		UsingExpression:     kv["using"],
		WithCheckExpression: kv["with_check"],
		Comment:             kv["comment"],
		Restrictive:         restrictive,
		Dialects:            scope,
	}})
	return nil
}

func (s *schemaParseState) parseFileScopedRLSEnableComment(comment *ast.Comment) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:rls:enable", fmt.Sprintf("%s:%d", s.filename, s.fset.Position(comment.Slash).Line))
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	tableName := kv["table"]
	if strings.TrimSpace(tableName) == "" {
		return missingAttribute(ctx, "table")
	}
	tableIndex, err := s.ownerTable("", tableName, ctx, rlsEnableDirective, "row-level security")
	if err != nil {
		return err
	}
	structName := s.tableDirectives[tableIndex].StructName

	s.rlsEnabledTables = append(s.rlsEnabledTables, rlsSwitchDeclaration{ctx: ctx, attributes: kv, enabled: schemamodel.RLSEnabledTable{
		StructName: structName,
		Table:      tableName,
		Comment:    kv["comment"],
		Forced:     kv["force"] == "true",
		Dialects:   scope,
	}})
	return nil
}

// qualifiedObjectName folds a declared schema into an object's name.
//
// Function, view and materialized-view declarations have nowhere else to put
// it: unlike a sequence, domain, composite or range, their IR carries no
// Schema field, so the schema travels inside Name as a qualified identifier.
// That is not a workaround invented here -- it is what the atlas.hcl frontend
// already produces for these same three kinds (internal/atlashcl/objects.go
// builds them with tableref.Canonical), what the renderers split back apart
// quote-aware, and what the comparator keys on. Writing anything else would
// give the two frontends two spellings of one declaration.
//
// A declaration naming no schema keeps its name unquoted. Canonical would
// otherwise quote a name containing a dot or a quote character, and re-spelling
// names that already work is not what adding an optional attribute may do
// (stokaro/ptah#1270).
//
// The schema arrives read, as [schemaattr.Read] reads it, and a
// qualified name is trimmed here. Canonical keeps the bytes it is given, so an
// untrimmed name="v_users " beside schema="app" would name a view other than
// the live app.v_users, and the plan would drop the one and create the other.
// A name with no schema keeps its bytes, as a column's does.
func qualifiedObjectName(kv map[string]string) string {
	schema := kv["schema"]
	if schema == "" {
		return kv["name"]
	}
	return tableref.Canonical(schema, strings.TrimSpace(kv["name"]))
}

// statedSQLMode is the sql_mode attribute of a routine or a trigger, and nil
// where the annotation leaves it out. `sql_mode=""` states a mode, the one
// that names no mode, so presence decides rather than the value.
func statedSQLMode(kv map[string]string) *string {
	mode, ok := kv["sql_mode"]
	if !ok {
		return nil
	}
	return &mode
}

// parseProcedureComment parses a //ptah:schema:procedure annotation.
//
// A procedure is the same catalog object as a function with one property
// removed, so it reuses the function parser and sets the kind rather than
// carrying a second model. The procedure directive takes no `returns`, so one
// written there is refused as an attribute the directive does not have.
func (s *schemaParseState) parseProcedureComment(comment *ast.Comment, structName string) error {
	routine, err := s.parseRoutine(comment, "//ptah:schema:procedure", structName)
	if err != nil {
		return err
	}
	routine.Kind = schemamodel.FunctionKindProcedure
	s.functions = append(s.functions, routine)
	return nil
}

func (s *schemaParseState) parseFunctionComment(comment *ast.Comment, structName string) error {
	routine, err := s.parseRoutine(comment, "//ptah:schema:function", structName)
	if err != nil {
		return err
	}
	s.functions = append(s.functions, routine)
	return nil
}

// parseRoutine reads the attributes of directive, which declares a function or
// a procedure. A refusal names directive, the one the author wrote.
func (s *schemaParseState) parseRoutine(comment *ast.Comment, directive, structName string) (schemamodel.Function, error) {
	kv, err := s.attributes(comment)
	if err != nil {
		return schemamodel.Function{}, err
	}
	ctx := s.annotationContext(comment, directive, structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return schemamodel.Function{}, err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return schemamodel.Function{}, err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return schemamodel.Function{}, err
	}

	facets, err := s.annotations.DecodeAttributes(strings.TrimPrefix(directive, "//"), kv)
	if err != nil {
		return schemamodel.Function{}, ownerAttributeError(ctx, err)
	}
	fn := schemamodel.Function{
		StructName: structName,
		Name:       qualifiedObjectName(kv),
		Parameters: kv["params"],
		Returns:    kv["returns"],
		Language:   kv["language"],
		Security:   kv["security"],
		Volatility: kv["volatility"],
		DataAccess: kv["data_access"],
		SQLMode:    statedSQLMode(kv),
		Settings:   routinesetting.NormalizeAll(splitRoutineSettings(kv["settings"])),
		Facets:     facets,
		Body:       kv["body"],
		Comment:    kv["comment"],
		Dialects:   scope,
	}
	// Canonicalize so every downstream consumer (planner, renderer,
	// comparator) sees the same values regardless of how the annotation was
	// typed. See Function.Canonicalize for the per-field rules.
	fn.Canonicalize()
	return fn, nil
}

func (s *schemaParseState) parseSequenceComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:sequence", kv["name"])
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}

	// A sequence name without a dot is already a catalog name, including
	// any surrounding spaces. Only a dotted spelling can name a schema.
	schema, name := kv["schema"], kv["name"]
	if strings.Contains(name, ".") {
		schema, name, err = annotation.QualifiedName(schema, name)
		if err != nil {
			return ownerAttributeError(ctx, err)
		}
	}
	seq := schemamodel.Sequence{
		StructName:  structName,
		Name:        name,
		Schema:      schema,
		AsType:      kv["as"],
		Cycle:       kv["cycle"] == "true",
		OwnedBy:     kv["owned_by"],
		IfNotExists: kv["if_not_exists"] == "true",
		Comment:     kv["comment"],
		Dialects:    scope,
	}

	for _, opt := range []struct {
		key    string
		target **int64
	}{
		{"start", &seq.Start},
		{"increment", &seq.Increment},
		{"minvalue", &seq.MinValue},
		{"maxvalue", &seq.MaxValue},
		{"cache", &seq.Cache},
	} {
		value, err := integerAttribute(kv, opt.key, ctx)
		if err != nil {
			return err
		}
		*opt.target = value
	}

	seq.Canonicalize()
	if !schemamodel.IsValidSequenceType(seq.AsType) {
		return &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "as",
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message:   fmt.Sprintf("invalid sequence type %q for \"as\" on %s at %s; expected smallint, integer, or bigint", kv["as"], ctx.directive, ctx.location),
		}
	}
	s.sequences = append(s.sequences, seq)
	return nil
}

// domainDirective and compositeDirective are the frontend's user type
// directives. A selected owner may read them by their target scope.
const (
	domainDirective    = "ptah:schema:domain"
	compositeDirective = "ptah:schema:composite"
)

// typeOwnerLabels name the kind of a frontend user type directive in a
// refusal.
var typeOwnerLabels = map[string]string{domainDirective: "domain", compositeDirective: "composite type"}

// handTypeToOwner hands a domain or composite type declaration to the owner
// that reads its target scope: the PostgreSQL type owner for a declaration
// that names no target or only PostgreSQL-family targets, and the Oracle type
// owner for one scoped to Oracle. A declaration no selected owner reads is
// refused, since no model holds it, and so is a scope that mixes an owner's
// targets with others, since it declares two objects.
func (s *schemaParseState) handTypeToOwner(directive string, kv map[string]string, structName string, scope []string,
	ctx annotationErrorContext,
) error {
	_, owned, err := s.annotations.TargetOwner(directive, scope)
	if err != nil {
		return s.targetScopeError(ctx, dialectscope.Attribute, err)
	}
	if !owned {
		scoped := "no target"
		if len(scope) > 0 {
			scoped = strings.Join(scope, ",")
		}
		return s.targetScopeError(ctx, dialectscope.Attribute, fmt.Errorf("%w: no selected owner reads a %s scoped to %s",
			ptaherr.ErrUnsupportedFeature, typeOwnerLabels[directive], scoped))
	}
	return s.handToOwner(directive, kv, structName, scope, ctx)
}

func (s *schemaParseState) parseDomainComment(comment *ast.Comment, structName string) error {
	return s.parseUserTypeComment(comment, structName, domainDirective)
}

func (s *schemaParseState) parseCompositeComment(comment *ast.Comment, structName string) error {
	return s.parseUserTypeComment(comment, structName, compositeDirective)
}

// parseUserTypeComment validates a domain or composite type declaration and
// hands it to the owner that reads its scope, which reads every attribute.
func (s *schemaParseState) parseUserTypeComment(comment *ast.Comment, structName, directive string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//"+directive, kv["name"])
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	return s.handTypeToOwner(directive, kv, structName, scope, ctx)
}

func (s *schemaParseState) parseViewComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:view", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	options, err := parseViewOptions(kv, ctx)
	if err != nil {
		return err
	}
	withCheck, localCheck, err := parseViewCheck(kv, ctx)
	if err != nil {
		return err
	}
	security, err := mysqlviewsecurity.Parse(kv["security"])
	if err != nil {
		return &ptaherr.ParseError{
			File: ctx.file, Line: ctx.line, Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "security", Err: ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("invalid %q value %q on %s at %s: %s", "security", kv["security"], ctx.directive, ctx.location, err),
		}
	}
	owner, err := parseObjectOwner(kv, ctx)
	if err != nil {
		return err
	}
	s.views = append(s.views, schemamodel.View{
		StructName: structName,
		Name:       qualifiedObjectName(kv),
		Body:       kv["body"],
		WithCheck:  withCheck,
		LocalCheck: localCheck,
		Security:   security,
		Comment:    kv["comment"],
		Options:    options,
		Owner:      owner,
		DependsOn:  splitDependsOn(kv["depends_on"]),
		Dialects:   scope,
	})
	return nil
}

// parseObjectOwner reads the owner attribute of a view or a materialized view
// directive, empty when it names none. An attribute written with no role,
// or naming PUBLIC or the role of the session, is refused; see
// [objectowner.ValidateRole]. Whether the target manages the owner is decided
// where the schema meets a target, since one declaration may reach several.
func parseObjectOwner(kv map[string]string, ctx annotationErrorContext) (string, error) {
	owner, written := kv["owner"]
	if !written {
		return "", nil
	}
	if err := objectowner.ValidateRole(owner); err != nil {
		return "", &ptaherr.ParseError{
			File: ctx.file, Line: ctx.line, Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "owner", Err: ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("invalid %q value %q on %s at %s: %s", "owner", owner, ctx.directive, ctx.location, err),
		}
	}
	return owner, nil
}

func (s *schemaParseState) parseMaterializedViewComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:matview", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	// No refresh strategy is read. validateAttributes has already refused the
	// retired attribute by name, so a declaration carrying one never reaches
	// this line (stokaro/ptah#1625). The attributes owners add to the
	// directive, such as the ClickHouse refresh schedule, are read by their
	// owners into settings of the view (stokaro/ptah#1802).
	owned, err := s.annotations.DecodeAttributes("ptah:schema:matview", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	options, err := parseViewOptions(kv, ctx)
	if err != nil {
		return err
	}
	owner, err := parseObjectOwner(kv, ctx)
	if err != nil {
		return err
	}
	s.materializedViews = append(s.materializedViews, schemamodel.MaterializedView{
		Facets:     owned,
		StructName: structName,
		Name:       qualifiedObjectName(kv),
		Body:       kv["body"],
		Comment:    kv["comment"],
		Options:    options,
		Owner:      owner,
		DependsOn:  splitDependsOn(kv["depends_on"]),
		Dialects:   scope,
	})
	return nil
}

// ownerAttributeError reports an attribute an owner added to the directive
// and refused, in the parse error shape every other refusal uses.
func ownerAttributeError(ctx annotationErrorContext, err error) error {
	slog.Error("invalid owner attribute",
		"directive", ctx.directive,
		"location", ctx.location,
		"error", err,
	)
	attribute := ""
	if declared, ok := errors.AsType[*annotation.DeclarationError](err); ok {
		attribute = declared.Attribute
		err = declared.Err
	}
	return &ptaherr.ParseError{
		File:      ctx.file,
		Line:      ctx.line,
		Directive: strings.TrimPrefix(ctx.directive, "//"),
		Attribute: attribute,
		Err:       fmt.Errorf("%w: %w", ptaherr.ErrInvalidAttributeValue, err),
		Message:   fmt.Sprintf("%s on %s at %s", err, ctx.directive, ctx.location),
	}
}

func (s *schemaParseState) parseTriggerComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:trigger", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	if strings.TrimSpace(kv["body"]) == "" && strings.TrimSpace(kv["execute_function"]) == "" {
		return missingAttribute(ctx, "body")
	}
	var arguments []string
	if raw, present := kv["function_arguments"]; present {
		arguments, err = parseTriggerArguments(raw)
		if err != nil {
			return &ptaherr.ParseError{
				File: ctx.file, Line: ctx.line, Directive: "ptah:schema:trigger", Attribute: "function_arguments",
				Err:     ptaherr.ErrInvalidAttributeValue,
				Message: fmt.Sprintf("%s at %s:%d: %v", ctx.directive, ctx.file, ctx.line, err),
			}
		}
	}
	trigger := schemamodel.Trigger{
		ExecuteFunction:   kv["execute_function"],
		FunctionReference: kv["function_reference"],
		FunctionArguments: arguments,
		Follows:           kv["follows"],
		StructName:        structName,
		Name:              kv["name"],
		Table:             kv["table"],
		Timing:            kv["timing"],
		Event:             kv["event"],
		ForEach:           kv["for"],
		When:              kv["when"],
		OldTable:          kv["old_table"],
		NewTable:          kv["new_table"],
		OldAlias:          kv["old_alias"],
		NewAlias:          kv["new_alias"],
		Disabled:          kv["disabled"] == "true",
		SQLMode:           statedSQLMode(kv),
		Body:              kv["body"],
		Comment:           kv["comment"],
		Dialects:          scope,
	}
	trigger.Canonicalize()
	s.triggers = append(s.triggers, trigger)
	return nil
}

func parseTriggerArguments(raw string) ([]string, error) {
	var values []*string
	if err := json.Unmarshal([]byte(raw), &values); err != nil || values == nil {
		return nil, errors.New("function_arguments must be a JSON array of strings")
	}
	result := make([]string, len(values))
	for index, value := range values {
		if value == nil {
			return nil, errors.New("function_arguments must be a JSON array of strings")
		}
		result[index] = *value
	}
	return result, nil
}

func (s *schemaParseState) parseRLSPolicyComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:rls:policy", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	restrictive, err := rlsPolicyRestrictive(kv, ctx)
	if err != nil {
		return err
	}
	s.rlsPolicies = append(s.rlsPolicies, rlsPolicyDeclaration{ctx: ctx, attributes: kv, policy: schemamodel.RLSPolicy{
		StructName:          structName,
		Name:                kv["name"],
		Table:               kv["table"],
		PolicyFor:           kv["for"],
		ToRoles:             kv["to"],
		UsingExpression:     kv["using"],
		WithCheckExpression: kv["with_check"],
		Comment:             kv["comment"],
		Restrictive:         restrictive,
		Dialects:            scope,
	}})
	return nil
}

// rlsPolicyRestrictive reads a policy's `as`, which decides how the policy
// combines with the table's others rather than how it is written.
//
// An unrecognized value is refused rather than treated as the default:
// PERMISSIVE is the weaker of the two, so folding a misspelled RESTRICTIVE
// into it grants the access the policy was written to withhold
// (stokaro/ptah#3121).
func rlsPolicyRestrictive(kv map[string]string, ctx annotationErrorContext) (bool, error) {
	raw, ok := kv["as"]
	if !ok {
		return false, nil
	}
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "PERMISSIVE":
		return false, nil
	case "RESTRICTIVE":
		return true, nil
	default:
		slog.Error("unsupported RLS policy as value",
			"directive", ctx.directive,
			"value", raw,
			"location", ctx.location,
		)
		return false, &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "as",
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("as on %s at %s: must be PERMISSIVE or RESTRICTIVE, got %q",
				ctx.directive, ctx.location, raw),
		}
	}
}

func (s *schemaParseState) parseRLSEnableComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:rls:enable", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	s.rlsEnabledTables = append(s.rlsEnabledTables, rlsSwitchDeclaration{ctx: ctx, attributes: kv, enabled: schemamodel.RLSEnabledTable{
		StructName: structName,
		Table:      kv["table"],
		Comment:    kv["comment"],
		Forced:     kv["force"] == "true",
		Dialects:   scope,
	}})
	return nil
}

func (s *schemaParseState) parseRoleComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:role", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	// Owners add attributes to the role directive, such as the PostgreSQL
	// owner's settings; without this call they would pass validation and
	// reach no role.
	facets, err := s.annotations.DecodeAttributes("ptah:schema:role", kv)
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	memberOf, memberOptions, err := schemamodel.ParseMemberOf(splitCommaList(kv["member_of"]))
	if err != nil {
		return ownerAttributeError(ctx, err)
	}
	// member_of="" states that the role belongs to no role, which an absent
	// attribute does not; see [schemamodel.Role.OwnsMemberships].
	_, written := kv["member_of"]
	memberOfStated := written && len(memberOf) == 0
	s.roles = append(s.roles, schemamodel.Role{
		Facets:         facets,
		StructName:     structName,
		Name:           kv["name"],
		Login:          kv["login"] == "true",
		Password:       kv["password"],
		Superuser:      kv["superuser"] == "true",
		CreateDB:       kv["createdb"] == "true" || kv["create_db"] == "true",
		CreateRole:     kv["createrole"] == "true" || kv["create_role"] == "true",
		Inherit:        kv["inherit"] != "false", // Default to true unless explicitly set to false
		Replication:    kv["replication"] == "true",
		Comment:        kv["comment"],
		Group:          kv["group"] == "true",
		MemberOf:       memberOf,
		MemberOfStated: memberOfStated,
		MemberOptions:  memberOptions,
		Dialects:       scope,
	})
	return nil
}

func (s *schemaParseState) parseGrantComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:grant", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := refuseGrantTargetConflict(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	privileges := splitCommaList(kv["privilege"])
	if len(privileges) == 0 {
		privileges = splitCommaList(kv["privileges"])
	}
	grant := schemamodel.Grant{
		StructName: structName,
		Role:       kv["role"],
		Privileges: privileges,
		OnTable:    kv["on_table"],
		OnSchema:   kv["on_schema"],
		OnSequence: kv["on_sequence"],
		OnDatabase: kv["on_database"] == "true",
		WithOption: kv["with_option"] == "true" || kv["grant_option"] == "true",
		Comment:    kv["comment"],
		Dialects:   scope,
	}
	if err := setRoutineTarget(&grant, kv, ctx); err != nil {
		return err
	}
	setObjectTarget(&grant, kv)
	if err := setGrantColumns(&grant, kv, ctx); err != nil {
		return err
	}
	grant.Canonicalize()
	s.grants = append(s.grants, grant)
	return nil
}

// parseRevokeComment reads one //ptah:schema:revoke directive: privileges the
// role is declared not to hold, one [schemamodel.Grant] per directive in
// [schemamodel.Database.RevokedGrants].
func (s *schemaParseState) parseRevokeComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:revoke", structName)
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := refuseGrantTargetConflict(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}
	scope, err := parseDialectScope(kv, ctx)
	if err != nil {
		return err
	}
	privileges := splitCommaList(kv["privilege"])
	if len(privileges) == 0 {
		privileges = splitCommaList(kv["privileges"])
	}
	if len(privileges) == 0 {
		return &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "privilege",
			Err:       ptaherr.ErrMissingRequiredAttribute,
			Message:   fmt.Sprintf("missing required annotation attribute %q on %s at %s", "privilege", ctx.directive, ctx.location),
		}
	}
	revoked := schemamodel.Grant{
		StructName: structName,
		Role:       kv["role"],
		Privileges: privileges,
		OnTable:    kv["on_table"],
		OnSchema:   kv["on_schema"],
		OnSequence: kv["on_sequence"],
		OnDatabase: kv["on_database"] == "true",
		Comment:    kv["comment"],
		Dialects:   scope,
	}
	if err := setRoutineTarget(&revoked, kv, ctx); err != nil {
		return err
	}
	setObjectTarget(&revoked, kv)
	if err := setGrantColumns(&revoked, kv, ctx); err != nil {
		return err
	}
	revoked.Canonicalize()
	s.revokedGrants = append(s.revokedGrants, revoked)
	return nil
}

// setGrantColumns reads the columns a grant or revoke is limited to, which
// only a table target has.
func setGrantColumns(grant *schemamodel.Grant, kv map[string]string, ctx annotationErrorContext) error {
	columns := splitCommaList(kv["columns"])
	if len(columns) == 0 {
		return nil
	}
	if strings.TrimSpace(grant.OnTable) == "" {
		return &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "columns",
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message: fmt.Sprintf("columns on %s at %s needs on_table: column privileges apply to a table",
				ctx.directive, ctx.location),
		}
	}
	grant.Columns = columns
	return nil
}

// setRoutineTarget reads on_function or on_procedure, whose value names the
// routine and its argument types: purge(uuid). The types are required because
// PostgreSQL overloads a name by them, and a directive that named only the
// routine could not say which one it means.
func setRoutineTarget(grant *schemamodel.Grant, kv map[string]string, ctx annotationErrorContext) error {
	for _, attribute := range []struct{ key, kind string }{{"on_function", "FUNCTION"}, {"on_procedure", "PROCEDURE"}} {
		value := strings.TrimSpace(kv[attribute.key])
		if value == "" {
			continue
		}
		name, arguments, ok := routineargs.SplitTarget(value)
		if !ok {
			return &ptaherr.ParseError{
				File:      ctx.file,
				Line:      ctx.line,
				Directive: strings.TrimPrefix(ctx.directive, "//"),
				Attribute: attribute.key,
				Err:       ptaherr.ErrInvalidAttributeValue,
				Message: fmt.Sprintf("%s=%q on %s at %s needs the argument types in parentheses, as in purge(uuid): "+
					"PostgreSQL tells overloaded routines apart by them", attribute.key, value, ctx.directive, ctx.location),
			}
		}
		grant.OnRoutine = name
		grant.RoutineArguments = arguments
		grant.RoutineKind = attribute.kind
	}
	return nil
}

func refuseGrantTargetConflict(kv map[string]string, ctx annotationErrorContext) error {
	first, second := grantsource.ConflictingTargets(func(attribute string) bool {
		if attribute == "on_database" {
			return kv[attribute] == "true"
		}
		return strings.TrimSpace(kv[attribute]) != ""
	})
	if second == "" {
		return nil
	}
	return &ptaherr.ParseError{
		File: ctx.file, Line: ctx.line, Directive: strings.TrimPrefix(ctx.directive, "//"),
		Attribute: second, Err: ptaherr.ErrInvalidAttributeValue,
		Message: fmt.Sprintf("%s and %s on %s at %s each name a target; a grant names one object",
			first, second, ctx.directive, ctx.location),
	}
}

// setObjectTarget reads the target a grant or revoke names by one of the
// attributes [schemamodel.GrantObjectKinds] lists, such as on_topic.
func setObjectTarget(grant *schemamodel.Grant, kv map[string]string) {
	for _, kind := range schemamodel.GrantObjectKinds() {
		if value := strings.TrimSpace(kv[kind.Attribute]); value != "" {
			grant.OnObject, grant.ObjectKind = value, kind.Kind
			return
		}
	}
}

func (s *schemaParseState) parseManagedDataComment(comment *ast.Comment, structName string) error {
	kv, err := s.attributes(comment)
	if err != nil {
		return err
	}
	ctx := s.annotationContext(comment, "//ptah:schema:data", kv["table"])
	if err := validateAttributes(kv, ctx); err != nil {
		return err
	}
	if err := requireAttributes(kv, ctx); err != nil {
		return err
	}

	keys := splitCommaList(kv["key"])
	if len(keys) == 0 {
		return &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "key",
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message:   fmt.Sprintf("empty key list for \"key\" on %s at %s; expected one or more comma-separated key columns", ctx.directive, ctx.location),
		}
	}

	s.managedData = append(s.managedData, schemamodel.ManagedData{
		StructName: structName,
		Table:      kv["table"],
		Schema:     kv["schema"],
		Keys:       keys,
		File:       kv["file"],
		SourceDir:  filepath.Dir(s.filename),
	})
	return nil
}

func splitCommaList(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

// targetNames reads the per-target name attributes. They share one shape on the
// field and the table directives, so they are read in one place: a target that
// gained an attribute on only one of the two would be a silent asymmetry.
func targetNames(kv map[string]string) schemamodel.TargetNames {
	return schemamodel.TargetNames{
		OpenAPI:  kv["openapi_name"],
		GraphQL:  kv["graphql_name"],
		Protobuf: kv["proto_name"],
	}
}

// splitRoutineSettings reads the `settings` attribute, which carries several
// `name=value` entries separated by `;`.
//
// A semicolon rather than a comma, because a value is itself comma-separated:
// `search_path=pg_catalog, pg_temp` is one setting (stokaro/ptah#2356).
// splitDependsOn reads a comma-separated `depends_on` into the object names it
// carries, dropping empty entries so a trailing comma is not an object nobody
// declared.
func splitDependsOn(value string) []string {
	var names []string
	for name := range strings.SplitSeq(value, ",") {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			names = append(names, trimmed)
		}
	}
	return names
}

// parseViewOptions reads the options attribute of a view or a materialized
// view: `name=value` pairs separated by commas, as the WITH list of CREATE
// VIEW spells them, held as [viewoptions.Normalize] holds them. An absent
// attribute declares none, and so does an empty one.
func parseViewOptions(kv map[string]string, ctx annotationErrorContext) ([]string, error) {
	raw := kv["options"]
	options, err := viewoptions.Normalize(splitDependsOn(raw))
	if err != nil {
		return nil, &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "options",
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message:   fmt.Sprintf("invalid %q value %q on %s at %s: %s", "options", raw, ctx.directive, ctx.location, err.Error()),
		}
	}
	return options, nil
}

// parseViewCheck reads a view's with_check attribute, which names the level of
// its check option; see [viewcheck.Parse].
func parseViewCheck(kv map[string]string, ctx annotationErrorContext) (withCheck, local bool, err error) {
	raw := kv["with_check"]
	withCheck, local, err = viewcheck.Parse(raw)
	if err != nil {
		return false, false, &ptaherr.ParseError{
			File:      ctx.file,
			Line:      ctx.line,
			Directive: strings.TrimPrefix(ctx.directive, "//"),
			Attribute: "with_check",
			Err:       ptaherr.ErrInvalidAttributeValue,
			Message:   fmt.Sprintf("invalid %q value %q on %s at %s: %s", "with_check", raw, ctx.directive, ctx.location, err.Error()),
		}
	}
	return withCheck, local, nil
}

func splitRoutineSettings(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return strings.Split(value, ";")
}

// checkDependencies checks key presence before the model loses the
// distinction between a missing attribute and an explicit empty value.
func checkDependencies(kv map[string]string, ctx annotationErrorContext) error {
	directive := strings.TrimPrefix(ctx.directive, "//")
	for _, key := range slices.Sorted(maps.Keys(kv)) {
		reason := attributeDependency(ctx.catalog, directive, key, kv)
		if reason != "" {
			return &ptaherr.ParseError{File: ctx.file, Line: ctx.line, Directive: directive, Attribute: key, Err: ptaherr.ErrInvalidAttributeValue,
				Message: fmt.Sprintf("%s on %s at %s %s", key, ctx.directive, ctx.location, reason)}
		}
	}
	return nil
}

func attributeDependency(catalog annotationmeta.Catalog, directive, key string, kv map[string]string) string {
	if annotationmeta.IsPlatformAttribute(key) {
		parts := strings.SplitN(key, ".", 3)
		if _, claimed := catalog.Attribute(directive, key); !claimed && !catalog.KnownPlatform(parts[1]) {
			return fmt.Sprintf("names unknown platform %q", parts[1])
		}
		if directive == "ptah:schema:field" && parts[2] == "default_expr" {
			return defaultConflict(strings.TrimSuffix(key, "_expr"), kv)
		}
		return ""
	}
	switch directive {
	case "ptah:schema:table":
		if key == "primary_key_comment" && strings.TrimSpace(kv["primary_key"]) == "" {
			return "needs primary_key on the table"
		}
	case "ptah:schema:field":
		switch key {
		case "on_update", "on_delete", "foreign_key_name":
			if strings.TrimSpace(kv["foreign"]) == "" {
				return "needs foreign"
			}
		case "check_name":
			if !sourceHasColumnCheck(kv) {
				return "needs check"
			}
		case "default_expr":
			return defaultConflict("default", kv)
		}
	case "ptah:schema:constraint":
		return constraintDependency(key, strings.ToUpper(strings.TrimSpace(kv["type"])))
	}
	return ""
}

// constraintDependency is why a constraint of kind does not take the attribute
// key, and "" where it does.
func constraintDependency(key, kind string) string {
	switch key {
	case "check":
		if kind != "CHECK" && kind != schemaext.AssumptionConstraint {
			return "needs a CHECK or ASSUME constraint"
		}
	case "foreign_table", "foreign_column", "foreign_columns", "on_update", "on_delete":
		if kind != "FOREIGN KEY" {
			return "needs a FOREIGN KEY constraint"
		}
	}
	return ""
}

func defaultConflict(literal string, kv map[string]string) string {
	if _, set := kv[literal]; set {
		return "cannot be combined with " + literal
	}
	return ""
}
