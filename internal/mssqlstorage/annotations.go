package mssqlstorage

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/annotation"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
)

// The directives that declare storage objects in Go annotations.
const (
	// FilegroupDirective declares a filegroup and its files.
	FilegroupDirective = "ptah:schema:filegroup"
	// FunctionDirective declares a partition function.
	FunctionDirective = "ptah:schema:partition_function"
	// SchemeDirective declares a partition scheme.
	SchemeDirective = "ptah:schema:partition_scheme"
)

// Annotations is the owner's contribution to the Go annotation frontend: the
// three directives, their decoder, and the claim that a Go annotation source
// describes every storage object, so one the source leaves out is dropped.
//
// There is no dialect attribute: a filegroup is a SQL Server object and
// nothing else, so a declaration is bound to SQL Server and another target
// leaves it out.
func Annotations() annotation.Extension {
	return annotation.Extension{
		Owner:      Owner,
		Directives: directives(),
		Kinds:      Kinds(),
		Decode:     decode,
		Encoder:    annotationEncoder{},
		Encodes:    Kinds(),
		Coverage: annotation.Unlimited(func() (schemaext.Coverage, error) {
			return Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
		}),
	}
}

func decode(declaration annotation.Declaration) ([]annotation.Contribution, error) {
	kv := declaration.Attributes
	var object schemaext.Object
	var label string
	switch declaration.Directive {
	case FilegroupDirective:
		files, err := parseFiles(kv["files"])
		if err != nil {
			return nil, err
		}
		value := DesiredFilegroup{Name: kv["name"], Files: files}
		if err := ValidateDesiredFilegroup(&value); err != nil {
			return nil, err
		}
		object, label = DeclaredFilegroup(value), "filegroup "+value.Name
	case FunctionDirective:
		values, err := SplitList(kv["values"])
		if err != nil {
			return nil, fmt.Errorf("partition function %q: %w", kv["name"], err)
		}
		value := DesiredFunction{Name: kv["name"], Input: kv["input"], Range: strings.ToUpper(strings.TrimSpace(kv["range"])), Values: values}
		if err := ValidateDesiredFunction(&value); err != nil {
			return nil, err
		}
		object, label = DeclaredFunction(value), "partition function "+value.Name
	case SchemeDirective:
		filegroups, err := SplitList(kv["filegroups"])
		if err != nil {
			return nil, fmt.Errorf("partition scheme %q: %w", kv["name"], err)
		}
		value := DesiredScheme(PartitionScheme{Name: kv["name"], Function: kv["function"], Filegroups: filegroups}.Canonical())
		if err := ValidateDesiredScheme(&value); err != nil {
			return nil, err
		}
		object, label = DeclaredScheme(value), "partition scheme "+value.Name
	default:
		return nil, fmt.Errorf("%w: directive %q is not a SQL Server storage directive", ptaherr.ErrUnsupportedFeature, declaration.Directive)
	}
	return []annotation.Contribution{{Object: &object, Label: label}}, nil
}

// parseFiles reads the files attribute: entries separated by commas, each a
// logical name or name=path.
func parseFiles(text string) ([]File, error) {
	entries, err := SplitList(text)
	if err != nil {
		return nil, err
	}
	files := make([]File, 0, len(entries))
	for _, entry := range entries {
		name, path, _ := strings.Cut(entry, "=")
		files = append(files, File{Name: strings.TrimSpace(name), Path: strings.TrimSpace(path)})
	}
	return files, nil
}

// SplitList splits a comma-separated attribute into its trimmed entries. A
// comma inside a single-quoted literal belongs to the literal, so
// values="N'a,b', N'c'" is two boundary values. An empty text is no entry;
// an empty entry and an unterminated quote are refused.
func SplitList(text string) ([]string, error) {
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	var entries []string
	var current strings.Builder
	quoted := false
	for _, r := range text {
		switch {
		case r == '\'':
			quoted = !quoted
			current.WriteRune(r)
		case r == ',' && !quoted:
			entries = append(entries, strings.TrimSpace(current.String()))
			current.Reset()
		default:
			current.WriteRune(r)
		}
	}
	if quoted {
		return nil, fmt.Errorf("%w: list %q has an unterminated quote", schemaext.ErrInvalidValue, text)
	}
	entries = append(entries, strings.TrimSpace(current.String()))
	if slices.Contains(entries, "") {
		return nil, fmt.Errorf("%w: list %q has an empty entry", schemaext.ErrInvalidValue, text)
	}
	return entries, nil
}

func directives() []annotation.Directive {
	return []annotation.Directive{
		{
			Name:        FilegroupDirective,
			Description: "Declares a SQL Server rows filegroup and its data files.",
			Scopes:      []annotation.Scope{annotation.ScopeStruct},
			Attributes: []annotation.Attribute{
				{Name: "name", Description: "Filegroup name. PRIMARY belongs to every database and is refused.", Value: "string", Required: true},
				{Name: "files", Description: "Data files, separated by commas: a logical name, or name=path with an absolute path on " +
					"the server. A file without a path is placed beside the database's primary data file as <database>_<name>.ndf.",
					Value: "string"},
			},
		},
		{
			Name:        FunctionDirective,
			Description: "Declares a SQL Server partition function.",
			Scopes:      []annotation.Scope{annotation.ScopeStruct},
			Attributes: []annotation.Attribute{
				{Name: "name", Description: "Partition function name.", Value: "string", Required: true},
				{Name: "input", Description: "Parameter type, such as int or datetime2(7).", Value: "string", Required: true},
				{Name: "range", Description: "LEFT or RIGHT. LEFT when omitted.", Value: "string"},
				{Name: "values", Description: "Boundary values as SQL literals, separated by commas, such as 100,200 or " +
					"'2024-01-01','2025-01-01'.", Value: "string"},
			},
		},
		{
			Name:        SchemeDirective,
			Description: "Declares a SQL Server partition scheme.",
			Scopes:      []annotation.Scope{annotation.ScopeStruct},
			Attributes: []annotation.Attribute{
				{Name: "name", Description: "Partition scheme name.", Value: "string", Required: true},
				{Name: "function", Description: "Partition function the scheme maps.", Value: "string", Required: true},
				{Name: "filegroups", Description: "Filegroups, separated by commas: one per partition, or one for every partition " +
					"(ALL TO).", Value: "string", Required: true},
			},
		},
	}
}

// annotationEncoder writes declarations through the shared Go writer.
type annotationEncoder struct{}

// EncodeAnnotations writes one directive per object, in the objects' order.
// Coverage the directives cannot express, and a target scope other than SQL
// Server, are refused before writing any object, and so is an object whose
// directive reads back as another one ([readsBack]).
func (annotationEncoder) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	for _, record := range request.Coverage.KindRecords() {
		if record.Knowledge.Unscoped().State != schemaext.Complete {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotations cannot preserve SQL Server storage coverage: %s",
				ptaherr.ErrUnsupportedFeature, record.Knowledge.Unscoped().Reason)
		}
	}
	for _, record := range request.Coverage.SubjectRecords() {
		if record.Knowledge.State != schemaext.Complete && record.Knowledge.State != schemaext.Absent {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotations cannot preserve SQL Server storage %s coverage: %s",
				ptaherr.ErrUnsupportedFeature, record.Subject, record.Knowledge.Reason)
		}
	}
	objects, err := schemaext.NewObjects(request.Objects...)
	if err != nil {
		return annotation.EncodeResult{}, err
	}
	ordered, err := objects.All()
	if err != nil {
		return annotation.EncodeResult{}, err
	}
	var result annotation.EncodeResult
	for _, object := range ordered {
		if err := ctx.Err(); err != nil {
			return annotation.EncodeResult{}, err
		}
		if len(object.Targets) != 0 && (len(object.Targets) != 1 || object.Targets[0] != platform.SQLServer) {
			return annotation.EncodeResult{}, fmt.Errorf("%w: Go annotations cannot preserve SQL Server storage %s target scope %v",
				ptaherr.ErrUnsupportedFeature, object.Ref, object.Targets)
		}
		directive, err := encodedDirective(object.Value)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		if err := readsBack(directive, object.Value); err != nil {
			return annotation.EncodeResult{}, err
		}
		result.Directives = append(result.Directives, directive)
	}
	return result, nil
}

// readsBack refuses a directive that [decode] does not read as value.
//
// The files of a filegroup, the boundary values of a partition function and
// the filegroups of a partition scheme are lists in one attribute: entries
// separated by commas, a file's name and path by an equals sign, and a comma
// between two single quotes part of its entry. SQL Server takes each of these
// characters in a name and in a path, so a filegroup [a,b] would be written as
// two filegroups, and the file [a=b] as the file a with a path. The decoder is
// asked rather than the characters looked for, so the two cannot disagree on
// what a list holds.
func readsBack(directive annotation.EncodedDirective, value schemaext.Value) error {
	attributes := make(map[string]string, len(directive.Attributes))
	for _, attribute := range directive.Attributes {
		attributes[attribute.Name] = attribute.Value
	}
	contributions, err := decode(annotation.Declaration{Directive: directive.Directive, Attributes: attributes})
	if err == nil && len(contributions) == 1 && contributions[0].Object.Value.Equal(asRead(value)) {
		return nil
	}
	refusal := fmt.Errorf("%w: a Go annotation cannot declare %s: its list reads back as another one, "+
		"because a comma, an equals sign or a single quote in a name or a path is read as part of the list; an HCL schema can declare it",
		ptaherr.ErrUnsupportedFeature, describedValue(value))
	if err != nil {
		return fmt.Errorf("%w (%w)", refusal, err)
	}
	return refusal
}

// asRead is value as [decode] answers for the directive that declares it: a
// scheme in its canonical form, and the entries of a list without the spaces at
// their ends. SQL Server compares names without those, so `a` declares the file
// it stores as `a `.
func asRead(value schemaext.Value) schemaext.Value {
	trimmed := func(entry string) string { return strings.TrimRight(entry, " ") }
	switch typed := value.(type) {
	case *DesiredFilegroup:
		read := Filegroup(*typed).clone()
		for i, file := range read.Files {
			read.Files[i] = File{Name: trimmed(file.Name), Path: trimmed(file.Path)}
		}
		return new(DesiredFilegroup(read))
	case *DesiredScheme:
		read := PartitionScheme(*typed).Canonical()
		for i, name := range read.Filegroups {
			read.Filegroups[i] = trimmed(name)
		}
		return new(DesiredScheme(read))
	default:
		return value
	}
}

// describedValue names a declaration and what its list holds.
func describedValue(value schemaext.Value) string {
	switch typed := value.(type) {
	case *DesiredFilegroup:
		files := make([]string, 0, len(typed.Files))
		for _, file := range typed.Files {
			files = append(files, strings.TrimSpace(fmt.Sprintf("%q %s", file.Name, file.Path)))
		}
		return fmt.Sprintf("filegroup %q with files %s", typed.Name, strings.Join(files, "; "))
	case *DesiredFunction:
		return fmt.Sprintf("partition function %q with values %q", typed.Name, typed.Values)
	case *DesiredScheme:
		return fmt.Sprintf("partition scheme %q on filegroups %q", typed.Name, typed.Filegroups)
	default:
		return fmt.Sprintf("a value of type %T", value)
	}
}

func encodedDirective(value schemaext.Value) (annotation.EncodedDirective, error) {
	if err := validateValue(value); err != nil {
		return annotation.EncodedDirective{}, err
	}
	attribute := func(name, value string) annotation.EncodedAttribute {
		return annotation.EncodedAttribute{Name: name, Value: value}
	}
	switch typed := value.(type) {
	case *DesiredFilegroup:
		attributes := []annotation.EncodedAttribute{attribute("name", typed.Name)}
		if len(typed.Files) != 0 {
			entries := make([]string, 0, len(typed.Files))
			for _, file := range typed.Files {
				entry := file.Name
				if file.Path != "" {
					entry += "=" + file.Path
				}
				entries = append(entries, entry)
			}
			attributes = append(attributes, attribute("files", strings.Join(entries, ",")))
		}
		return annotation.EncodedDirective{Directive: FilegroupDirective, Placement: annotation.AfterPrivileges, Attributes: attributes}, nil
	case *DesiredFunction:
		function := PartitionFunction(*typed)
		attributes := []annotation.EncodedAttribute{attribute("name", function.Name), attribute("input", function.Input)}
		if function.Range != "" {
			attributes = append(attributes, attribute("range", function.Range))
		}
		if len(function.Values) != 0 {
			attributes = append(attributes, attribute("values", strings.Join(function.Values, ",")))
		}
		return annotation.EncodedDirective{Directive: FunctionDirective, Placement: annotation.AfterPrivileges, Attributes: attributes}, nil
	case *DesiredScheme:
		return annotation.EncodedDirective{Directive: SchemeDirective, Placement: annotation.AfterPrivileges, Attributes: []annotation.EncodedAttribute{
			attribute("name", typed.Name), attribute("function", typed.Function), attribute("filegroups", strings.Join(typed.Filegroups, ",")),
		}}, nil
	default:
		return annotation.EncodedDirective{}, fmt.Errorf("%w: Go annotations require a desired SQL Server storage value, got %T", ptaherr.ErrUnsupportedFeature, value)
	}
}

// Selections is how a command's scope names a storage object: by its name,
// database-wide, as `*[type=filegroup]`, `*[type=partition_function]` and
// `*[type=partition_scheme]`. No schema holds one.
func Selections() selectext.Extension {
	return selectext.Extension{Owner: Owner, Selections: []selectext.Selection{
		{Kind: FilegroupKind, Type: "filegroup", Naming: selectext.DatabaseWide},
		{Kind: FunctionKind, Type: "partition_function", Naming: selectext.DatabaseWide},
		{Kind: SchemeKind, Type: "partition_scheme", Naming: selectext.DatabaseWide},
	}}
}
