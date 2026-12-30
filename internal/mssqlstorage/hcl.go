package mssqlstorage

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
)

// The HCL blocks of a partition function and a partition scheme, as Atlas's
// public documentation of SQL Server partitioning spells them.
const (
	functionBlock = "partition_function"
	schemeBlock   = "partition_scheme"
)

// HCL is the owner's extension of the HCL frontend: the top-level
// `partition_function` and `partition_scheme` blocks.
//
//	partition_function "pf" {
//	  input  = int
//	  range  = RIGHT
//	  values = ["100", "200"]
//	}
//	partition_scheme "ps" {
//	  partition  = partition_function.pf
//	  filegroups = ["fg_a", "fg_b", "PRIMARY"]
//	}
//
// The blocks follow Atlas's public documentation of SQL Server partitioning:
// `range` is LEFT when the block leaves it out, `values` are the boundary
// values as strings, and `filegroups` names one filegroup per partition, so
// it holds one more entry than the function has values. Both objects belong
// to the database, so the blocks take one label and no schema.
//
// Its claim is that every HCL document describes the partition functions and
// schemes of the database. The comparison holds a kind to that claim only
// where the document declares at least one object of it (see
// [CompareService]), so a document without such a block leaves the
// database's functions and schemes unmanaged. It claims nothing about
// filegroups: the format has no filegroup block, so a document leaves the
// database's filegroups as they are.
func HCL() hclext.Extension {
	return hclext.Extension{
		Owner: Owner,
		Kinds: []schemaext.Kind{FunctionKind, SchemeKind},
		Blocks: []hclext.Block{
			{Site: hclext.TopLevel, Type: functionBlock, Naming: hclext.SchemaAndName, Attributes: []hclext.Attribute{
				{Name: "input", Kind: hclext.TypeName}, {Name: "range", Kind: hclext.Text}, {Name: "values", Kind: hclext.TextList},
			}},
			{Site: hclext.TopLevel, Type: schemeBlock, Naming: hclext.SchemaAndName, Attributes: []hclext.Attribute{
				{Name: "partition", Kind: hclext.Ref, Refers: functionBlock}, {Name: "filegroups", Kind: hclext.TextList},
			}},
		},
		Decoder:  hclDecoder{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return HCLCoverage() },
		Encoder:  hclEncoder{},
	}
}

// HCLCoverage is what every HCL document claims by its format: complete
// knowledge of the partition functions and schemes, the two kinds its blocks
// declare. A document has no filegroup block, so it claims nothing of them.
func HCLCoverage() (schemaext.Coverage, error) {
	return storageCoverage(func(kind schemaext.Kind) bool { return kind == FunctionKind || kind == SchemeKind })
}
func storageCoverage(includes func(schemaext.Kind) bool) (schemaext.Coverage, error) {
	codecs := modelCodecs()
	owned := make([]schemaext.OwnedCodec, 0, 2)
	for _, codec := range codecs {
		kind := codec.Prototype.Kind()
		if codec.Representation == schemaext.Desired && includes(kind) {
			owned = append(owned, schemaext.OwnedCodec{Owner: Owner, Codec: codec})
		}
	}
	if len(owned) == 0 {
		return schemaext.Coverage{}, nil
	}
	registry, err := schemaext.NewRegistry(owned...)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	kinds := make([]schemaext.KindCoverage, 0, len(owned))
	for _, model := range registry.Definitions() {
		kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})})
	}
	return schemaext.NewCoverage(schemaext.Desired, kinds, nil)
}

// hclDecoder reads the partition blocks of one document.
type hclDecoder struct{}

// DecodeHCL declares one function or scheme for each block. A scheme whose
// function the document declares names one filegroup per partition of that
// function, as the format requires; one whose function the document does not
// declare is checked against the function when the plan compares it.
func (hclDecoder) DecodeHCL(ctx context.Context, request hclext.Request) (hclext.Result, error) {
	functions := make(map[string]PartitionFunction)
	for _, claim := range request.Claims {
		if claim.Block == functionBlock {
			function, err := hclFunction(claim)
			if err == nil {
				functions[loose(function.Name)] = function
			}
		}
	}
	declarations := make([]hclext.Declaration, 0, len(request.Claims))
	var declaredObjects schemaext.Objects
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return hclext.Result{}, err
		}
		if strings.TrimSpace(claim.Schema) != "" {
			return hclext.Result{}, &hclext.ClaimError{Claim: i,
				Err: fmt.Errorf("%s %q names schema %q; a SQL Server %s belongs to the database and takes no schema", claim.Block, claim.Name, claim.Schema, label(claim.Block))}
		}
		var object schemaext.Object
		switch claim.Block {
		case functionBlock:
			function, err := hclFunction(claim)
			if err != nil {
				return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
			}
			object = DeclaredFunction(DesiredFunction(function))
		case schemeBlock:
			scheme, err := hclScheme(claim, functions)
			if err != nil {
				return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
			}
			object = DeclaredScheme(DesiredScheme(scheme))
		default:
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: fmt.Errorf("%w: block %q is not a SQL Server storage block", schemaext.ErrInvalidValue, claim.Block)}
		}
		var err error
		if declaredObjects, err = declaredObjects.With(object); err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: fmt.Errorf("%s %q is declared twice: %w", claim.Block, claim.Name, err)}
		}
		declarations = append(declarations, hclext.Declaration{Objects: []schemaext.Object{object}})
	}
	return hclext.Result{Declarations: declarations}, nil
}

func label(block string) string {
	if block == schemeBlock {
		return "partition scheme"
	}
	return "partition function"
}

// hclFunction reads one partition_function block.
func hclFunction(claim hclext.Claim) (PartitionFunction, error) {
	input := strings.TrimSpace(claim.Attributes["input"].Text)
	if input == "" {
		return PartitionFunction{}, fmt.Errorf("%s %q requires input, the type of the partitioning column", functionBlock, claim.Name)
	}
	function := PartitionFunction{Name: claim.Name, Input: input, Range: strings.ToUpper(strings.TrimSpace(claim.Attributes["range"].Text))}
	for _, value := range claim.Attributes["values"].Texts {
		function.Values = append(function.Values, boundaryLiteral(value))
	}
	if err := ValidateDesiredFunction(new(DesiredFunction(function))); err != nil {
		return PartitionFunction{}, err
	}
	return function, nil
}

// boundaryLiteral reads one boundary value the format writes as a string
// into the SQL literal the model holds. A number stays bare, so "100" is the
// boundary 100 of an int function. A value that is already a quoted literal,
// such as "N'm'" or "'2024-01-01'", is kept as written. Anything else is
// quoted, so "2024-01-01" is the literal '2024-01-01' a date or a character
// function converts.
func boundaryLiteral(value string) string {
	text := strings.TrimSpace(value)
	if literal(text) {
		return text
	}
	return stringLiteral(value)
}

// hclScheme reads one partition_scheme block. functions are the partition
// functions the document declares, keyed by their loose name.
func hclScheme(claim hclext.Claim, functions map[string]PartitionFunction) (PartitionScheme, error) {
	reference := claim.Attributes["partition"].Reference
	if reference == nil || strings.TrimSpace(reference.Name) == "" {
		return PartitionScheme{}, fmt.Errorf("%s %q requires partition, a reference to its partition_function", schemeBlock, claim.Name)
	}
	if strings.TrimSpace(reference.Schema) != "" {
		return PartitionScheme{}, fmt.Errorf("%s %q names partition function %s.%s; a partition function belongs to the database and takes no schema",
			schemeBlock, claim.Name, reference.Schema, reference.Name)
	}
	scheme := PartitionScheme{Name: claim.Name, Function: reference.Name, Filegroups: claim.Attributes["filegroups"].Texts}
	if function, found := functions[loose(reference.Name)]; found && len(scheme.Filegroups) != len(function.Values)+1 {
		return PartitionScheme{}, fmt.Errorf("%s %q names %d filegroups; its partition function %q has %d partitions, and the scheme names one filegroup for each",
			schemeBlock, claim.Name, len(scheme.Filegroups), function.Name, len(function.Values)+1)
	}
	if err := ValidateDesiredScheme(new(DesiredScheme(scheme))); err != nil {
		return PartitionScheme{}, err
	}
	return scheme, nil
}

// hclEncoder writes the partition functions and schemes of one document.
type hclEncoder struct{}

// EncodeHCL writes one block for each function and scheme, before the types
// and the tables, which a partitioned table names.
//
// A scheme is written with one filegroup for each partition of its function,
// as the format requires, where the document holds the function: the model
// keeps a scheme that maps every partition to one filegroup as that one entry,
// the ALL TO form. Where the document does not hold the function, the scheme
// is written with the filegroups it holds.
//
// The input type is written as an sql() call, the spelling an owner has for a
// type; the reader reads it back as the type it names.
func (hclEncoder) EncodeHCL(ctx context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	functions := make(map[string]PartitionFunction)
	for _, object := range request.Objects {
		if value, ok := object.Value.(*DesiredFunction); ok && value != nil {
			functions[loose(value.Name)] = PartitionFunction(*value)
		}
	}
	blocks := make([]hclext.EncodedBlock, 0, len(request.Objects))
	for _, object := range request.Objects {
		if err := ctx.Err(); err != nil {
			return hclext.EncodeResult{}, err
		}
		switch value := object.Value.(type) {
		case *DesiredFunction:
			if err := ValidateDesiredFunction(value); err != nil {
				return hclext.EncodeResult{}, err
			}
			function := PartitionFunction(*value).Canonical()
			attributes := []hclext.EncodedAttribute{{Name: "input", Value: hclext.Value{Kind: hclext.SQL, Text: function.Input}}}
			if function.Range == "RIGHT" {
				attributes = append(attributes, hclext.EncodedAttribute{Name: "range", Value: hclext.Value{Kind: hclext.String, Text: function.Range}})
			}
			values := make([]string, 0, len(function.Values))
			for _, boundary := range function.Values {
				values = append(values, hclBoundary(boundary))
			}
			attributes = append(attributes, hclext.EncodedAttribute{Name: "values", Value: hclext.Value{Kind: hclext.TextList, Texts: values}})
			blocks = append(blocks, encodedBlock(functionBlock, object, function.Name, attributes))
		case *DesiredScheme:
			if err := ValidateDesiredScheme(value); err != nil {
				return hclext.EncodeResult{}, err
			}
			scheme := PartitionScheme(*value)
			filegroups := scheme.Filegroups
			if function, found := functions[loose(scheme.Function)]; found && len(filegroups) == 1 {
				filegroups = make([]string, len(function.Values)+1)
				for i := range filegroups {
					filegroups[i] = scheme.Filegroups[0]
				}
			}
			blocks = append(blocks, encodedBlock(schemeBlock, object, scheme.Name, []hclext.EncodedAttribute{
				{Name: "partition", Value: hclext.Value{Kind: hclext.Ref, Reference: &hclext.Reference{Kind: functionBlock, Name: scheme.Function}}},
				{Name: "filegroups", Value: hclext.Value{Kind: hclext.TextList, Texts: filegroups}},
			}))
		default:
			return hclext.EncodeResult{}, fmt.Errorf("%w: HCL requires a desired partition function or scheme, got %T", schemaext.ErrInvalidValue, object.Value)
		}
	}
	return hclext.EncodeResult{Blocks: blocks}, nil
}

// hclBoundary writes one boundary value as the string the format holds: a
// number as its digits and any other literal as written, quotes included, so
// reading the string back with [boundaryLiteral] gives the same literal.
func hclBoundary(value string) string { return strings.TrimSpace(value) }

func encodedBlock(block string, object schemaext.Object, name string, attributes []hclext.EncodedAttribute) hclext.EncodedBlock {
	return hclext.EncodedBlock{Type: block, Placement: hclext.BeforeTypes, SchemaRole: hclext.SchemaAddress, Name: name,
		Object: object.Ref, Targets: []string{platform.SQLServer}, Attributes: attributes, Path: block + "." + name}
}
