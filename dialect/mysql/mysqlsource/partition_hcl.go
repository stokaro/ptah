package mysqlsource

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

func partitionBlock() hclext.Block {
	return hclext.Block{Site: hclext.InTable, Type: "partition", Dialects: mysqlschema.Targets(),
		Attributes: []hclext.Attribute{
			{Name: "type", Kind: hclext.Text}, {Name: "columns", Kind: hclext.Refs, Refers: "column"},
			{Name: "linear", Kind: hclext.Bool}, {Name: "partitions", Kind: hclext.Number},
		},
		Children: []hclext.Child{
			{Type: "by", Unlabeled: true, Attributes: []hclext.Attribute{
				{Name: "column", Kind: hclext.Ref, Refers: "column", Optional: true}, {Name: "expr", Kind: hclext.Text},
			}},
			{Type: "partition", Attributes: []hclext.Attribute{
				{Name: "values_in", Kind: hclext.TextList}, {Name: "values_less_than", Kind: hclext.TextList}, {Name: "comment", Kind: hclext.String},
			}},
		}}
}

type partitionDecoder struct{}

func (partitionDecoder) DecodeHCL(ctx context.Context, r hclext.Request) (hclext.Result, error) {
	result := hclext.Result{Declarations: make([]hclext.Declaration, len(r.Claims))}
	for i, claim := range r.Claims {
		if err := ctx.Err(); err != nil {
			return hclext.Result{}, err
		}
		facets, err := partitionFromHCL(claim)
		if err != nil {
			return hclext.Result{}, &hclext.ClaimError{Claim: i, Err: err}
		}
		result.Declarations[i].Facets = facets
	}
	return result, nil
}

func partitionFromHCL(claim hclext.Claim) (schemaext.Facets, error) {
	var empty schemaext.Facets
	method := strings.ToUpper(claim.Attributes["type"].Text)
	method, linear := strings.CutPrefix(method, "LINEAR ")
	method, columnsOnly := strings.CutSuffix(method, " COLUMNS")
	p := mysqlschema.Partitioning{Method: method, Linear: linear || claim.Attributes["linear"].Bool}
	if attr, ok := claim.Attributes["partitions"]; ok {
		n, err := strconv.ParseUint(attr.Text, 10, 64)
		if err != nil || n == 0 {
			return empty, fmt.Errorf("%w: partitions must be a positive integer", schemaext.ErrInvalidValue)
		}
		p.Count = n
	}
	columns, explicit := claim.Attributes["columns"]
	for _, ref := range columns.References {
		p.Columns = append(p.Columns, ref.Name)
	}
	for _, child := range claim.Children {
		if child.Type == "by" {
			if err := addPartitionKey(&p, child, explicit); err != nil {
				return empty, err
			}
			continue
		}
		definition, err := partitionDefinition(method, child)
		if err != nil {
			return empty, err
		}
		p.Partitions = append(p.Partitions, definition)
	}
	if columnsOnly && (len(p.Columns) == 0 || method != mysqlschema.PartitionRange && method != mysqlschema.PartitionList) {
		return empty, fmt.Errorf("%w: partition COLUMNS requires RANGE or LIST and a column list", schemaext.ErrInvalidValue)
	}
	if err := p.Validate(); err != nil {
		return empty, err
	}
	// Bounds and expressions are SQL in HCL too. Use the same grammar as a SQL file.
	checked, err := mysqlpartition.Parse(mysqlpartition.Clause(p))
	if err != nil {
		return empty, err
	}
	return mysqlschema.WithDesiredPartition(empty, new(mysqlschema.DesiredPartition(checked)))
}

func addPartitionKey(p *mysqlschema.Partitioning, by hclext.ClaimChild, explicit bool) error {
	column := by.Attributes["column"].Reference
	expr := strings.TrimSpace(by.Attributes["expr"].Text)
	switch {
	case explicit:
		return fmt.Errorf("%w: partition cannot mix columns with by blocks", schemaext.ErrInvalidValue)
	case (column == nil) == (expr == ""):
		return fmt.Errorf("%w: partition by requires one column or expression", schemaext.ErrInvalidValue)
	case column != nil:
		if p.Method == mysqlschema.PartitionHash {
			if p.Expr != "" {
				return fmt.Errorf("%w: HASH takes one partition expression", schemaext.ErrInvalidValue)
			}
			p.Expr = mysqlpartition.QuoteName(column.Name)
		} else {
			p.Columns = append(p.Columns, column.Name)
		}
	case p.Expr != "":
		return fmt.Errorf("%w: partition takes one expression", schemaext.ErrInvalidValue)
	default:
		p.Expr = expr
	}
	return nil
}

func partitionDefinition(method string, child hclext.ClaimChild) (mysqlschema.PartitionDefinition, error) {
	d := mysqlschema.PartitionDefinition{Name: child.Name, Comment: child.Attributes["comment"].Text}
	for _, bound := range []struct{ name, method string }{{"values_in", mysqlschema.PartitionList}, {"values_less_than", mysqlschema.PartitionRange}} {
		if v, ok := child.Attributes[bound.name]; ok {
			if method != bound.method {
				return d, fmt.Errorf("%w: partition %s takes %s only for %s", schemaext.ErrInvalidValue, d.Name, bound.name, bound.method)
			}
			d.Values = strings.Join(v.Texts, ", ")
		}
	}
	return d, nil
}

func partitionToHCL(table hclext.TableFacets) (*hclext.EncodedBlock, error) {
	p, err := tablePartition(table.Facets)
	if err != nil || p == nil {
		return nil, err
	}
	b := &hclext.EncodedBlock{Type: "partition", Placement: hclext.WithinTable, Table: &table.Table, Path: "tables." + table.Table.Name + ".partition"}
	b.Attributes = appendString(b.Attributes, "type", p.Method)
	if p.Linear {
		b.Attributes = append(b.Attributes, hclext.EncodedAttribute{Name: "linear", Value: hclext.Value{Kind: hclext.Bool, Bool: true}})
	}
	if p.Count != 0 {
		b.Attributes = append(b.Attributes, hclext.EncodedAttribute{Name: "partitions", Value: hclext.Value{Kind: hclext.Number, Text: strconv.FormatUint(p.Count, 10)}})
	}
	if len(p.Columns) > 0 {
		refs := hclext.Value{Kind: hclext.Refs}
		for _, column := range p.Columns {
			refs.References = append(refs.References, hclext.Reference{Kind: "column", Name: column})
		}
		b.Attributes = append(b.Attributes, hclext.EncodedAttribute{Name: "columns", Value: refs})
	}
	if p.Expr != "" {
		b.Children = append(b.Children, hclext.EncodedChild{Type: "by", Unlabeled: true, Attributes: appendString(nil, "expr", p.Expr)})
	}
	for _, part := range p.Partitions {
		child := hclext.EncodedChild{Type: "partition", Name: part.Name}
		if part.Values != "" {
			name := "values_less_than"
			if p.Method == mysqlschema.PartitionList {
				name = "values_in"
			}
			child.Attributes = []hclext.EncodedAttribute{{Name: name, Value: hclext.Value{Kind: hclext.TextList, Texts: mysqlpartition.BoundValues(part.Values)}}}
		}
		child.Attributes = appendString(child.Attributes, "comment", part.Comment)
		b.Children = append(b.Children, child)
	}
	return b, nil
}
