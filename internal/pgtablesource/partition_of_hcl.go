package pgtablesource

import (
	"fmt"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/sqlident"
)

func memberBlock() hclext.Block {
	return hclext.Block{Site: hclext.TopLevel, Type: "partition", Naming: hclext.SchemaAndName,
		Dialects: []string{platform.Postgres, platform.YugabyteDB}, Unscoped: true,
		Attributes: []hclext.Attribute{{Name: "of", Kind: hclext.Ref, Refers: "table"}},
		Children: []hclext.Child{{Type: "range", Unlabeled: true, Attributes: []hclext.Attribute{
			{Name: "from", Kind: hclext.TextList}, {Name: "to", Kind: hclext.TextList},
		}}}}
}

func hclMember(claim hclext.Claim) (*pgtable.DesiredPartitionMember, error) {
	parent := claim.Attributes["of"].Reference
	if parent == nil || len(claim.Children) != 1 || claim.Children[0].Type != "range" {
		return nil, partitionSyntax("partition requires of and one range block")
	}
	values := claim.Children[0].Attributes
	from, to := values["from"].Texts, values["to"].Texts
	if len(from) == 0 || len(from) != len(to) {
		return nil, partitionSyntax("partition range requires matching nonempty from and to bounds")
	}
	member := &pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{
		ParentSchema: parent.Schema, Parent: parent.Name,
		Bound: "FOR VALUES FROM (" + boundList(from) + ") TO (" + boundList(to) + ")",
	}}
	if err := pgtable.ValidateDesiredPartitionMember(member); err != nil {
		return nil, err
	}
	return member, nil
}

func boundList(values []string) string {
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = sqlident.StringLiteral(value)
	}
	return strings.Join(parts, ", ")
}

func exclusionSpelling(attrs map[string]string, children []hclext.ClaimChild) error {
	if method, ok := attrs["type"]; ok {
		if _, written := attrs["using"]; written {
			return fmt.Errorf("%w: exclude cannot combine type and using", schemaext.ErrInvalidValue)
		}
		attrs["using"] = method
	}
	if len(children) == 0 {
		return nil
	}
	if _, written := attrs["elements"]; written {
		return fmt.Errorf("%w: exclude cannot combine elements and on", schemaext.ErrInvalidValue)
	}
	parts := make([]string, len(children))
	for i, child := range children {
		col := child.Attributes["column"].Reference
		op := child.Attributes["op"].Text
		if col == nil || col.Name == "" || op == "" || strings.Trim(op, "+-*/<>=~!@#%^&|?") != "" || strings.Contains(op, "--") || strings.Contains(op, "/*") {
			return fmt.Errorf("%w: exclude on requires a column and an operator", schemaext.ErrInvalidValue)
		}
		parts[i] = sqlident.BareOrQuoted(platform.Postgres, col.Name) + " WITH " + op
	}
	attrs["elements"] = strings.Join(parts, ", ")
	return nil
}
