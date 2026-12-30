package goschematogo

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

func refuseDeferrableForeignKeys(db *schemamodel.Database) error {
	for _, field := range db.Fields {
		if field.Foreign != "" && field.Deferrable {
			if field.ForeignKeyName != "" {
				return deferrableForeignKeyError(field.ForeignKeyName)
			}
			return deferrableForeignKeyError(field.StructName + "." + field.Name)
		}
	}
	for _, constraint := range db.Constraints {
		if schemaprep.IsForeignKeyConstraint(constraint) && constraint.Deferrable {
			if constraint.Name != "" {
				return deferrableForeignKeyError(constraint.Name)
			}
			return deferrableForeignKeyError(constraint.Table)
		}
	}
	return nil
}

func deferrableForeignKeyError(name string) error {
	return fmt.Errorf("%w: foreign key %q defers its check, which a Go annotation cannot represent", ptaherr.ErrUnsupportedFeature, name)
}

// indexesDeclared puts each catalog key that the Go directive can express
// into its fields/ops form, and refuses keys that would change on replay.
func indexesDeclared(db *schemamodel.Database) (*schemamodel.Database, error) {
	out := *db
	out.Indexes = slices.Clone(db.Indexes)
	for i, index := range db.Indexes {
		if len(index.Parts) == 0 {
			continue
		}
		fields, operator, err := representableIndexParts(index)
		if err != nil {
			return nil, err
		}
		out.Indexes[i].Fields, out.Indexes[i].Operator = fields, operator
	}
	return &out, nil
}

func representableIndexParts(index schemamodel.Index) ([]string, string, error) {
	fields := make([]string, len(index.Parts))
	operator := index.Parts[0].Operator
	if operator == "" {
		operator = index.Operator
	}
	for i, part := range index.Parts {
		if reason := unsupportedIndexPart(part, index.Operator, operator); reason != "" {
			return nil, "", fmt.Errorf("%w: index %q has a key %d (%q) with %s, which a Go annotation cannot represent",
				ptaherr.ErrUnsupportedFeature, index.Name, i+1, part.Name, reason)
		}
		fields[i] = part.Name
	}
	return fields, operator, nil
}

func unsupportedIndexPart(part schemamodel.IndexPart, indexOperator, commonOperator string) string {
	switch {
	case part.Collation != "" || part.Sharding != "":
		return "a COLLATE, a HASH or an ASC of its own"
	case part.Expr == "" && part.Name == "":
		return "a missing expression or column"
	case part.Expr != "" && part.Prefix != "":
		return "a prefix on an expression"
	case strings.Contains(part.Name, ",") || strings.TrimSpace(part.Name) != part.Name:
		return "a column name containing a comma or leading or trailing whitespace"
	case part.NullsOrder != "":
		return "explicit NULLS ordering"
	case part.Operator == "" && indexOperator != commonOperator || part.Operator != "" && part.Operator != commonOperator:
		return "a per-key operator class"
	}
	return ""
}
