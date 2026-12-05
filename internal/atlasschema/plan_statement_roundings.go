package atlasschema

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
)

// withStatementRoundings reads the plan's statements as they will run, with
// the dialect's parser ([roundingscan.FromStatements]), against current, the
// schema the target holds, and adds to Roundings each column type change they
// make that would alter a stored value and that no record already covers.
//
// The records are what the plan's own comparison wrote, but anyone can remove
// one, and a removed record read as a plan computed with the request to round
// values. So the statements decide which columns are read, and the request is
// [PlanFile.ValueRoundingAllowed]: with it, nothing is added and each such
// change is warned of instead. A statement that alters a table in a form the
// parser cannot read, with a word that can change a column type, refuses the
// plan unless the request was made.
func (p PlanFile) withStatementRoundings(ctx context.Context, current *catalog.Database, info catalog.ServerInfo) (PlanFile, error) {
	derived, err := roundingscan.FromStatements(info.Dialect, p.StatementSQL(), heldColumns(current, info, p.PlacedSchema))
	if p.ValueRoundingAllowed {
		roundingscan.Warn(ctx, info.Dialect, derived)
		return p, nil
	}
	if err != nil {
		return PlanFile{}, fmt.Errorf("%w. Compute the plan again, with the request to round stored values "+
			"if they should change", err)
	}
	recorded := slices.Clone(p.Roundings)
	for _, change := range derived {
		if slices.ContainsFunc(p.Roundings, func(record PlanRounding) bool { return covers(record, change) }) {
			continue
		}
		recorded = append(recorded, PlanRounding{
			Table: change.Table, Column: change.Column, HeldType: change.HeldType,
			DeclaredType: change.DeclaredType, Temporal: change.Temporal,
		})
	}
	p.Roundings = recorded
	return p, nil
}

// covers reports whether record names the column of change: the same column,
// and the same table, whose schema counts only where both name one.
func covers(record PlanRounding, change roundingscan.Change) bool {
	recordTable, recordOK := tableref.Parse(record.Table)
	changeTable, changeOK := tableref.Parse(change.Table)
	return recordOK && changeOK && record.Column == change.Column && recordTable.Name == changeTable.Name &&
		(!recordTable.Qualified || !changeTable.Qualified || recordTable.Schema == changeTable.Schema)
}

// heldColumns answers the type current holds for a column a statement names,
// and names the table as the statement does, which is how the scan reaches it.
// A table the statement does not qualify is the one in placed, the schema the
// plan placed its unqualified names in, or in the connection's default schema
// where the plan records none. Names compare exactly: the statements quote
// them as the catalog spells them.
func heldColumns(current *catalog.Database, info catalog.ServerInfo, placed string) roundingscan.HeldColumn {
	unqualified := placed
	if unqualified == "" {
		unqualified = info.IdentifierSemantics.DefaultSchema
	}
	return func(ref tableref.Ref, column string) (string, string, bool) {
		schema, name := unqualified, ref.Name
		if ref.Qualified {
			schema, name = ref.Schema, catalog.QualifyTableName(ref.Schema, ref.Name)
		}
		for _, table := range current.Tables {
			if table.Name != ref.Name || table.Schema != "" && table.Schema != schema {
				continue
			}
			for _, held := range table.Columns {
				if held.Name == column {
					return name, held.RawType(), true
				}
			}
		}
		return "", "", false
	}
}
