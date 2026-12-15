package atlasschema

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// withStatementRoundings reads the plan's statements as they will run
// ([roundingscan.FromStatements]) against current, the schema the target
// holds, and puts the column type changes they make that would alter a stored
// value in Roundings, in place of the records the file carries.
//
// The records are what the plan's own comparison wrote, but anyone can edit
// one: a removed record would read as a plan computed with the request to
// round values, and an edited held type would scan with a weaker condition.
// So the statements decide which columns are read, and the catalog what they
// hold. The request is [PlanFile.ValueRoundingAllowed]: with it, the records
// are kept, nothing is read, and each such change is warned of instead. A
// statement whose conversions cannot be read refuses the plan unless the
// request was made.
func (p PlanFile) withStatementRoundings(ctx context.Context, current *catalog.Database, info catalog.ServerInfo) (PlanFile, error) {
	derived, err := roundingscan.FromStatements(info.Dialect, p.StatementSQL(), heldColumns(current, info, p.PlacedSchema),
		heldDomains(current, info))
	if p.ValueRoundingAllowed {
		roundingscan.Warn(ctx, info.Dialect, derived)
		return p, nil
	}
	if err != nil {
		return PlanFile{}, fmt.Errorf("%w. Compute the plan again, with the request to round stored values "+
			"if they should change", err)
	}
	p.Roundings = planRecords(derived)
	return p, nil
}

// planRecords records changes as a plan file does.
func planRecords(changes []roundingscan.Change) []PlanRounding {
	var recorded []PlanRounding
	for _, change := range changes {
		recorded = append(recorded, PlanRounding{
			Table: change.Table, Column: change.Column, HeldType: change.HeldType,
			DeclaredType: change.DeclaredType, Temporal: change.Temporal, Unread: change.Unread,
			Collation: change.Collation, CodePageConversion: change.CodePageConversion,
		})
	}
	return recorded
}

// heldColumns answers the columns current holds that a statement's names can
// mean ([roundingscan.HeldColumn]): each column whose table and column names
// differ from the statement's only in letter case. A table the statement does
// not qualify is the one in placed, the schema the plan placed its
// unqualified names in, or in the connection's default schema where the plan
// records none. The answer names the table as the catalog spells it,
// qualified where the statement qualifies it, which is how the scan reaches
// it.
func heldColumns(current *catalog.Database, info catalog.ServerInfo, placed string) roundingscan.HeldColumn {
	unqualified := placed
	if unqualified == "" {
		unqualified = info.IdentifierSemantics.DefaultSchema
	}
	return func(ref tableref.Ref, column string) []roundingscan.Held {
		if current == nil {
			return nil
		}
		schema := unqualified
		if ref.Qualified {
			schema = ref.Schema
		}
		var matches []roundingscan.Held
		for _, table := range current.Tables {
			if !strings.EqualFold(table.Name, ref.Name) || table.Schema != "" && !strings.EqualFold(table.Schema, schema) {
				continue
			}
			name := table.Name
			if ref.Qualified {
				name = catalog.QualifyTableName(cmp.Or(table.Schema, ref.Schema), table.Name)
			}
			for _, held := range table.Columns {
				if strings.EqualFold(held.Name, column) {
					matches = append(matches, roundingscan.Held{
						Table: name, Column: held.Name, Type: held.RawType(),
						Collation: held.EffectiveCollate, DatabaseCollation: current.CurrentCollate,
					})
				}
			}
		}
		return matches
	}
}

// heldDomains are the domains current holds, each with the base type the
// catalog reads for it, looked up along the search path of info's session
// ([typechange.HeldDomains]), and none for a nil current.
func heldDomains(current *catalog.Database, info catalog.ServerInfo) typechange.Domains {
	if current == nil {
		return typechange.Domains{}
	}
	return typechange.HeldDomains(schemaext.DefinedTypes(current.FeatureObjects), typechange.Session{
		DefaultSchema: info.IdentifierSemantics.DefaultSchema, SearchPath: info.IdentifierSemantics.SearchPath,
		Read: readSchemaNames(current.Schemas),
	})
}

// readSchemaNames are the names of the schemas a database read covers.
func readSchemaNames(schemas []catalog.Schema) []string {
	names := make([]string, 0, len(schemas))
	for _, schema := range schemas {
		names = append(names, schema.Name)
	}
	return names
}

// rescanned is the column type changes whose rows execution reads again right
// before each conversion: the records, or none for a plan computed with the
// request to round values, whose changes run unread. [PlanFile.Execute] and
// [PlanFile.ExecutionPlan] both ask it, so a plan that holds records and the
// request runs the same way on either path.
func (p PlanFile) rescanned() []roundingscan.Change {
	if p.ValueRoundingAllowed {
		return nil
	}
	return roundingChanges(p.Roundings)
}
