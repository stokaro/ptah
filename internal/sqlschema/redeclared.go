package sqlschema

import (
	"cmp"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/rundiag"
)

// Redeclaration is a constraint a document drops by name and then adds again
// under that name with another definition. The later statement is what the
// document declares, which is the server's reading too, so the constraint is
// recorded as it says. A supplemental file that copies a key an ORM's export
// declares in order to change it is the usual source, and the copy goes on
// deciding the key after the export changes it, so the change is reported.
type Redeclaration struct {
	// Kind is the constraint's kind in lower case, such as "foreign key".
	Kind string
	// Table and Name name the constraint as the model records them.
	Table, Name string
	// Changed names the properties the later definition gives another value,
	// in a fixed order, such as "on delete" and "not valid".
	Changed []string
}

// RedeclarationRecord is the run diagnostic for r, read from source.
func RedeclarationRecord(source string, r Redeclaration) rundiag.Record {
	return rundiag.Record{
		Key:  r.Table + "\x00" + r.Name,
		Line: source + ": " + r.String(),
		Attrs: []slog.Attr{
			slog.String("source", source), slog.String("kind", r.Kind), slog.String("table", r.Table),
			slog.String("name", r.Name), slog.String("changed", strings.Join(r.Changed, ", ")),
		},
	}
}

func (r Redeclaration) String() string {
	if slices.Equal(r.Changed, []string{"not valid"}) {
		return fmt.Sprintf("%s %q on table %q is dropped and added again only to allow NOT VALID; "+
			"-- ptah:allow-not-valid CONSTRAINT %q ON %q allows it without declaring the key a second time",
			r.Kind, r.Name, r.Table, r.Name, r.Table)
	}
	return fmt.Sprintf("%s %q on table %q is dropped and added again with another %s; the later declaration decides it",
		r.Kind, r.Name, r.Table, strings.Join(r.Changed, ", "))
}

// rememberDropped keeps the table constraint name names, before a DROP
// removes it, for a later ADD of the name to be compared with.
func (t alterTarget) rememberDropped(name, kind string) {
	if t.document == nil {
		return
	}
	for _, database := range t.databases {
		for _, constraint := range database.Constraints {
			if constraint.StructName == t.structName && constraint.Name == name && (kind == "" || strings.EqualFold(constraint.Type, kind)) {
				if t.document.dropped == nil {
					t.document.dropped = make(map[string]schemamodel.Constraint)
				}
				t.document.dropped[memberName(t.qualified, name)] = constraint
				return
			}
		}
	}
}

// noteRedeclaration reports added when it replaces a constraint the document
// dropped under its name with another definition.
func (t alterTarget) noteRedeclaration(added schemamodel.Constraint) {
	if t.document == nil {
		return
	}
	key := memberName(t.qualified, added.Name)
	dropped, ok := t.document.dropped[key]
	if !ok {
		return
	}
	delete(t.document.dropped, key)
	changed := changedProperties(dropped, added)
	if len(changed) == 0 || t.document.redeclared == nil {
		return
	}
	t.document.redeclared(Redeclaration{
		Kind: strings.ToLower(added.Type), Table: added.Table, Name: added.Name, Changed: changed,
	})
}

// changedProperties names the properties b gives another value than a, with
// the spellings that mean the same -- no ON DELETE clause and NO ACTION, no
// MATCH clause and SIMPLE, DEFERRABLE with no INITIALLY clause and INITIALLY
// IMMEDIATE, no NULLS clause and NULLS DISTINCT, no clause and the
// [impliedOption] it stands for -- read as one.
func changedProperties(a, b schemamodel.Constraint) []string {
	comparisons := []struct {
		name   string
		differ bool
	}{
		{"kind", !strings.EqualFold(a.Type, b.Type)},
		{"columns", !slices.Equal(a.Columns, b.Columns)},
		{"included columns", !slices.Equal(a.IncludeColumns, b.IncludeColumns)},
		{"nulls treatment", nullsDistinct(a.NullsDistinct) != nullsDistinct(b.NullsDistinct)},
		{"without overlaps", a.WithoutOverlaps != b.WithoutOverlaps},
		{"index method", !strings.EqualFold(a.UsingMethod, b.UsingMethod)},
		{"check", strings.TrimSpace(a.CheckExpression) != strings.TrimSpace(b.CheckExpression)},
		{"referenced table", a.ForeignTable != b.ForeignTable},
		{"referenced columns", !slices.Equal(a.ForeignColumnsOrDefault(), b.ForeignColumnsOrDefault())},
		{"period", a.Period != b.Period},
		{"on delete", referentialAction(a.OnDelete) != referentialAction(b.OnDelete)},
		{"on update", referentialAction(a.OnUpdate) != referentialAction(b.OnUpdate)},
		{"match", matchType(a.Match) != matchType(b.Match)},
		{"deferrable", a.Deferrable != b.Deferrable || (a.Deferrable && initially(a.Initially) != initially(b.Initially))},
		{"options", !writtenOptions(a).Equal(writtenOptions(b))},
		{"not enforced", a.NotEnforced != b.NotEnforced},
		{"disabled", a.Disabled != b.Disabled},
		{"not valid", a.NotValid != b.NotValid},
	}
	var changed []string
	for _, comparison := range comparisons {
		if comparison.differ {
			changed = append(changed, comparison.name)
		}
	}
	return changed
}

// impliedOption is an option of a constraint that can be what the server takes
// where no clause is written, as SQL Server takes NONCLUSTERED for UNIQUE.
type impliedOption interface {
	schemaext.Value
	// ImpliedBy reports whether a constraint of constraintType has the option
	// without the clause.
	ImpliedBy(constraintType string) bool
}

// writtenOptions is the options of constraint without those it has anyway. One
// whose value cannot be read stays, and is compared as it is.
func writtenOptions(constraint schemamodel.Constraint) schemaext.Facets {
	options := constraint.Facets
	for _, kind := range constraint.Facets.Kinds() {
		value, _, err := constraint.Facets.Get(kind)
		if err != nil {
			continue
		}
		if implied, ok := value.(impliedOption); ok && implied.ImpliedBy(constraint.Type) {
			options = options.Without(kind)
		}
	}
	return options
}

// nullsDistinct reads a UNIQUE without a NULLS clause as NULLS DISTINCT.
func nullsDistinct(written *bool) bool { return written == nil || *written }

// initially reads a deferrable constraint without an INITIALLY clause as
// INITIALLY IMMEDIATE.
func initially(clause string) string {
	return cmp.Or(strings.ToUpper(strings.TrimSpace(clause)), "IMMEDIATE")
}

func referentialAction(action string) string {
	action = strings.ToUpper(strings.TrimSpace(action))
	if action == "" {
		return "NO ACTION"
	}
	return action
}

func matchType(match string) string {
	match = strings.ToUpper(strings.TrimSpace(match))
	if match == "" {
		return "SIMPLE"
	}
	return match
}
