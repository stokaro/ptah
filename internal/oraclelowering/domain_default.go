package oraclelowering

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/oratype"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/storedexpr"
)

// withoutDomainDefaults takes the default off each declared column whose domain
// has the same one, and returns desired where neither side has a domain. Oracle
// gives the column the domain's default and refuses a statement that states one
// again, ORA-11501 and ORA-11517, and a read reports such a column with no
// default of its own. The default is compared with the one the schema declares
// for the domain and with the one the database holds, since a comparison plans
// no change of a domain's default.
func withoutDomainDefaults(desired *schemamodel.Database, current *catalog.Database, account string) (*schemamodel.Database, error) {
	defaults := make(map[string][]string)
	if current != nil {
		if err := collectDefaults(defaults, current.FeatureObjects); err != nil {
			return nil, err
		}
	}
	if err := collectDefaults(defaults, desired.FeatureObjects); err != nil {
		return nil, err
	}
	if len(defaults) == 0 {
		return desired, nil
	}
	lowered := *desired
	lowered.Fields = slices.Clone(lowered.Fields)
	for i, field := range desired.Fields {
		own := defaultText(field.Default, field.DefaultExpr)
		if own != "" && slices.ContainsFunc(defaults[storedType(field.Type)], func(domain string) bool {
			return sameDefault(own, domain, account)
		}) {
			lowered.Fields[i].Default, lowered.Fields[i].DefaultSet, lowered.Fields[i].DefaultExpr = "", false, ""
		}
	}
	return &lowered, nil
}

// sameDefault reports two spellings of one default. The catalog names the
// account of a sequence or a function, which a declaration may leave out. A
// source may read the 5 of a column as a text, since the type of the column is
// a name to it, and the 5 of the domain as a number.
func sameDefault(left, right, account string) bool {
	left, right = sqlqualifier.Expression(left, platform.Oracle, account), sqlqualifier.Expression(right, platform.Oracle, account)
	leftValue, leftConstant := constant(left)
	rightValue, rightConstant := constant(right)
	if leftConstant && rightConstant {
		return leftValue == rightValue
	}
	return storedexpr.Compare(left, right, platform.Oracle) == storedexpr.Same
}

// constant is the value of a number, or of a quoted text with each quote in it
// still doubled.
func constant(text string) (value string, ok bool) {
	if defaultlit.IsSQLLiteral(text) {
		return text[1 : len(text)-1], true
	}
	return text, defaultlit.IsPlainNumber(text)
}

// collectDefaults adds the default of each domain among objects under the
// stored name of the domain.
func collectDefaults(defaults map[string][]string, objects schemaext.Objects) error {
	for _, ref := range objects.Refs() {
		if ref.Kind != objectidentity.Kind(oratype.DomainKind) {
			continue
		}
		object, _, err := objects.Get(ref)
		if err != nil {
			return err
		}
		name := storedType(oratype.QualifiedName(ref))
		switch domain := object.Value.(type) {
		case *oratype.DesiredDomain:
			defaults[name] = append(defaults[name], defaultText(domain.Default, domain.DefaultExpr))
		case *oratype.ObservedDomain:
			defaults[name] = append(defaults[name], domain.Default)
		}
	}
	return nil
}

// storedType is a type name as the catalog stores it, each part folded unless
// it is quoted.
func storedType(name string) string {
	parts := sqlident.SplitQualified(strings.TrimSpace(name))
	for i, part := range parts {
		parts[i] = sqlident.StoredName(platform.Oracle, part)
	}
	return strings.Join(parts, "\x00")
}

// defaultText is the default a declaration writes: the expression where it
// states one, and otherwise the literal, quoted where it is a text.
func defaultText(literal, expression string) string {
	if expression != "" || literal == "" {
		return expression
	}
	return defaultlit.Render(literal, sqlident.StringLiteral)
}
