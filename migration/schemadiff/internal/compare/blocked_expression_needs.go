package compare

import (
	"cmp"
	"regexp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// regclassLiteral matches a quoted name cast to regclass, as a column default
// names the sequence it draws from: `nextval('db.useq'::regclass)`, and
// `nextval('public.s'::REGCLASS)` on CockroachDB.
var regclassLiteral = regexp.MustCompile(`(?i)'((?:[^']|'')*)'\s*::\s*regclass`)

// defaultSequences keeps each sequence a column default of owner names, which
// PostgreSQL refuses to drop while the default depends on it. A sequence
// another table owns leaves the database with that table, so that table is
// kept instead and returned, so what it needs is kept in turn; one owner
// itself owns stays with owner.
func (w *neededWalk) defaultSequences(owner keptTable) []keptTable {
	var added []keptTable
	for _, column := range owner.table.Columns {
		if column.ColumnDefault == nil {
			continue
		}
		for _, match := range regclassLiteral.FindAllStringSubmatch(*column.ColumnDefault, -1) {
			parts := splitQualifiedName(strings.ReplaceAll(match[1], "''", "'"))
			for _, sequence := range w.database.Sequences {
				if !namesSequence(parts, sequence) {
					continue
				}
				if table, ok := w.holdSequence(owner, sequence); ok {
					added = append(added, table)
				}
			}
		}
	}
	return added
}

// namesSequence reports whether the parts of a regclass literal name
// sequence. A name with no schema is one the search path reaches, which may
// be any schema, so it names a sequence of that name in every schema.
func namesSequence(parts []string, sequence catalog.Sequence) bool {
	name := parts[len(parts)-1]
	if name != sequence.Name {
		return false
	}
	return len(parts) == 1 || sequence.Schema == "" || parts[len(parts)-2] == sequence.Schema
}

// holdSequence keeps sequence because owner needs it: the table that owns it,
// or the sequence itself when no table does. A sequence desired declares by
// name stays in the comparison.
func (w *neededWalk) holdSequence(owner keptTable, sequence catalog.Sequence) (keptTable, bool) {
	if column, owned := tableref.ParseColumn(sequence.OwnedBy); owned {
		return w.holdTable(owner, catalog.QualifyTableName(cmp.Or(column.Schema, sequence.Schema), column.Table))
	}
	key := w.semantics.QualifiedTableIdentityKey(sequence.QualifiedName())
	if _, done := w.needs.sequences[key]; done || w.declaredSequences[w.semantics.TableIdentityKey(sequence.Name)] {
		return keptTable{}, false
	}
	w.needs.sequences[key] = struct{}{}
	w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
		Kind: difftypes.BlockedSequence, Name: sequence.QualifiedName(), BlockedBy: owner.blocker, NeededBy: owner.name,
	})
	return keptTable{}, false
}

// calledFunctions keeps each function a column default, a generated column
// or a check constraint of owner calls, every overload of its name: the
// catalog records no reference from such an expression to the function it
// calls, so the name in the text is all there is, and the arguments in it do
// not say which overload they reach. PostgreSQL refuses to drop a function
// while such an expression depends on it.
func (w *neededWalk) calledFunctions(owner keptTable) {
	texts := w.expressionsOf(owner)
	if len(texts) == 0 {
		return
	}
	for _, function := range w.database.Functions {
		if slices.ContainsFunc(texts, callPattern(function).MatchString) {
			w.holdFunction(owner, function, w.needs.called)
		}
	}
}

// expressionsOf is the text of each column default, generated column and
// check constraint of owner, in scope or out of it.
func (w *neededWalk) expressionsOf(owner keptTable) []string {
	var texts []string
	for _, column := range owner.table.Columns {
		for _, text := range []*string{column.ColumnDefault, column.GeneratedExpression} {
			if text != nil {
				texts = append(texts, *text)
			}
		}
	}
	for _, constraint := range slices.Concat(w.database.Constraints, w.database.OutOfScope.Constraints) {
		if strings.EqualFold(constraint.Type, "CHECK") && constraint.CheckClause != nil && w.owns(owner, constraint.Schema, constraint.TableName) {
			texts = append(texts, *constraint.CheckClause)
		}
	}
	return texts
}

// callPattern matches a call of function in an expression: its name, bare or
// quoted, optionally after its schema, then an opening parenthesis, where no
// identifier character or dot comes before it. A function without a schema
// matches its name after any schema.
func callPattern(function catalog.Function) *regexp.Regexp {
	schema := `[A-Za-z0-9_$"]+`
	if function.Schema != "" {
		schema = identifierPattern(function.Schema)
	}
	return regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9_$".])(?:` + schema + `\s*\.\s*)?` + identifierPattern(function.Name) + `\s*\(`)
}

// columnDomains keeps each domain a column of owner is declared with, which
// PostgreSQL refuses to drop while the column has it.
func (w *neededWalk) columnDomains(owner keptTable) {
	for _, column := range owner.table.Columns {
		if column.DomainName == "" || w.declaredDomains[w.semantics.TableIdentityKey(column.DomainName)] {
			continue
		}
		for _, domain := range definedDomains(w.database.FeatureObjects) {
			if !w.sameDomain(domain.ID, column) {
				continue
			}
			key := domain.ref.Key()
			if _, done := w.needs.domains[key]; done {
				continue
			}
			w.needs.domains[key] = struct{}{}
			w.needs.removals = append(w.needs.removals, difftypes.BlockedRemoval{
				Kind: difftypes.BlockedDomain, Name: catalog.QualifyTableName(domain.ID.Schema.Source, domain.ID.Name.Source),
				BlockedBy: owner.blocker, NeededBy: owner.name,
			})
		}
	}
}

// definedDomain is a feature object that defines a domain: ref is the
// object, and the embedded type the domain it defines.
type definedDomain struct {
	schemaext.DefinedType
	ref objectidentity.ID
}

// definedDomains are the objects of objects that define a domain, as
// [schemaext.TypeDefiner] reports it, so no owner is named here.
func definedDomains(objects schemaext.Objects) []definedDomain {
	var domains []definedDomain
	for _, ref := range objects.Refs() {
		object, found, err := objects.Get(ref)
		if err != nil || !found {
			continue
		}
		definer, ok := object.Value.(schemaext.TypeDefiner)
		if !ok {
			continue
		}
		if defined := definer.DefinedType(ref); defined.ID.Kind == objectidentity.KindDomain {
			domains = append(domains, definedDomain{DefinedType: defined, ref: ref})
		}
	}
	return domains
}

// sameDomain reports whether id is the domain column is declared with. A
// schema either side leaves out matches any.
func (w *neededWalk) sameDomain(id objectidentity.ID, column catalog.Column) bool {
	if w.semantics.TableIdentityKey(id.Name.Source) != w.semantics.TableIdentityKey(column.DomainName) {
		return false
	}
	return id.Schema.Source == "" || column.DomainSchema == "" ||
		w.semantics.TableIdentityKey(id.Schema.Source) == w.semantics.TableIdentityKey(column.DomainSchema)
}

// schemamodelDomainNames are the names of the domains desired declares.
func schemamodelDomainNames(desired *schemamodel.Database) []string {
	if desired == nil {
		return nil
	}
	var names []string
	for _, defined := range schemaext.DefinedTypes(desired.FeatureObjects) {
		if defined.ID.Kind == objectidentity.KindDomain {
			names = append(names, defined.ID.Name.Source)
		}
	}
	return names
}

// schemamodelSequenceNames are the names of the sequences desired declares.
func schemamodelSequenceNames(desired *schemamodel.Database) []string {
	if desired == nil {
		return nil
	}
	names := make([]string, 0, len(desired.Sequences))
	for _, sequence := range desired.Sequences {
		names = append(names, sequence.Name)
	}
	return names
}

// identifierPattern matches name written bare or in double quotes.
func identifierPattern(name string) string {
	quoted := `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	return `(?:` + regexp.QuoteMeta(name) + `|` + regexp.QuoteMeta(quoted) + `)`
}

// splitQualifiedName splits a dot-separated name, any part of which may be
// double-quoted, into its parts, each unquoted.
func splitQualifiedName(name string) []string {
	var parts []string
	var part strings.Builder
	quoted := false
	for i := 0; i < len(name); i++ {
		switch ch := name[i]; {
		case ch == '"' && quoted && i+1 < len(name) && name[i+1] == '"':
			part.WriteByte('"')
			i++
		case ch == '"':
			quoted = !quoted
		case ch == '.' && !quoted:
			parts = append(parts, part.String())
			part.Reset()
		default:
			part.WriteByte(ch)
		}
	}
	return append(parts, part.String())
}
