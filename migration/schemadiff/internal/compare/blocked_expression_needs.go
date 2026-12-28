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

// calledFunctions keeps each function an expression of owner calls
// ([neededWalk.expressionsOf]), every overload of its name. It serves a read
// that recorded no dependencies, where the name in the text is all there is,
// and the arguments in it do not say which overload they reach. The server
// refuses to drop a function while such an expression depends on it:
// CockroachDB v26.4.1 refuses each one with SQLSTATE 2BP01 and records none
// of them in pg_depend.
func (w *neededWalk) calledFunctions(owner keptTable) {
	var calls []expressionCall
	for _, text := range w.expressionsOf(owner) {
		calls = append(calls, expressionCalls(text, w.dialect)...)
	}
	if len(calls) == 0 {
		return
	}
	names := routineNamesOf(w.dialect)
	for _, function := range w.database.Functions {
		if slices.ContainsFunc(calls, func(call expressionCall) bool { return call.calls(function, names) }) {
			w.holdFunction(owner, function, w.needs.called)
		}
	}
}

// expressionsOf is the text of each column default, generated column, check
// constraint and index of owner, in scope or out of it, and of each
// expression a captured value of owner holds, such as a policy's
// ([schemaext.ExpressionHolder]). An index gives its definition, which holds
// its key expressions and its predicate, and its predicate, for a read whose
// definition leaves it out.
func (w *neededWalk) expressionsOf(owner keptTable) []string {
	var texts []string
	for _, column := range owner.table.Columns {
		for _, text := range []*string{column.ColumnDefault, column.GeneratedExpression} {
			if text != nil {
				texts = append(texts, *text)
			}
		}
	}
	if owner.columnsOnly {
		return texts
	}
	for _, constraint := range slices.Concat(w.database.Constraints, w.database.OutOfScope.Constraints) {
		if strings.EqualFold(constraint.Type, "CHECK") && constraint.CheckClause != nil && w.owns(owner, constraint.Schema, constraint.TableName) {
			texts = append(texts, *constraint.CheckClause)
		}
	}
	for _, index := range slices.Concat(w.database.Indexes, w.database.OutOfScope.Indexes) {
		if w.owns(owner, index.Schema, index.TableName) {
			texts = append(texts, index.Definition, index.Condition)
		}
	}
	return append(texts, w.heldExpressions(owner)...)
}

// heldExpressions is the text of each expression a captured value on owner
// holds.
func (w *neededWalk) heldExpressions(owner keptTable) []string {
	var texts []string
	for _, ref := range w.database.FeatureObjects.Refs() {
		if ref.Parent.Source == "" || !w.owns(owner, ref.Schema.Source, ref.Parent.Source) {
			continue
		}
		object, found, err := w.database.FeatureObjects.Get(ref)
		if err != nil || !found {
			continue
		}
		if holder, ok := object.Value.(schemaext.ExpressionHolder); ok {
			texts = append(texts, holder.Expressions()...)
		}
	}
	return texts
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

// definedDomains are the objects of objects that define a domain.
func definedDomains(objects schemaext.Objects) []definedDomain {
	var domains []definedDomain
	for _, defined := range definedTypes(objects) {
		if defined.ID.Kind == objectidentity.KindDomain {
			domains = append(domains, defined)
		}
	}
	return domains
}

// definedTypes are the objects of objects that define a type, as
// [schemaext.TypeDefiner] reports it, so no owner is named here.
func definedTypes(objects schemaext.Objects) []definedDomain {
	var types []definedDomain
	for _, ref := range objects.Refs() {
		object, found, err := objects.Get(ref)
		if err != nil || !found {
			continue
		}
		if definer, ok := object.Value.(schemaext.TypeDefiner); ok {
			types = append(types, definedDomain{DefinedType: definer.DefinedType(ref), ref: ref})
		}
	}
	return types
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

// schemamodelDefinedTypeNames are the names of the types the feature objects
// of desired define: domains, composite types and range types.
func schemamodelDefinedTypeNames(desired *schemamodel.Database) []string {
	if desired == nil {
		return nil
	}
	var names []string
	for _, defined := range schemaext.DefinedTypes(desired.FeatureObjects) {
		names = append(names, defined.ID.Name.Source)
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
