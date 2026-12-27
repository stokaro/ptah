// Package typecompare compares PostgreSQL domains, composite types and range
// types for the owner of package pgtype. It performs no database access.
package typecompare

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/pgname"
	"ptah.run/internal/pgtypename"
)

// Service compares user types. Its zero value is ready for concurrent use.
//
// A type is identified by its kind, schema and name, so a declaration that
// names no schema and a type the catalog reports in the default schema agree.
// Only what a declaration states is compared: an attribute the catalog
// resolves on its own, such as a range type's operator class, is no
// difference from a declaration that leaves it out. Type spellings are
// compared in the form format_type reports, so `VARCHAR(20)` and
// `character varying(20)` agree.
//
// A domain's CHECK constraints and its default are compared one by one in the
// server's spelling, which a live comparison attaches as
// [pgtype.DesiredDomain.Normalized]: the server stores a parse tree and prints
// it back, so the declaration and the catalog never agree as written
// (stokaro/ptah#1717). An expression the server refused is not what the catalog
// holds, so it differs. A domain that holds no CHECK or no default differs from
// a declaration that states one, whatever a server answered. Where the server
// was asked and did not answer, a domain whose text differs is undecided, and
// where no server was asked the text is not compared.
//
// A composite type's attribute list is compared in order, by case-sensitive
// name, type and collation. A comment is compared only where the target stores
// the kind's comment.
//
// The comparison does not create a type whose presence the read could not
// establish, and reports it undecided instead: CREATE DOMAIN and CREATE TYPE
// have no conditional form. It does not drop a type the desired source did
// not describe or asked to default.
type Service struct{}

// pair is one type's declaration and observation, either missing. Only the
// fields of the model its identity names are set.
type pair struct {
	ref               objectidentity.ID
	desiredDomain     *pgtype.DesiredDomain
	observedDomain    *pgtype.ObservedDomain
	desiredComposite  *pgtype.DesiredComposite
	observedComposite *pgtype.ObservedComposite
	desiredRange      *pgtype.DesiredRange
	observedRange     *pgtype.ObservedRange
}

// declared reports whether the desired side holds the type.
func (p pair) declared() bool {
	return p.desiredDomain != nil || p.desiredComposite != nil || p.desiredRange != nil
}

// held reports whether the current side holds the type.
func (p pair) held() bool {
	return p.observedDomain != nil || p.observedComposite != nil || p.observedRange != nil
}

// CompareObjects returns one change per type that differs, in identity order,
// and counts the types it compared under each kind's change: the ones both
// sides hold, the creations and the drops. A type it leaves alone or cannot
// decide is counted on neither side. Inputs remain unchanged.
func (Service) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if ctx == nil {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if !platform.IsPostgresFamily(request.Target) {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: PostgreSQL user type comparison on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if len(request.Kinds) == 0 || slices.ContainsFunc(request.Kinds, func(kind schemaext.Kind) bool { return !slices.Contains(pgtype.Kinds(), kind) }) {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: unsupported user type comparison kinds", schemaext.ErrInvalidValue)
	}
	if len(request.Requests) != 0 {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: user type comparison accepts no change requests", schemaext.ErrInvalidValue)
	}
	pairs, err := typePairs(request)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired}
	for _, kind := range pgtype.ChangeKinds() {
		result.Counts = append(result.Counts, schemaext.ObjectCount{Kind: kind})
	}
	for _, pair := range pairs {
		if err := ctx.Err(); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		compare(request, pair, &result)
	}
	return result, ctx.Err()
}

func compare(request schemaext.ObjectComparisonRequest, pair pair, result *schemaext.ObjectComparisonResult) {
	kind := schemaext.Kind(pair.ref.Kind)
	changes := changeKind(kind)
	count := &result.Counts[slices.IndexFunc(result.Counts, func(count schemaext.ObjectCount) bool { return count.Kind == changes })]
	switch {
	case !pair.held():
		current := request.Current.Coverage.Lookup(kind, pair.ref)
		if unknown(current) {
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: kind, Subject: pair.ref,
				Reason: fmt.Sprintf("whether the %s exists was not established: %s", pgtype.Label(pair.ref), current.Reason)})
			return
		}
		result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: pair.ref, Value: creation(pair)})
		count.Added++
	case !pair.declared():
		desired := request.Desired.Coverage.Lookup(kind, pair.ref)
		if unknown(desired) || desired.State == schemaext.Defaulted {
			return
		}
		result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: pair.ref, Value: removal(pair)})
		count.Removed++
	default:
		count.Matched++
		if change := difference(request, pair); change != nil {
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: pair.ref, Value: change})
		} else if reason := unanswered(pair); reason != "" {
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: kind, Subject: pair.ref, Reason: reason})
		} else if kept := collationsLeftOut(pair); len(kept) > 0 {
			result.Unmanaged = append(result.Unmanaged, schemaext.UnmanagedObject{Subject: pair.ref,
				Reason: "the declaration leaves out " + strings.Join(kept, " and ") + ", and the plan keeps it"})
		}
	}
}

// collationsLeftOut names each COLLATE clause the catalog holds and the
// declaration of a domain or a composite type does not state.
func collationsLeftOut(pair pair) []string {
	var kept []string
	if pair.desiredDomain != nil && pair.desiredDomain.Collate == "" && pair.observedDomain.Collate != "" {
		kept = append(kept, "COLLATE "+pair.observedDomain.Collate)
	}
	if pair.desiredComposite == nil {
		return kept
	}
	for _, held := range pair.observedComposite.Attributes {
		if held.Collate != "" && slices.ContainsFunc(pair.desiredComposite.Attributes, func(declared pgtype.Attribute) bool {
			return declared.Name == held.Name && declared.Collate == ""
		}) {
			kept = append(kept, "COLLATE "+held.Collate+" of attribute "+held.Name)
		}
	}
	return kept
}

// changeKind is the kind of the changes a type of kind is compared under.
func changeKind(kind schemaext.Kind) schemaext.Kind {
	switch kind {
	case pgtype.DomainKind:
		return pgtype.DomainChangeKind
	case pgtype.CompositeKind:
		return pgtype.CompositeChangeKind
	default:
		return pgtype.RangeChangeKind
	}
}

// creation is the change that creates a declared type.
func creation(pair pair) schemaext.ChangeValue {
	switch schemaext.Kind(pair.ref.Kind) {
	case pgtype.DomainKind:
		return &pgtype.DomainChange{After: pair.desiredDomain}
	case pgtype.CompositeKind:
		return &pgtype.CompositeChange{After: pair.desiredComposite}
	default:
		return &pgtype.RangeChange{After: pair.desiredRange}
	}
}

// removal is the change that drops a type nothing declares.
func removal(pair pair) schemaext.ChangeValue {
	switch schemaext.Kind(pair.ref.Kind) {
	case pgtype.DomainKind:
		return &pgtype.DomainChange{Before: pair.observedDomain}
	case pgtype.CompositeKind:
		return &pgtype.CompositeChange{Before: pair.observedComposite}
	default:
		return &pgtype.RangeChange{Before: pair.observedRange}
	}
}

// difference is the change of a type both sides hold, or nil where they
// agree.
func difference(request schemaext.ObjectComparisonRequest, pair pair) schemaext.ChangeValue {
	caps, defaultSchema := request.Capabilities, request.Identifiers.DefaultSchema
	switch schemaext.Kind(pair.ref.Kind) {
	case pgtype.DomainKind:
		if differs := domainDifferences(caps, defaultSchema, pair.desiredDomain, pair.observedDomain); len(differs) > 0 {
			return &pgtype.DomainChange{Before: pair.observedDomain, After: pair.desiredDomain, Differs: differs}
		}
	case pgtype.CompositeKind:
		declared, held := pair.desiredComposite, pair.observedComposite
		var differs []string
		var added []pgtype.Attribute
		var removed []string
		if !attributesEqual(declared.Attributes, held.Attributes, defaultSchema) {
			differs = append(differs, pgtype.DiffAttributes)
			if !retyped(declared.Attributes, held.Attributes, defaultSchema) {
				added, removed = pgtype.AttributeDelta(declared.Attributes, held.Attributes)
			}
		}
		differs = commentDifference(differs, caps, capability.TypeComments, declared.Comment, held.Comment)
		if len(differs) > 0 {
			return &pgtype.CompositeChange{Before: held, After: declared, Differs: differs, Added: added, Removed: removed}
		}
	default:
		if differs := rangeDifferences(caps, defaultSchema, pair.ref, pair.desiredRange, pair.observedRange); len(differs) > 0 {
			return &pgtype.RangeChange{Before: pair.observedRange, After: pair.desiredRange, Differs: differs}
		}
	}
	return nil
}

// domainDifferences compares a domain's base type, its collation, its NOT NULL,
// its CHECK constraints, its default and its comment, sorted.
//
// The comparison is deliberately one-directional for a CHECK, a default and a
// collation: a declaration that states none is not read as a request to remove
// the ones the catalog holds. Adopting Ptah over an existing database would
// otherwise drop constraints nobody asked about.
func domainDifferences(caps capability.Capabilities, defaultSchema string, declared *pgtype.DesiredDomain, held *pgtype.ObservedDomain) []string {
	var differs []string
	if !pgtypename.Same(declared.BaseType, held.BaseType, defaultSchema) {
		differs = append(differs, pgtype.DiffBaseType)
		// The domain is created again as declared, so what the declaration
		// leaves out goes.
		if declared.Collate == "" && held.Collate != "" {
			differs = append(differs, pgtype.DiffCollate)
		}
	}
	if !pgtype.SameCollation(declared.Collate, held.Collate, held.Collation) {
		differs = append(differs, pgtype.DiffCollate)
	}
	if declared.NotNull != held.NotNull {
		differs = append(differs, pgtype.DiffNotNull)
	}
	if checksDiffer(declared, held) {
		differs = append(differs, pgtype.DiffCheck)
	}
	if defaultDiffers(declared, held) {
		differs = append(differs, pgtype.DiffDefault)
	}
	differs = commentDifference(differs, caps, capability.DomainComments, declared.Comment, held.Comment)
	slices.Sort(differs)
	return differs
}

// checksDiffer reports whether the catalog holds other constraints than a
// declaration that states some. A name the declaration gives is compared
// without a server, since a name has one spelling.
//
// A read that could not enumerate the constraints holds them joined, where a
// false difference is better than silence.
func checksDiffer(declared *pgtype.DesiredDomain, held *pgtype.ObservedDomain) bool {
	switch {
	case len(declared.Checks) == 0:
		return false
	case held.Check == "" && len(held.Checks) == 0:
		return true
	case !answered(declared):
		return len(held.Checks) > 0 && !checksNamed(declared.Checks, held.Checks)
	case len(held.Checks) == 0:
		return declared.Observed().Check != held.Check
	}
	return textDiffers(declared, held)
}

// textDiffers reports whether held has other constraints than a declaration
// that states some, by the text declared has for each.
func textDiffers(declared *pgtype.DesiredDomain, held *pgtype.ObservedDomain) bool {
	if len(declared.Checks) == 0 {
		return false
	}
	dropped, added := (&pgtype.DomainChange{Before: held, After: declared}).CheckDelta("")
	return len(dropped)+len(added) > 0
}

// checksNamed reports whether held has as many constraints as declared, among
// them one under each name declared gives.
func checksNamed(declared, held []pgtype.DomainCheck) bool {
	return len(declared) == len(held) && !slices.ContainsFunc(declared, func(check pgtype.DomainCheck) bool {
		return check.Name != "" && !slices.ContainsFunc(held, func(candidate pgtype.DomainCheck) bool { return candidate.Name == check.Name })
	})
}

// defaultDiffers reports whether the catalog holds another default than a
// declaration that states one.
func defaultDiffers(declared *pgtype.DesiredDomain, held *pgtype.ObservedDomain) bool {
	switch {
	case declared.Default == "" && (declared.DefaultExpr == "" || strings.EqualFold(strings.TrimSpace(declared.DefaultExpr), "NULL")):
		// DEFAULT NULL is no default, and the catalog records none.
		return false
	case held.Default == "":
		return !answered(declared) || declared.Normalized.Default != pgtype.NormalizedExpression{}
	case !answered(declared):
		return false
	default:
		return declared.Normalized.Default.SQL != held.Default
	}
}

// answered reports whether a server spelled or refused the declaration's
// expressions.
func answered(declared *pgtype.DesiredDomain) bool {
	return declared.Normalized != nil && declared.Normalized.Unanswered == ""
}

// unanswered is why a domain that reads as unchanged is not known to be: the
// server was asked for its CHECK constraints and its default and did not answer,
// and the catalog holds other text than the declaration.
func unanswered(pair pair) string {
	declared, held := pair.desiredDomain, pair.observedDomain
	if declared == nil || declared.Normalized == nil || declared.Normalized.Unanswered == "" {
		return ""
	}
	asDeclared := declared.Copy()
	asDeclared.Normalized = nil
	predicted := asDeclared.Observed()
	if !textDiffers(asDeclared, held) && (predicted.Default == "" || predicted.Default == held.Default) {
		return ""
	}
	return "whether its CHECK constraints and its default are the declared ones was not established: " + declared.Normalized.Unanswered
}

// rangeDifferences compares a range type's subtype, each optional attribute
// the declaration states or clears, and its comment, sorted. The server drops
// the modifier of a subtype, so numeric(10) over a catalog that reports
// numeric is the same range type.
//
// Optional attributes compare decoded PostgreSQL references, preserving quoted
// case and schema qualifiers while resolving the implicit pg_catalog namespace. A declaration that
// leaves one out says nothing about it: the catalog always resolves an
// operator class, and a range carrying a SUBTYPE_DIFF its author never heard
// of is not rebuilt without it. One the declaration clears differs from a
// catalog that holds one (stokaro/ptah#2223).
func rangeDifferences(caps capability.Capabilities, defaultSchema string, ref objectidentity.ID, declared *pgtype.DesiredRange, held *pgtype.ObservedRange) []string {
	var differs []string
	if !pgtypename.SameWithoutModifier(declared.Subtype, held.Subtype, defaultSchema) {
		differs = append(differs, pgtype.DiffSubtype)
	}
	for _, attribute := range pgtype.RangeAttributes() {
		stated := strings.TrimSpace(declared.Attribute(attribute))
		if stated == "" && !declared.Clears(attribute) {
			continue
		}
		if attribute == pgtype.RangeMultirangeTypeName {
			if !sameMultirange(stated, held.MultirangeTypeName, ref, defaultSchema) {
				differs = append(differs, attribute)
			}
			continue
		}
		if pgtypename.Reference(stated) != pgtypename.Reference(held.Attribute(attribute)) {
			differs = append(differs, attribute)
		}
	}
	differs = commentDifference(differs, caps, capability.TypeComments, declared.Comment, held.Comment)
	slices.Sort(differs)
	return differs
}

// sameMultirange reports whether stated names the multirange type the catalog
// holds for the range type ref names. held is empty where that type has the name
// PostgreSQL gives it, in the schema of the range type, and pg_dump states that
// name too.
func sameMultirange(stated, held string, ref objectidentity.ID, defaultSchema string) bool {
	if held == "" {
		held = pgtypename.Spell(pgtype.AuthoredSchema(ref), pgname.Multirange(ref.Name.Source))
	}
	return stated == "" || pgtypename.Same(stated, held, defaultSchema)
}

// commentDifference adds the comment to differs where the target stores the
// kind's comment and the two differ. Surrounding whitespace is not part of a
// comment. Everywhere else the reader reports no comment whatever was
// written, so a declared one would be a difference no plan can close
// (stokaro/ptah#3627).
func commentDifference(differs []string, caps capability.Capabilities, key capability.Capability, declared, held string) []string {
	if caps.Has(key) && strings.TrimSpace(declared) != strings.TrimSpace(held) {
		return append(differs, pgtype.DiffComment)
	}
	return differs
}

// attributesEqual preserves attribute boundaries and catalog case. Quoted
// names can contain spaces and commas, so joined text is not an identity.
func attributesEqual(declared, held []pgtype.Attribute, defaultSchema string) bool {
	return slices.EqualFunc(declared, held, func(a, b pgtype.Attribute) bool {
		return pgtype.SameAttribute(a, b, defaultSchema)
	})
}

// retyped reports an attribute both lists hold that is no longer the same one,
// which ALTER TYPE does not change on a type a column uses.
func retyped(declared, held []pgtype.Attribute, defaultSchema string) bool {
	return slices.ContainsFunc(declared, func(a pgtype.Attribute) bool {
		return slices.ContainsFunc(held, func(b pgtype.Attribute) bool {
			return a.Name == b.Name && !pgtype.SameAttribute(a, b, defaultSchema)
		})
	})
}

// unknown reports knowledge that establishes neither presence nor absence.
func unknown(knowledge schemaext.Knowledge) bool {
	return knowledge.State == schemaext.Uninspected || knowledge.State == schemaext.Unrepresentable
}

// typePairs pairs declarations with observations by identity, ordered by
// identity. A declaration among the observations, or the reverse, is refused.
func typePairs(request schemaext.ObjectComparisonRequest) ([]pair, error) {
	pairs := make(map[objectidentity.Key]*pair)
	for _, side := range []struct {
		state          schemaext.ObjectState
		representation schemaext.Representation
	}{{request.Desired, schemaext.Desired}, {request.Current, schemaext.Observed}} {
		objects, err := side.state.Objects.All()
		if err != nil {
			return nil, err
		}
		for _, object := range objects {
			if err := pgtype.ValidateRef(object.Ref); err != nil {
				return nil, err
			}
			entry := pairs[object.Ref.Key()]
			if entry == nil {
				entry = &pair{ref: object.Ref}
				pairs[object.Ref.Key()] = entry
			}
			if err := capture(entry, object.Value, side.representation); err != nil {
				return nil, err
			}
		}
	}
	result := make([]pair, 0, len(pairs))
	for _, key := range slices.SortedFunc(maps.Keys(pairs), func(a, b objectidentity.Key) int {
		return schemaext.CompareRefs(pairs[a].ref, pairs[b].ref)
	}) {
		result = append(result, *pairs[key])
	}
	return result, nil
}

// capture records one operand of entry, refusing a value of another model
// than its identity names, or of the other representation.
func capture(entry *pair, value schemaext.Value, representation schemaext.Representation) error {
	if value == nil || value.Kind() != schemaext.Kind(entry.ref.Kind) {
		return fmt.Errorf("%w: unexpected user type operand %T for %s", schemaext.ErrInvalidValue, value, entry.ref)
	}
	declaredSide := representation == schemaext.Desired
	switch typed := value.(type) {
	case *pgtype.DesiredDomain:
		entry.desiredDomain = typed
		return placed(entry, declaredSide, true, pgtype.ValidateDesiredDomain(typed))
	case *pgtype.DesiredComposite:
		entry.desiredComposite = typed
		return placed(entry, declaredSide, true, pgtype.ValidateDesiredComposite(typed))
	case *pgtype.DesiredRange:
		entry.desiredRange = typed
		return placed(entry, declaredSide, true, pgtype.ValidateDesiredRange(typed))
	case *pgtype.ObservedDomain:
		entry.observedDomain = typed
		return placed(entry, declaredSide, false, pgtype.ValidateObservedDomain(typed))
	case *pgtype.ObservedComposite:
		entry.observedComposite = typed
		return placed(entry, declaredSide, false, pgtype.ValidateObservedComposite(typed))
	case *pgtype.ObservedRange:
		entry.observedRange = typed
		return placed(entry, declaredSide, false, pgtype.ValidateObservedRange(typed))
	default:
		return fmt.Errorf("%w: unexpected user type operand %T for %s", schemaext.ErrInvalidValue, value, entry.ref)
	}
}

// placed refuses a declaration among the observations and the reverse, and
// otherwise answers the operand's own validation.
func placed(entry *pair, declaredSide, declaration bool, valid error) error {
	switch {
	case declaration && !declaredSide:
		return fmt.Errorf("%w: a %s declaration among the observations: %s", schemaext.ErrInvalidValue, pgtype.Label(entry.ref), entry.ref)
	case !declaration && declaredSide:
		return fmt.Errorf("%w: a %s observation among the declarations: %s", schemaext.ErrInvalidValue, pgtype.Label(entry.ref), entry.ref)
	default:
		return valid
	}
}
