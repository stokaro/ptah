package pgtypesource

import (
	"fmt"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/lexer"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/pgname"
)

func (t *rangeTokens) createDomain() (sqlext.Value, error) {
	if err := t.words("CREATE", "DOMAIN"); err != nil {
		return sqlext.Value{}, err
	}
	ref, err := t.createdReference()
	if err != nil {
		return sqlext.Value{}, err
	}
	ref.Kind = objectidentity.Kind(pgtype.DomainKind)
	if t.keyword("AS") {
		t.pos++
	}
	base, err := t.declaredType(t.baseTypeBoundary)
	if err != nil {
		return sqlext.Value{}, err
	}
	value := &pgtype.DesiredDomain{BaseType: base}
	seen := make(map[string]bool)
	for t.current().Type != lexer.TokenEOF {
		constraint, err := t.domainConstraintName(ref)
		if err != nil {
			return sqlext.Value{}, err
		}
		clause := strings.ToUpper(t.current().Value)
		if t.keyword("NOT") {
			clause = "NULL"
		}
		if seen[clause] && clause != "CHECK" {
			return sqlext.Value{}, fmt.Errorf("domain %s declares %s more than once", pgtype.QualifiedName(ref), clause)
		}
		seen[clause] = true
		if err := t.domainClause(value, constraint); err != nil {
			return sqlext.Value{}, err
		}
	}
	object, err := pgtype.DesiredObject(ref, value)
	if err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{Statement: pgtype.CreateDomainOf(ref, value), Objects: []schemaext.Object{object}}, nil
}

// domainClause reads one clause into value. constraint is the name in front of
// it, which only a CHECK keeps.
func (t *rangeTokens) domainClause(value *pgtype.DesiredDomain, constraint string) error {
	switch {
	case t.keyword("DEFAULT"):
		t.pos++
		text, err := t.domainText(t.defaultBoundary)
		value.DefaultExpr = text
		return err
	case t.keyword("NOT"):
		if err := t.words("NOT", "NULL"); err != nil {
			return err
		}
		value.NotNull = true
		return nil
	case t.keyword("NULL"):
		t.pos++
		return nil
	case t.keyword("CHECK"):
		t.pos++
		text, err := t.parenthesized("domain CHECK")
		value.Checks = append(value.Checks, pgtype.DomainCheck{Name: constraint, Expression: text})
		return err
	case t.keyword("COLLATE"):
		collate, err := t.collation()
		value.Collate = collate
		return err
	default:
		return ptaherr.At(t.offset+t.current().Start, fmt.Errorf("unsupported domain clause %q", t.current().Value))
	}
}

// collation reads a COLLATE clause and returns the collation in the spelling the
// model holds; see [pgtype.DesiredDomain.Collate].
func (t *rangeTokens) collation() (string, error) {
	if err := t.words("COLLATE"); err != nil {
		return "", err
	}
	start := t.offset + t.current().Start
	var parts []string
	for {
		written := t.current().Value
		if _, err := t.name("collation"); err != nil {
			return "", err
		}
		parts = append(parts, written)
		if !t.operator(".") {
			break
		}
		t.pos++
	}
	name, err := pgcollation.FromWritten(parts...)
	if err != nil {
		return "", ptaherr.At(start, err)
	}
	return name.Model(), nil
}

// attribute reads one composite attribute after its name: the type and an
// optional COLLATE clause.
func (t *rangeTokens) attribute(name string) (pgtype.Attribute, error) {
	typ, err := t.declaredType(func(int) bool { return t.keyword("COLLATE") || t.operator(",") || t.operator(")") })
	if err != nil {
		return pgtype.Attribute{}, fmt.Errorf("composite attribute %q: %w", name, err)
	}
	attribute := pgtype.Attribute{Name: name, Type: typ}
	if t.keyword("COLLATE") {
		attribute.Collate, err = t.collation()
	}
	return attribute, err
}

// serverConstraintName is the name PostgreSQL gives a constraint of the domain
// ref names that the declaration leaves unnamed, label "check" or "not_null":
// `<domain>_<label>`, the domain name cut so the whole fits in 63 bytes. The
// SQL reader reads that name as no name, and a format that cannot spell a
// CHECK name leaves it out, so the two agree on which names the server gives.
//
// Measured on PostgreSQL 19.0: the 59-byte domain
// a_domain_name_that_is_rather_long_and_goes_past_the_limit_x stores its CHECK
// as a_domain_name_that_is_rather_long_and_goes_past_the_limit_check and its
// NOT NULL as a_domain_name_that_is_rather_long_and_goes_past_the_li_not_null.
func serverConstraintName(ref objectidentity.ID, label string) string {
	return pgname.Object(ref.Name.Source, "", label)
}

// domainConstraintName reads the optional CONSTRAINT name in front of a
// domain clause and returns the name the declaration keeps, empty where the
// clause names none or names the one the server assigns. A CHECK keeps its
// name; <domain>_check, the name pg_dump writes for an unnamed one, is the
// server's and reads as no name. NOT NULL keeps none, so a name on it is read
// only where it is the server's, <domain>_not_null; any other is refused
// rather than dropped. A name on NULL or DEFAULT is refused, as PostgreSQL
// refuses it.
//
// Measured on PostgreSQL 19: `CREATE DOMAIN d AS int CONSTRAINT positive
// CHECK (VALUE > 0)` stores the check as positive, an unnamed one as d_check,
// and pg_dump writes each as `CONSTRAINT <name> CHECK ((VALUE > 0))`. An
// unnamed NOT NULL is stored as d_not_null and dumped without a name; a named
// one is dumped as `CONSTRAINT nn NOT NULL`.
func (t *rangeTokens) domainConstraintName(ref objectidentity.ID) (string, error) {
	if !t.keyword("CONSTRAINT") {
		return "", nil
	}
	t.pos++
	start := t.offset + t.current().Start
	constraint, err := t.name("domain constraint name")
	if err != nil {
		return "", err
	}
	switch {
	case t.keyword("CHECK") && constraint == serverConstraintName(ref, "check"):
		return "", nil
	case t.keyword("CHECK"):
		return constraint, nil
	case t.keyword("NOT") && constraint == serverConstraintName(ref, "not_null"):
		return "", nil
	case t.keyword("NOT"):
		return "", ptaherr.At(start, fmt.Errorf("domain %s: the NOT NULL constraint name %q is not represented; only %q, the name the server assigns, is read",
			pgtype.QualifiedName(ref), constraint, serverConstraintName(ref, "not_null")))
	default:
		return "", ptaherr.At(t.offset+t.current().Start, fmt.Errorf("expected CHECK or NOT NULL after domain constraint name %q", constraint))
	}
}

// declaredType stores the SQL-standard ARRAY suffix in the same form
// as column types. A quoted type named "array" stays an identifier.
func (t *rangeTokens) declaredType(boundary func(int) bool) (string, error) {
	first := t.pos
	typ, err := t.domainText(boundary)
	if err != nil {
		return "", err
	}
	tokens := t.tokens[first:t.pos]
	for i := 1; i < len(tokens); i++ {
		if !tokens[i].MatchIdentifierValue("ARRAY") || tokens[i-1].MatchOperatorValue(".") {
			continue
		}
		base := strings.TrimSpace(t.text[tokens[0].Start:tokens[i].Start])
		if i+1 == len(tokens) {
			return base + "[]", nil
		}
		if tokens[i+1].MatchOperatorValue("[") {
			return base + t.text[tokens[i+1].Start:tokens[len(tokens)-1].End], nil
		}
	}
	return typ, nil
}

// domainText keeps quoted tokens, arrays, function calls, and CASE expressions
// intact. Outside them, boundary ends the base type or the default; it is
// handed the position the text starts at.
func (t *rangeTokens) domainText(boundary func(first int) bool) (string, error) {
	start, end, depth, cases := t.current().Start, t.current().Start, 0, 0
	first := t.pos
	for t.current().Type != lexer.TokenEOF {
		if depth == 0 && cases == 0 && boundary(first) {
			break
		}
		if t.operator("(") || t.operator("[") {
			depth++
		}
		if t.operator(")") || t.operator("]") {
			depth--
		}
		if depth < 0 {
			return "", fmt.Errorf("unexpected %s in domain declaration", t.current().Value)
		}
		if t.keyword("CASE") {
			cases++
		}
		if t.keyword("END") && cases > 0 {
			cases--
		}
		end = t.current().End
		t.pos++
	}
	if depth != 0 || cases != 0 || end == start {
		return "", ptaherr.At(t.offset+start, fmt.Errorf("expected a complete domain type or default"))
	}
	return strings.TrimSpace(t.text[start:end]), nil
}

// constraintBoundary reports a clause that ends a base type or a default.
func (t *rangeTokens) constraintBoundary() bool {
	return t.keyword("CHECK") || t.keyword("CONSTRAINT") || t.keyword("COLLATE") || t.keyword("DEFAULT")
}

// baseTypeBoundary ends a base type at a clause, NOT NULL or NULL included.
func (t *rangeTokens) baseTypeBoundary(_ int) bool {
	return t.constraintBoundary() || t.keyword("NOT") || t.keyword("NULL")
}

// defaultBoundary ends a default at a clause, and at a NULL or NOT NULL that
// is not part of the expression.
func (t *rangeTokens) defaultBoundary(first int) bool {
	if t.constraintBoundary() {
		return true
	}
	if t.pos == first {
		return false
	}
	// An operand NULL and IS [NOT] NULL belong to the default expression.
	previous := t.tokens[t.pos-1]
	if previous.MatchIdentifierValue("IS") || previous.MatchIdentifierValue("NOT") ||
		previous.MatchIdentifierValue("FROM") || previous.MatchIdentifierValue("AND") || previous.MatchIdentifierValue("OR") {
		return false
	}
	if previous.Type == lexer.TokenOperator && !previous.MatchOperatorValue(")") && !previous.MatchOperatorValue("]") {
		return false
	}
	return t.keyword("NULL") || t.keyword("NOT") && t.pos+1 < len(t.tokens) && t.tokens[t.pos+1].MatchIdentifierValue("NULL")
}

func (t *rangeTokens) parenthesized(label string) (string, error) {
	if err := t.punctuation("("); err != nil {
		return "", err
	}
	start, end, depth := t.current().Start, t.current().Start, 1
	for t.current().Type != lexer.TokenEOF {
		if t.operator("(") {
			depth++
		}
		if t.operator(")") {
			depth--
		}
		if depth == 0 {
			if end == start {
				return "", fmt.Errorf("%s requires an expression", label)
			}
			t.pos++
			return strings.TrimSpace(t.text[start:end]), nil
		}
		end = t.current().End
		t.pos++
	}
	return "", fmt.Errorf("unclosed %s", label)
}

func (t *rangeTokens) createComposite() (sqlext.Value, error) {
	if err := t.words("CREATE", "TYPE"); err != nil {
		return sqlext.Value{}, err
	}
	ref, err := t.createdReference()
	if err != nil {
		return sqlext.Value{}, err
	}
	ref.Kind = objectidentity.Kind(pgtype.CompositeKind)
	if err := t.words("AS"); err != nil {
		return sqlext.Value{}, err
	}
	if err := t.punctuation("("); err != nil {
		return sqlext.Value{}, err
	}
	value := &pgtype.DesiredComposite{}
	for !t.operator(")") {
		name, err := t.name("composite attribute name")
		if err != nil {
			return sqlext.Value{}, err
		}
		attribute, err := t.attribute(name)
		if err != nil {
			return sqlext.Value{}, err
		}
		value.Attributes = append(value.Attributes, attribute)
		if !t.operator(",") {
			break
		}
		t.pos++
		if t.operator(")") {
			return sqlext.Value{}, fmt.Errorf("expected a composite attribute after comma")
		}
	}
	if err := t.punctuation(")"); err != nil {
		return sqlext.Value{}, err
	}
	if err := t.end(); err != nil {
		return sqlext.Value{}, err
	}
	object, err := pgtype.DesiredObject(ref, value)
	if err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{Statement: &pgtype.CreateComposite{Target: pgtype.TargetOf(ref), Attributes: value.Attributes}, Objects: []schemaext.Object{object}}, nil
}

func (t *rangeTokens) typeComment(pattern string, known map[objectidentity.Key]schemaext.Object) (sqlext.Value, error) {
	kind := "TYPE"
	if pattern == commentDomainPattern {
		kind = "DOMAIN"
	}
	if err := t.words("COMMENT", "ON", kind); err != nil {
		return sqlext.Value{}, err
	}
	ref, err := t.reference()
	if err != nil {
		return sqlext.Value{}, err
	}
	kinds := []schemaext.Kind{pgtype.RangeKind, pgtype.CompositeKind, pgtype.DomainKind}
	if pattern == commentDomainPattern {
		kinds = []schemaext.Kind{pgtype.DomainKind}
	}
	var object schemaext.Object
	found := false
	for _, model := range kinds {
		ref.Kind = objectidentity.Kind(model)
		if object, found = known[ref.Key()]; found {
			break
		}
	}
	if !found {
		return sqlext.Value{Declined: true}, nil
	}
	if err := t.words("IS"); err != nil {
		return sqlext.Value{}, err
	}
	comment, err := t.commentText()
	if err != nil {
		return sqlext.Value{}, err
	}
	value, err := commentedType(object.Value, comment)
	if err != nil {
		return sqlext.Value{}, err
	}
	object, err = pgtype.DesiredObject(object.Ref, value)
	if err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{Statement: &pgtype.Comment{Target: pgtype.TargetOf(object.Ref), Comment: comment}, Replaces: []schemaext.Object{object}}, nil
}

func commentedType(value schemaext.Value, comment string) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *pgtype.DesiredDomain:
		result := typed.Copy()
		result.Comment = comment
		return result, nil
	case *pgtype.DesiredComposite:
		result := typed.Copy()
		result.Comment = comment
		return result, nil
	case *pgtype.DesiredRange:
		result := typed.Copy()
		result.Comment = comment
		return result, nil
	default:
		return nil, fmt.Errorf("%w: a type comment requires a declaration", schemaext.ErrInvalidValue)
	}
}
