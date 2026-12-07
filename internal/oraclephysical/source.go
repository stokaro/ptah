package oraclephysical

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// modeled are the attributes the owner reads, and unmodeled the attributes of
// the same Oracle clause it refuses by name. A word of either list opens a
// pattern at both sites, so an attribute is claimed wherever it stands among
// the others.
var (
	modeled   = []string{"PCTFREE", "INITRANS"}
	unmodeled = []string{"PCTUSED", "MAXTRANS", "STORAGE"}
)

// SQL is the owner's contribution to the SQL frontend of an Oracle document.
//
// `PCTFREE n` and `INITRANS n` after a CREATE TABLE's column list are read as
// the table's attributes, and after a CREATE INDEX's key as the index's, in
// any order. An attribute the document leaves out is the server's default.
// PCTUSED, MAXTRANS and STORAGE are refused by name: Oracle stores each, and
// Ptah would create the object without it and compare it as synced.
//
// Its claim is complete coverage: an Oracle document states the attributes of
// every table and index it declares, so one it declares without them holds
// the defaults. A document that names no target reads none of this syntax and
// makes no claim, so its tables keep the attributes they hold.
func SQL() sqlext.Extension {
	var patterns []sqlext.Pattern
	for _, word := range slices.Concat(modeled, unmodeled) {
		patterns = append(patterns,
			// A table option runs to the end of the statement, so it stops
			// before TABLESPACE, which the shared grammar reads, and before
			// the clauses that end the options.
			sqlext.Pattern{Name: "table " + word, Site: sqlext.TableOption, Words: []string{word}, Targeted: true,
				Stops: []string{"TABLESPACE", "AS", "PARTITION"}},
			// A key option ends at the next one, the owner's included.
			sqlext.Pattern{Name: "index " + word, Site: sqlext.IndexOption, Words: []string{word}, Targeted: true},
		)
	}
	return sqlext.Extension{
		Owner:    Owner,
		Targets:  []string{platform.Oracle},
		Facets:   []schemaext.Kind{Kind},
		Patterns: patterns,
		Parser:   sqlParser{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) {
			return Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
		},
	}
}

type sqlParser struct{}

// ParseSQL reads every claim of one document. The claims of one table's
// options, or of one key's, are combined, and the last of them carries the
// facet.
func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if ctx == nil {
		return sqlext.Result{}, fmt.Errorf("%w: Oracle physical attributes SQL requires a context", schemaext.ErrInvalidValue)
	}
	values := make([]sqlext.Value, len(request.Claims))
	var group *claimGroup
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		if group == nil || !group.holds(claim) {
			if err := group.finish(values); err != nil {
				return sqlext.Result{}, err
			}
			group = newClaimGroup(claim)
		}
		if err := group.read(request.Target, claim); err != nil {
			return sqlext.Result{}, err
		}
		group.last = i
	}
	if err := group.finish(values); err != nil {
		return sqlext.Result{}, err
	}
	return sqlext.Result{Values: values}, ctx.Err()
}

// claimGroup is the claims of one table's options or of one key's.
type claimGroup struct {
	site       sqlext.Site
	subject    string
	definition int
	kind       objectidentity.Kind
	stated     map[string]int
	last       int
}

func newClaimGroup(claim sqlext.Claim) *claimGroup {
	kind := objectidentity.KindTable
	if claim.Site == sqlext.IndexOption {
		kind = objectidentity.KindIndex
	}
	return &claimGroup{site: claim.Site, subject: claim.Subject, definition: claim.Definition, kind: kind, stated: make(map[string]int)}
}

// holds reports whether claim belongs to the group: a key's claims share its
// element number, and the claims of one table's options follow each other.
func (g *claimGroup) holds(claim sqlext.Claim) bool {
	return claim.Site == g.site && claim.Subject == g.subject && claim.Definition == g.definition
}

// finish gives the group's last claim the facet its attributes leave. A nil
// group finishes nothing.
func (g *claimGroup) finish(values []sqlext.Value) error {
	if g == nil {
		return nil
	}
	attributes, _ := Defaults(g.kind)
	if value, ok := g.stated["PCTFREE"]; ok {
		attributes.PctFree = value
	}
	if value, ok := g.stated["INITRANS"]; ok {
		attributes.IniTrans = value
	}
	facets, err := With(schemaext.Facets{}, g.kind, attributes)
	if err != nil {
		return err
	}
	values[g.last] = sqlext.Value{Facets: facets}
	return nil
}

// read reads the attributes one claim's span writes.
//
// A key of a CREATE TABLE element takes them only inside USING INDEX, which
// Ptah does not read, and Oracle refuses them right after the key's parts, so
// the owner refuses them there too: read, they would turn a UNIQUE
// constraint into a unique index the file did not declare.
func (g *claimGroup) read(target string, claim sqlext.Claim) error {
	noun := map[objectidentity.Kind]string{objectidentity.KindTable: "table", objectidentity.KindIndex: "index"}[g.kind]
	tokens := spanTokens(target, claim)
	if claim.Site == sqlext.IndexOption && !claim.CreateIndex && len(tokens) > 0 {
		return ptaherr.At(claim.Offset, fmt.Errorf("%s after the parts of key %s: Oracle reads a key's physical attributes only in "+
			"a USING INDEX clause, which Ptah does not model; write them on a CREATE INDEX", strings.ToUpper(tokens[0].Value), claim.Subject))
	}
	for len(tokens) > 0 {
		word := tokens[0]
		name := strings.ToUpper(word.Value)
		at := claim.Offset + word.Start
		switch {
		case word.Type != lexer.TokenIdentifier:
			return ptaherr.At(at, fmt.Errorf("unexpected %q among the Oracle physical attributes of %s %s", word.Value, noun, claim.Subject))
		case slices.Contains(unmodeled, name):
			return ptaherr.At(at, &ptaherr.CapabilityError{Dialect: platform.Oracle, Feature: "Oracle " + name, Err: ptaherr.ErrUnsupportedFeature,
				Message: fmt.Sprintf("%s on %s %s: Ptah models PCTFREE and INITRANS, not %s; declare the %s without it", name, noun, claim.Subject, name, noun)})
		case !slices.Contains(modeled, name):
			return ptaherr.At(at, fmt.Errorf("unsupported %s option: %s", noun, name))
		}
		if _, twice := g.stated[name]; twice {
			return ptaherr.At(at, fmt.Errorf("%s is written twice for %s %s", name, noun, claim.Subject))
		}
		if len(tokens) < 2 {
			return ptaherr.At(at, fmt.Errorf("%s: expected an integer", name))
		}
		value, err := strconv.Atoi(tokens[1].Value)
		if err != nil {
			return ptaherr.At(claim.Offset+tokens[1].Start, fmt.Errorf("%s: expected an integer, got %q", name, tokens[1].Value))
		}
		g.stated[name] = value
		tokens = tokens[2:]
	}
	defaults, _ := Defaults(g.kind)
	check := defaults
	if value, ok := g.stated["PCTFREE"]; ok {
		check.PctFree = value
	}
	if value, ok := g.stated["INITRANS"]; ok {
		check.IniTrans = value
	}
	if err := check.ValidateFor(g.kind); err != nil {
		return ptaherr.At(claim.Offset, fmt.Errorf("%s %s: %w", noun, claim.Subject, err))
	}
	return nil
}

// spanTokens are the tokens of a claim's span, without whitespace and
// comments.
func spanTokens(target string, claim sqlext.Claim) []lexer.Token {
	options := lexer.Options{}
	if target != "" {
		options = dialectlexer.Options(target)
	}
	scan := lexer.NewLexerWithOptions(claim.Text, options)
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}
