package chserversource

import (
	"context"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/internal/chddl"
	"ptah.run/internal/chnamedcollection"
	"ptah.run/internal/rolepassword"
)

const collectionLabel = "named collection"

// CollectionSQL reads CREATE NAMED COLLECTION. A value is a literal, or a
// reference to an environment variable, `$PTAH_SECRET_NAME`, which keeps the
// value out of the file. ALTER and DROP are read as the commands of a migration,
// which no schema file declares an object with.
func CollectionSQL() sqlext.Extension {
	return sqlext.Extension{Owner: chcollection.Owner, Targets: ownTargets(), Kinds: []schemaext.Kind{chcollection.Kind},
		Patterns: []sqlext.Pattern{
			{Name: "create-named-collection", Site: sqlext.Statement, Words: []string{"CREATE", "NAMED", "COLLECTION"}, Targeted: true},
			{Name: alterCollection, Site: sqlext.Statement, Words: []string{"ALTER", "NAMED", "COLLECTION"}, Targeted: true},
			{Name: dropCollection, Site: sqlext.Statement, Words: []string{"DROP", "NAMED", "COLLECTION"}, Targeted: true},
		},
		Parser:   collectionStatements{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return CollectionCoverage() },
	}
}

const (
	alterCollection = "alter-named-collection"
	dropCollection  = "drop-named-collection"
)

type collectionStatements struct{}

// ParseSQL reads each claim as the declaration of one collection, or as the
// command of a migration.
func (collectionStatements) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if err := requireContext(ctx, "named collection SQL"); err != nil {
		return sqlext.Result{}, err
	}
	result := sqlext.Result{Values: make([]sqlext.Value, 0, len(request.Claims))}
	for _, claim := range request.Claims {
		if claim.Pattern == alterCollection || claim.Pattern == dropCollection {
			command, err := readCollectionCommand(claim.Text)
			if err != nil {
				return sqlext.Result{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: %w", schemaext.ErrInvalidValue, err))
			}
			result.Values = append(result.Values, sqlext.Value{Statement: command, UnmodeledReason: migrationOnly("NAMED COLLECTION")})
			continue
		}
		name, items, err := readCollection(claim.Text)
		if err != nil {
			return sqlext.Result{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: %w", schemaext.ErrInvalidValue, err))
		}
		object, err := declareCollection(name, items, "", nil)
		if err != nil {
			return sqlext.Result{}, ptaherr.At(claim.Offset, err)
		}
		declared := object.Value.(*chcollection.Desired).Copy()
		result.Values = append(result.Values, sqlext.Value{Objects: []schemaext.Object{object},
			Statement: &chcollection.Operation{Name: name, Change: chcollection.Change{After: declared}}})
	}
	return result, ctx.Err()
}

// readCollection reads one CREATE NAMED COLLECTION statement with the grammar
// of the server, measured on 24.10 and 26.12:
//
//	CREATE NAMED COLLECTION name AS key = literal [[NOT] OVERRIDABLE] [, ...]
//
// No error holds a literal of the statement.
func readCollection(text string) (string, []chcollection.Item, error) {
	r := chddl.ReadSecret(collectionLabel, text)
	if err := r.Invalid(); err != nil {
		return "", nil, err
	}
	if !r.Keyword("CREATE") {
		return "", nil, r.Fail("expected CREATE")
	}
	if r.PeekKeyword("OR") {
		return "", nil, unsupportedForm(collectionLabel, "OR REPLACE is a migration operation; a declaration states the object with CREATE")
	}
	if !r.Keywords("NAMED", "COLLECTION") {
		return "", nil, r.Fail("expected NAMED COLLECTION")
	}
	if r.PeekKeyword("IF") && r.PeekKeywordAt(1, "NOT") {
		return "", nil, unsupportedForm(collectionLabel, "IF NOT EXISTS leaves an existing one as it is, so a declaration cannot state it")
	}
	name, err := r.Name()
	if err != nil {
		return "", nil, err
	}
	if r.PeekKeyword("ON") {
		return "", nil, unsupportedForm(collectionLabel, "ON CLUSTER is not supported; Ptah manages the objects of the server it connects to")
	}
	if !r.Keyword("AS") {
		return "", nil, r.Fail("expected AS after the name")
	}
	items, err := readItems(r)
	if err != nil {
		return "", nil, err
	}
	return name, items, r.End()
}

// migrationOnly says why a schema file declares nothing with an ALTER or a DROP.
func migrationOnly(statement string) string {
	return "ALTER and DROP " + statement + " are migration operations; a schema file states the object with one CREATE"
}

// readCollectionCommand reads one statement of these forms, measured on 24.10
// and 26.12:
//
//	ALTER NAMED COLLECTION [IF EXISTS] name [SET key = literal [[NOT] OVERRIDABLE], ...] [DELETE key, ...]
//	DROP NAMED COLLECTION [IF EXISTS] name
//
// No error holds a literal of the statement.
func readCollectionCommand(text string) (*chcollection.Command, error) {
	r := chddl.ReadSecret(collectionLabel, text)
	if err := r.Invalid(); err != nil {
		return nil, err
	}
	alter := r.Keyword("ALTER")
	if !alter && !r.Keyword("DROP") || !r.Keywords("NAMED", "COLLECTION") {
		return nil, r.Fail("expected ALTER or DROP NAMED COLLECTION")
	}
	name, err := existingName(r, r.Name)
	if err != nil {
		return nil, err
	}
	command := &chcollection.Command{Name: name}
	if !alter {
		return command, r.End()
	}
	if r.Keyword("SET") {
		items, err := readItems(r)
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			command.Set = append(command.Set, item.Key)
		}
	}
	if r.Keyword("DELETE") {
		if command.Delete, err = chddl.Names(r, r.Name); err != nil {
			return nil, err
		}
	}
	if len(command.Set)+len(command.Delete) == 0 {
		return nil, r.Fail("expected SET or DELETE after the name")
	}
	return command, r.End()
}

// existingName reads the name of the object an ALTER or a DROP names, which
// IF EXISTS may guard.
func existingName(r *chddl.Reader, read func() (string, error)) (string, error) {
	r.Keywords("IF", "EXISTS")
	name, err := read()
	if err != nil {
		return "", err
	}
	if r.PeekKeyword("ON") {
		return "", fmt.Errorf("%w: ON CLUSTER is not supported; Ptah manages the objects of the server it connects to", ptaherr.ErrUnsupportedFeature)
	}
	return name, nil
}

// parseItems reads the list after AS as a text of its own, which a Go
// annotation writes.
func parseItems(text string) ([]chcollection.Item, error) {
	r := chddl.ReadSecret(collectionLabel, text)
	if err := r.Invalid(); err != nil {
		return nil, err
	}
	items, err := readItems(r)
	if err != nil {
		return nil, err
	}
	return items, r.End()
}

func readItems(r *chddl.Reader) ([]chcollection.Item, error) {
	var items []chcollection.Item
	for {
		key, err := r.Name()
		if err != nil {
			return nil, err
		}
		if !r.Punct("=") {
			return nil, r.Fail(fmt.Sprintf("expected = after the key %q", key))
		}
		item, err := readValue(r, key)
		if err != nil {
			return nil, err
		}
		switch {
		case r.Keyword("OVERRIDABLE"):
			item.Overridable = new(true)
		case r.Keywords("NOT", "OVERRIDABLE"):
			item.Overridable = new(false)
		}
		items = append(items, item)
		if !r.Punct(",") {
			return items, nil
		}
	}
}

func readValue(r *chddl.Reader, key string) (chcollection.Item, error) {
	if token := r.Current(); !r.Done() && token.Kind == chddl.Word {
		if _, reference := rolepassword.ReferenceVariable(token.Text); reference {
			r.Skip(1)
			return declareItem(key, token.Text)
		}
	}
	literal, err := r.Literal()
	if err != nil {
		return chcollection.Item{}, err
	}
	text := storedText(literal)
	if variable, meant := chnamedcollection.MeantReference(text); meant {
		return chcollection.Item{}, fmt.Errorf("%w: the key %q would store the text %s as its value; write $%s without quotes",
			ptaherr.ErrInvalidAttributeValue, key, text, strings.ToUpper(variable))
	}
	return declareItem(key, text)
}

// declareItem is the item of a declaration that gives key a value. A reference
// in braces, or whose prefix is not in upper case, is refused: it would store its
// own text.
func declareItem(key, value string) (chcollection.Item, error) {
	text := strings.TrimSpace(value)
	if variable, meant := chnamedcollection.MeantReference(text); meant {
		if _, named := rolepassword.Named(text); !named {
			return chcollection.Item{}, fmt.Errorf("%w: the key %q refers to the variable %s; a reference is $PTAH_SECRET_ in upper case and a name, without braces, such as $%s",
				ptaherr.ErrInvalidAttributeValue, key, text, strings.ToUpper(variable))
		}
	}
	return chcollection.NewItem(key, value), nil
}

// storedText is the text the server keeps for a literal: a string as it is, and
// a number in its shortest decimal form.
func storedText(literal string) string {
	if text, quoted := chddl.Text(literal); quoted {
		return text
	}
	if whole, ok := new(big.Int).SetString(literal, 0); ok {
		return whole.String()
	}
	if number, err := strconv.ParseFloat(literal, 64); err == nil {
		return strconv.FormatFloat(number, 'f', -1, 64)
	}
	return literal
}

func declareCollection(name string, items []chcollection.Item, structName string, targets []string) (schemaext.Object, error) {
	object, err := chcollection.DesiredObject(name, &chcollection.Desired{Items: items, StructName: structName})
	if err != nil {
		return schemaext.Object{}, fmt.Errorf("named collection %q: %w", name, err)
	}
	return scoped(object, targets), nil
}

// declaredCollection is the declaration of an object a format writes.
func declaredCollection(object schemaext.Object) (*chcollection.Desired, error) {
	declared, ok := object.Value.(*chcollection.Desired)
	if !ok {
		return nil, fmt.Errorf("%w: a source writes declared named collections, not %T", schemaext.ErrInvalidValue, object.Value)
	}
	if err := chcollection.ValidateDesired(declared); err != nil {
		return nil, err
	}
	return declared, chcollection.ValidateRef(object.Ref)
}

// CollectionFlags reads the OVERRIDABLE flags of the statement the server
// describes a collection with, by key. A key without a flag has no entry. shown
// is false for a server that gives no such statement. The statement's values
// are read past and kept nowhere.
func CollectionFlags(createQuery string) (flags map[string]*bool, shown bool) {
	if createQuery == "" {
		return nil, false
	}
	_, items, err := readCollection(createQuery)
	if err != nil {
		return nil, false
	}
	flags = make(map[string]*bool, len(items))
	for _, item := range items {
		if item.Overridable != nil {
			flags[item.Key] = item.Overridable
		}
	}
	return flags, true
}
