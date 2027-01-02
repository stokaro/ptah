package mysqlsecondary

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/annotation"
	"ptah.run/core/hclext"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// The platform properties of the mysql target that state the facets, as a Go
// annotation writes them after `platform.mysql.` and a YAML document under the
// `mysql` platform group.
const (
	// EngineProperty is a table's secondary engine, or NULL for none.
	EngineProperty = "secondary_engine"
	// ColumnProperty is `false` for a column kept out of the engine, the
	// spelling an HCL column has, and `true` for one that belongs to it.
	ColumnProperty = "secondary"
)

// parseEngine reads the engine a property names: NULL is none.
func parseEngine(text string) string {
	if strings.EqualFold(text, "NULL") {
		return ""
	}
	return text
}

// engineText is the engine as a property names it.
func engineText(engine string) string {
	if engine == "" {
		return "NULL"
	}
	return engine
}

// TableDefinitions declares the table property the secondary engine owns.
func TableDefinitions() []schemaext.PropertyDefinition {
	return []schemaext.PropertyDefinition{{Kind: EngineKind, Keys: []string{EngineProperty}}}
}

// ColumnDefinitions declares the column property the exclusion owns.
func ColumnDefinitions() []schemaext.PropertyDefinition {
	return []schemaext.PropertyDefinition{{Kind: ColumnKind, Keys: []string{ColumnProperty}}}
}

// PropertyService decodes and encodes both facets as string-valued platform
// properties of the mysql target. Its zero value is ready for concurrent use.
type PropertyService struct{}

// DecodeProperties decodes an ordered batch. An empty engine name and a
// column value other than true and false wrap schemaext.ErrInvalidValue: a
// declaration that states nothing leaves the key out. Any failure returns no
// partial batch.
func (PropertyService) DecodeProperties(ctx context.Context, request schemaext.PropertyDecodeRequest) ([]schemaext.Value, error) {
	if err := checkTarget(ctx, request.Target, "decoding"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Value, 0, len(request.Fragments))
	for _, fragment := range request.Fragments {
		value, err := decodeFragment(request.Format, fragment)
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, ctx.Err()
}

func decodeFragment(format schemaext.PropertyFormat, fragment schemaext.PropertyFragment) (schemaext.Value, error) {
	switch {
	case format == schemaext.TablePlatformProperties && fragment.Kind == EngineKind:
		name := strings.TrimSpace(fragment.Properties[EngineProperty])
		if name == "" {
			return nil, fmt.Errorf("%w: MySQL table property %s is empty; leave it out, or write NULL for no secondary engine",
				schemaext.ErrInvalidValue, EngineProperty)
		}
		engine := &DesiredEngine{Engine: parseEngine(name)}
		return engine, ValidateDesiredEngine(engine)
	case format == schemaext.ColumnPlatformProperties && fragment.Kind == ColumnKind:
		switch value := fragment.Properties[ColumnProperty]; value {
		case "true", "false":
			return &DesiredColumn{Excluded: value == "false"}, nil
		default:
			return nil, fmt.Errorf("%w: MySQL column property %s is %q, not true or false", schemaext.ErrInvalidValue, ColumnProperty, value)
		}
	default:
		return nil, fmt.Errorf("%w: MySQL secondary engine kind %q in format %q", schemaext.ErrInvalidValue, fragment.Kind, format)
	}
}

// EncodeProperties writes each declaration as its property. Any failure
// returns no partial batch.
func (PropertyService) EncodeProperties(ctx context.Context, request schemaext.PropertyEncodeRequest) ([]schemaext.PropertyFragment, error) {
	if err := checkTarget(ctx, request.Target, "encoding"); err != nil {
		return nil, err
	}
	result := make([]schemaext.PropertyFragment, 0, len(request.Values))
	for _, value := range request.Values {
		facets, err := schemaext.NewFacets(value)
		if err != nil {
			return nil, err
		}
		key, text, err := property(facets)
		if err != nil {
			return nil, err
		}
		if want := map[schemaext.PropertyFormat]string{schemaext.TablePlatformProperties: EngineProperty, schemaext.ColumnPlatformProperties: ColumnProperty}[request.Format]; key == "" || key != want {
			return nil, fmt.Errorf("%w: MySQL secondary engine value %T in format %q", schemaext.ErrInvalidValue, value, request.Format)
		}
		result = append(result, schemaext.PropertyFragment{Kind: value.Kind(), Properties: map[string]string{key: text}})
	}
	return result, ctx.Err()
}

// property is the platform property that states the facet, and "" where the
// facets state neither.
func property(facets schemaext.Facets) (key, text string, err error) {
	engine, stated, err := Engine(facets)
	if err != nil {
		return "", "", err
	}
	if stated {
		return EngineProperty, engineText(engine), nil
	}
	excluded, stated, err := Column(facets)
	if err != nil || !stated {
		return "", "", err
	}
	return ColumnProperty, map[bool]string{true: "false", false: "true"}[excluded], nil
}

// Annotations is the owner's contribution to the Go annotation frontend. Its
// encoder writes both facets as their platform properties.
func Annotations() annotation.Extension {
	return annotation.Extension{Owner: Owner, Kinds: []schemaext.Kind{EngineKind, ColumnKind}, Coverage: annotation.Unlimited(declared),
		Encoder: annotationEncoder{}, Encodes: []schemaext.Kind{EngineKind, ColumnKind}}
}

// YAML is the owner's contribution to the YAML frontend, which states both
// facets in the mysql platform group of a table and a column.
func YAML() yamlext.Extension {
	return yamlext.Extension{Owner: Owner, Kinds: []schemaext.Kind{EngineKind, ColumnKind}, Coverage: declared}
}

// declared is the claim of a source that can spell both facets.
func declared() (schemaext.Coverage, error) { return Coverage(schemaext.Desired) }

type annotationEncoder struct{}

// EncodeAnnotations writes each slot's facet as a platform property of the
// mysql target, the one target that has it.
func (annotationEncoder) EncodeAnnotations(ctx context.Context, request annotation.EncodeRequest) (annotation.EncodeResult, error) {
	var result annotation.EncodeResult
	for _, slot := range request.Slots {
		if err := ctx.Err(); err != nil {
			return annotation.EncodeResult{}, err
		}
		key, text, err := property(slot.Facets)
		if err != nil {
			return annotation.EncodeResult{}, err
		}
		if key == "" {
			continue
		}
		directive := map[string]string{EngineProperty: "ptah:schema:table", ColumnProperty: "ptah:schema:field"}[key]
		if slot.Slot.Directive != directive || slot.Slot.PrimaryKey {
			return annotation.EncodeResult{}, fmt.Errorf("%w: a %s directive cannot state the MySQL property %s", ptaherr.ErrUnsupportedFeature, slot.Slot.Directive, key)
		}
		result.Attributes = append(result.Attributes, annotation.SlotAttributes{Slot: slot.Slot,
			Attributes: []annotation.EncodedAttribute{{Name: "platform." + Targets()[0] + "." + key, Value: text}}})
	}
	return result, nil
}

// HCL is the owner's contribution to the HCL frontend, which reads a table's
// `secondary_engine` and a column's `secondary` itself, as the platform
// properties of the mysql target. The extension writes them back.
func HCL() hclext.Extension {
	return hclext.Extension{Owner: Owner, Kinds: []schemaext.Kind{EngineKind, ColumnKind}, Encoder: hclEncoder{},
		Coverage: func(hclext.CoverageRequest) (schemaext.Coverage, error) { return declared() }}
}

type hclEncoder struct{}

// EncodeHCL writes the facets the request's blocks hold, declared or read.
func (hclEncoder) EncodeHCL(_ context.Context, request hclext.EncodeRequest) (hclext.EncodeResult, error) {
	var result hclext.EncodeResult
	for _, table := range request.Tables {
		engine, stated, err := Engine(table.Facets)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		if stated {
			result.Attributes = append(result.Attributes, hclext.SlotAttributes{Slot: hclext.Slot{Kind: hclext.SlotTable, Table: table.Table},
				Attributes: []hclext.EncodedAttribute{{Name: EngineProperty, Value: hclext.Value{Kind: hclext.String, Text: engineText(engine)}}}})
		}
	}
	for _, column := range request.Columns {
		excluded, stated, err := Column(column.Facets)
		if err != nil {
			return hclext.EncodeResult{}, err
		}
		if stated {
			result.Attributes = append(result.Attributes, hclext.SlotAttributes{Slot: column.Slot,
				Attributes: []hclext.EncodedAttribute{{Name: ColumnProperty, Value: hclext.Value{Kind: hclext.Bool, Bool: !excluded}}}})
		}
	}
	return result, nil
}

// The names of the owner's SQL patterns.
const (
	sqlEngine = "secondary-engine"
	sqlColumn = "not-secondary"
)

// SQL is the owner's contribution to the SQL frontend: a table's
// `SECONDARY_ENGINE [=] name` and a column's `NOT SECONDARY`, in a MySQL
// document and in one that names no target. A document of any other target,
// MariaDB included, refuses them as syntax it does not read.
func SQL() sqlext.Extension {
	return sqlext.Extension{
		Owner: Owner, Targets: Targets(), Facets: []schemaext.Kind{EngineKind, ColumnKind},
		Patterns: []sqlext.Pattern{
			{Name: sqlEngine, Site: sqlext.TableOption, Words: []string{"SECONDARY_ENGINE"}, Stops: tableOptionWords()},
			{Name: sqlColumn, Site: sqlext.ColumnOption, Words: []string{"NOT", "SECONDARY"}},
		},
		Parser:   sqlParser{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return declared() },
	}
}

// tableOptionWords are the words that open another option, or what follows
// the options, in a MySQL CREATE TABLE: each ends the engine's name, since
// options need no comma between them.
func tableOptionWords() []string {
	return []string{
		"AS", "AUTOEXTEND_SIZE", "AUTO_INCREMENT", "AVG_ROW_LENGTH", "CHARACTER", "CHARSET", "CHECKSUM", "COLLATE", "COMMENT", "COMPRESSION",
		"CONNECTION", "DATA", "DEFAULT", "DELAY_KEY_WRITE", "ENCRYPTION", "ENGINE", "ENGINE_ATTRIBUTE", "IGNORE", "INDEX", "INSERT_METHOD",
		"KEY_BLOCK_SIZE", "MAX_ROWS", "MIN_ROWS", "PACK_KEYS", "PARTITION", "PASSWORD", "REPLACE", "ROW_FORMAT", "SECONDARY_ENGINE",
		"SECONDARY_ENGINE_ATTRIBUTE", "SELECT", "START", "STATS_AUTO_RECALC", "STATS_PERSISTENT", "STATS_SAMPLE_PAGES", "TABLESPACE", "UNION", "WITH",
	}
}

type sqlParser struct{}

// ParseSQL reads each claim as the facet of its table or column.
func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	values := make([]sqlext.Value, len(request.Claims))
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		facets, err := readClaim(claim)
		if err != nil {
			return sqlext.Result{}, err
		}
		values[i] = sqlext.Value{Facets: facets}
	}
	return sqlext.Result{Values: values}, nil
}

func readClaim(claim sqlext.Claim) (schemaext.Facets, error) {
	tokens := significant(claim.Text)
	if claim.Pattern == sqlColumn {
		if len(tokens) > 2 {
			return schemaext.Facets{}, ptaherr.At(claim.Offset+tokens[2].Start, fmt.Errorf("unexpected %q after NOT SECONDARY", tokens[2].Value))
		}
		return WithDesiredColumn(schemaext.Facets{}, true)
	}
	value := tokens[1:]
	if len(value) > 0 && value[0].MatchOperatorValue("=") {
		value = value[1:]
	}
	if len(value) != 1 {
		return schemaext.Facets{}, ptaherr.At(claim.Offset, fmt.Errorf("SECONDARY_ENGINE on table %s takes one engine name, or NULL for none", claim.Subject))
	}
	facets, err := WithDesiredEngine(schemaext.Facets{}, engineToken(value[0]))
	if err != nil {
		return schemaext.Facets{}, ptaherr.At(claim.Offset+value[0].Start, err)
	}
	return facets, nil
}

// significant are the tokens of text without whitespace and comments.
func significant(text string) []lexer.Token {
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(Targets()[0]))
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// engineToken is the engine a token names, a string or a quoted name without
// its quotes, and "" for a bare NULL.
func engineToken(token lexer.Token) string {
	name := token.Value
	if len(name) >= 2 && strings.ContainsRune("`'\"", rune(name[0])) && name[len(name)-1] == name[0] {
		quote := name[:1]
		return strings.ReplaceAll(name[1:len(name)-1], quote+quote, quote)
	}
	return parseEngine(name)
}
