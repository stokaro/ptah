package pgsettings

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/hclext"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

type source struct{}

func Kinds() []schemaext.Kind { return []schemaext.Kind{Kind(Storage), Kind(Access), Kind(Replica)} }

func SQL() sqlext.Extension {
	patterns := []sqlext.Pattern{
		{Name: "table-access", Site: sqlext.TableOption, Words: []string{"USING"}, Stops: []string{"WITH", "TABLESPACE", "AS", "PARTITION"}},
		{Name: "table-storage", Site: sqlext.TableOption, Words: []string{"WITH"}, Stops: []string{"TABLESPACE", "AS", "PARTITION", "USING"}},
	}
	for _, prefix := range [][]string{{"ALTER", "TABLE"}, {"ALTER", "TABLE", "ONLY"}} {
		patterns = append(patterns, sqlext.Pattern{Name: "replica-" + strings.ToLower(strings.Join(prefix, "-")), Site: sqlext.Statement, Words: prefix, AfterName: []string{"REPLICA", "IDENTITY"}})
	}
	return sqlext.Extension{Owner: Owner, Targets: []string{platform.Postgres}, Facets: Kinds(), Patterns: patterns,
		Parser: source{}, Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return Coverage(schemaext.Desired) }}
}

func (source) ParseSQL(ctx context.Context, r sqlext.Request) (sqlext.Result, error) {
	var result sqlext.Result
	for _, claim := range r.Claims {
		setting, table, err := parseSetting(claim)
		if err == nil {
			err = setting.Validate()
		}
		if err != nil {
			return result, ptaherr.At(claim.Offset, err)
		}
		facets, err := schemaext.NewFacets(setting)
		if err != nil {
			return result, err
		}
		value := sqlext.Value{Facets: facets}
		if table != "" {
			value = sqlext.Value{Statement: setting, TableFacets: &sqlext.TableFacets{Name: table, Facets: facets}}
		}
		result.Values = append(result.Values, value)
	}
	return result, ctx.Err()
}

func (s *Setting) CloneExtension() ast.ExtensionPayload { return s.Copy() }

func parseSetting(claim sqlext.Claim) (*Setting, string, error) {
	var tokens []string
	scan := lexer.NewLexerWithOptions(claim.Text, dialectlexer.Options(platform.Postgres))
	for tok := scan.NextToken(); tok.Type != lexer.TokenEOF; tok = scan.NextToken() {
		if tok.Type == lexer.TokenComment || tok.Type == lexer.TokenWhitespace {
			continue
		}
		v := tok.Value
		if tok.Type == lexer.TokenIdentifier {
			v = strings.ToLower(v)
		}
		tokens = append(tokens, v)
	}
	if n := len(tokens); n > 0 && tokens[n-1] == ";" {
		tokens = tokens[:n-1]
	}
	switch claim.Pattern {
	case "table-access":
		if len(tokens) == 2 && tokens[0] == "using" {
			return &Setting{Class: Access, Value: sqlident.UnquoteDoubleQuoted(tokens[1])}, "", nil
		}
	case "table-storage":
		if len(tokens) > 3 && tokens[0] == "with" && tokens[1] == "(" && tokens[len(tokens)-1] == ")" {
			return parseStorage(tokens[2 : len(tokens)-1])
		}
	default:
		return parseReplica(tokens)
	}
	return nil, "", fmt.Errorf("invalid PostgreSQL table setting %q", claim.Text)
}

func parseStorage(parts []string) (*Setting, string, error) {
	setting := &Setting{Class: Storage}

	for {
		i := slices.Index(parts, ",")
		if i < 0 {
			i = len(parts)
		}
		part := parts[:i]
		var value string
		switch {
		case len(part) == 1:
			value = "true"
		case len(part) == 3 && part[1] == "=":
			value = part[2]
			if len(value) >= 2 && value[0] == '\'' && value[len(value)-1] == '\'' {
				value = value[1 : len(value)-1]
			}
		case len(part) == 4 && part[1] == "=" && (part[2] == "-" || part[2] == "+"):
			value = part[2] + part[3]
		default:
			return nil, "", fmt.Errorf("invalid PostgreSQL storage parameter %q", strings.Join(part, " "))
		}
		key := sqlident.UnquoteDoubleQuoted(part[0])
		setting.Parameters = append(setting.Parameters, key+"="+strings.ToLower(value))
		if i == len(parts) {
			break
		}
		parts = parts[i+1:]
	}
	slices.Sort(setting.Parameters)
	return setting, "", nil
}

func parseReplica(tokens []string) (*Setting, string, error) {
	if len(tokens) <= 5 || tokens[0] != "alter" || tokens[1] != "table" {
		return nil, "", fmt.Errorf("expected ALTER TABLE before REPLICA IDENTITY")
	}
	tokens = tokens[2:]
	if tokens[0] == "only" {
		tokens = tokens[1:]
	}
	for i := 1; i+2 < len(tokens); i++ {
		if tokens[i] != "replica" || tokens[i+1] != "identity" {
			continue
		}
		table := strings.Join(tokens[:i], "")
		clause := tokens[i+2:]
		switch {
		case len(clause) == 1:
			return &Setting{Class: Replica, Value: strings.ToUpper(clause[0])}, table, nil
		case len(clause) == 3 && clause[0] == "using" && clause[1] == "index":
			return &Setting{Class: Replica, Value: "USING INDEX", Index: sqlident.UnquoteDoubleQuoted(clause[2])}, table, nil
		}
	}
	return nil, "", fmt.Errorf("invalid PostgreSQL replica identity")
}

func StorageBlock() hclext.Block {
	var attributes []hclext.Attribute
	for _, name := range []string{
		"fillfactor", "toast_tuple_target",
		"parallel_workers", "autovacuum_enabled",
		"autovacuum_vacuum_threshold", "autovacuum_vacuum_insert_threshold",
		"autovacuum_analyze_threshold", "autovacuum_vacuum_scale_factor",
		"autovacuum_vacuum_insert_scale_factor", "autovacuum_analyze_scale_factor",
		"autovacuum_vacuum_cost_delay", "autovacuum_vacuum_cost_limit",
		"autovacuum_freeze_min_age", "autovacuum_freeze_max_age",
		"autovacuum_freeze_table_age", "autovacuum_multixact_freeze_min_age",
		"autovacuum_multixact_freeze_max_age", "autovacuum_multixact_freeze_table_age",
		"log_autovacuum_min_duration", "vacuum_index_cleanup",
		"vacuum_truncate", "user_catalog_table",
	} {
		attributes = append(attributes, hclext.Attribute{Name: name, Kind: hclext.Text})
	}
	return hclext.Block{Site: hclext.InTable, Type: Storage, Attributes: attributes}
}

func DecodeHCL(claim hclext.Claim) (schemaext.Facets, error) {
	var settings []*Setting
	if claim.Block == Storage {
		s := &Setting{Class: Storage}
		for key, v := range claim.Attributes {
			s.Parameters = append(s.Parameters, key+"="+strings.ToLower(v.Text))
		}
		slices.Sort(s.Parameters)
		settings = append(settings, s)
	} else {
		for key, v := range claim.Attributes {
			if key != Replica && key != Access {
				continue
			}
			s := &Setting{Class: key, Value: v.Text}
			if key == Replica {
				s.Value = strings.ToUpper(v.Text)
				if strings.HasPrefix(s.Value, "USING INDEX ") {
					s.Value = "USING INDEX"
					s.Index = v.Text[len("USING INDEX "):]
				}
			}
			settings = append(settings, s)
		}
	}
	var values []schemaext.Value
	for _, s := range settings {
		if err := s.Validate(); err != nil {
			return schemaext.Facets{}, err
		}
		values = append(values, s)
	}
	return schemaext.NewFacets(values...)
}
func EncodeHCL(ctx context.Context, r hclext.EncodeRequest) (hclext.EncodeResult, error) {
	var result hclext.EncodeResult
	text := func(key, value string) hclext.EncodedAttribute {
		return hclext.EncodedAttribute{Name: key, Value: hclext.Value{Kind: hclext.String, Text: value}}
	}
	for _, t := range r.Tables {
		var attrs []hclext.EncodedAttribute
		for _, class := range Classes() {
			s, ok, err := schemaext.FacetAs[*Setting](t.Facets, Kind(class))
			if err != nil {
				return result, err
			}
			if !ok {
				continue
			}
			if class == Storage {
				b := hclext.EncodedBlock{Table: &t.Table, Type: Storage, Placement: hclext.WithinTable, Path: "tables." + t.Table.Name + ".storage_params"}
				for _, entry := range s.Parameters {
					k, v, _ := strings.Cut(entry, "=")
					b.Attributes = append(b.Attributes, text(k, v))
				}
				result.Blocks = append(result.Blocks, b)
			} else {
				value := s.Value
				if s.Index != "" {
					value += " " + s.Index
				}
				attrs = append(attrs, text(class, value))
			}
		}
		if len(attrs) != 0 {
			result.Attributes = append(result.Attributes, hclext.SlotAttributes{Slot: hclext.Slot{Kind: hclext.SlotTable, Table: t.Table}, Attributes: attrs})
		}
	}
	return result, ctx.Err()
}
