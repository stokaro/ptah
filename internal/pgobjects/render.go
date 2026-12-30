package pgobjects

import (
	"fmt"
	"regexp"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
)

func quote(name string) string { return sqlident.Quote(platform.Postgres, name) }
func qualified(schema, name string) string {
	if schema != "" {
		return quote(schema) + "." + quote(name)
	}
	return quote(name)
}

func literal(value string) string {
	value = strings.ReplaceAll(value, "'", "''")
	if strings.Contains(value, `\`) {
		return "E'" + strings.ReplaceAll(value, `\`, `\\`) + "'"
	}
	return "'" + value + "'"
}

func function(name string) string {
	return sqlident.QuotePostgresQualified(name)
}

var typeRE = regexp.MustCompile(`(?i)^(?:(?:[a-z_][a-z_0-9$]*|"(?:[^"]|"")+")\.)?(?:[a-z_][a-z_0-9$]*|"(?:[^"]|"")+"` +
	`|double precision|character varying|bit varying|time(?:stamp)?(?:\([0-9]+\))? (?:with|without) time zone)(?:\([0-9]+(?:,\s*[0-9]+)?\))?(?:\[\])*$`)

func (d *Definition) target() string {
	switch d.Class {
	case Trigger:
		return "EVENT TRIGGER " + quote(d.Name)
	case Collation:
		return "COLLATION " + qualified(d.Schema, d.Name)
	case Server:
		return "SERVER " + quote(d.Name)
	case Mapping:
		user := quote(d.Name)
		if d.Name == "PUBLIC" {
			user = "PUBLIC"
		}
		return "USER MAPPING FOR " + user + " SERVER " + quote(d.Server)
	case Foreign:
		return "FOREIGN TABLE " + qualified(d.Schema, d.Name)
	case Cast:
		return "CAST (" + d.Name + " AS " + d.Target + ")"
	default:
		return ""
	}
}

func secret(name string) bool {
	k := strings.ToLower(name)
	return strings.Contains(k, "password") || k == "passfile" || k == "secret" || k == "token" || k == "sslkey"
}

func collationOption(key, value string) (string, error) {
	switch key {
	case "provider":
		if value != "icu" && value != "libc" && value != "builtin" {
			return "", fmt.Errorf("unsupported collation provider %q", value)
		}
		return "provider = " + value, nil
	case "deterministic":
		if value != "true" && value != "false" {
			return "", fmt.Errorf("expected a Boolean deterministic value")
		}
		return key + " = " + value, nil
	case "version":
		return "", fmt.Errorf("explicit collation version is unsupported")
	case "locale", "lc_collate", "lc_ctype", "rules":
		return key + " = " + literal(value), nil
	default:
		return "", fmt.Errorf("unsupported collation option %q", key)
	}
}

func (d *Definition) optionList() (string, error) {
	var options []string
	names := make(map[string]bool)
	for _, entry := range d.Options {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || key == "" || names[key] || strings.ContainsRune(entry, 0) {
			return "", fmt.Errorf("invalid or duplicate %s option", d.Class)
		}
		if secret(key) {
			return "", fmt.Errorf("configure sensitive %s options outside the schema", d.Class)
		}
		names[key] = true
		if d.Class == Collation {
			option, err := collationOption(key, value)
			if err != nil {
				return "", err
			}
			options = append(options, option)
		} else {
			options = append(options, quote(key)+" "+literal(value))
		}
	}
	if d.Class == Collation && !names["locale"] && (!names["lc_collate"] || !names["lc_ctype"]) {
		return "", fmt.Errorf("collation requires a locale or lc_collate and lc_ctype")
	}
	if len(options) == 0 {
		return "", nil
	}
	if d.Class == Collation {
		return " (" + strings.Join(options, ", ") + ")", nil
	}
	return " OPTIONS (" + strings.Join(options, ", ") + ")", nil
}

func (d *Definition) columnList() string {
	var columns []string
	for _, c := range d.Columns {
		col := quote(c.Name) + " " + c.Type
		if c.Required {
			col += " NOT NULL"
		}
		columns = append(columns, col)
	}
	return " (" + strings.Join(columns, ", ") + ")"
}

func (d *Definition) triggerStatement(s string) (string, error) {
	switch d.Event {
	case "ddl_command_start", "ddl_command_end", "sql_drop", "table_rewrite", "login":
	default:
		return "", fmt.Errorf("unsupported event trigger event %q", d.Event)
	}
	if d.Function == "" {
		return "", fmt.Errorf("event trigger requires a function")
	}
	s += " ON " + d.Event
	if len(d.Tags) != 0 {
		tags := make([]string, len(d.Tags))
		for i, tag := range d.Tags {
			if tag == "" || strings.ContainsRune(tag, 0) {
				return "", fmt.Errorf("invalid event trigger tag")
			}
			tags[i] = literal(tag)
		}
		s += " WHEN TAG IN (" + strings.Join(tags, ", ") + ")"
	}
	s += " EXECUTE FUNCTION " + function(d.Function) + "()"
	switch d.Mode {
	case "", "DISABLE", "ENABLE ALWAYS", "ENABLE REPLICA":
	default:
		return "", fmt.Errorf("unsupported event trigger mode %q", d.Mode)
	}
	return s, nil
}

func (d *Definition) castStatement(s string) (string, error) {
	if !typeRE.MatchString(d.Name) || !typeRE.MatchString(d.Target) {
		return "", fmt.Errorf("invalid source or target type for cast")
	}
	switch d.Method {
	case "INOUT":
		s += " WITH INOUT"
	case "BINARY":
		s += " WITHOUT FUNCTION"
	case "FUNCTION":
		if d.Function == "" {
			return "", fmt.Errorf("cast requires a function")
		}
		s += " WITH FUNCTION " + function(d.Function) + "(" + d.Name + ")"
	default:
		return "", fmt.Errorf("cast requires INOUT, BINARY or FUNCTION")
	}
	switch d.Mode {
	case "IMPLICIT", "ASSIGNMENT":
		s += " AS " + d.Mode
	case "":
	default:
		return "", fmt.Errorf("invalid cast context %q", d.Mode)
	}
	return s, nil
}

func (d *Definition) statement() (string, error) {
	options, err := d.optionList()
	if err != nil {
		return "", err
	}
	s := "CREATE " + d.target()
	switch d.Class {
	case Trigger:
		return d.triggerStatement(s)
	case Server:
		if d.Wrapper == "" {
			return "", fmt.Errorf("server requires a foreign data wrapper")
		}
		s += " FOREIGN DATA WRAPPER " + quote(d.Wrapper)
	case Mapping:
		if d.Server == "" {
			return "", fmt.Errorf("user mapping requires a server")
		}
	case Foreign:
		if d.Server == "" || len(d.Columns) == 0 {
			return "", fmt.Errorf("foreign table requires columns and a server")
		}
		for _, c := range d.Columns {
			if c.Name == "" || !typeRE.MatchString(c.Type) || strings.ContainsRune(c.Name, 0) {
				return "", fmt.Errorf("invalid foreign column name or type %q", c.Type)
			}
		}
		s += d.columnList() + " SERVER " + quote(d.Server)
	case Collation:
	case Cast:
		return d.castStatement(s)
	default:
		return "", fmt.Errorf("%w: invalid PostgreSQL database object kind %q", schemaext.ErrInvalidValue, d.Class)
	}
	return s + options, nil
}

func Handlers() []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{renderer.TypedHandler(&Operation{}, ast.StatementExtension, func(ctx renderer.ExtensionContext, op *Operation) error {
		if platform.NormalizeDialect(ctx.Target) != platform.Postgres {
			return renderer.UnsupportedExtension(ctx.Target, OperationKind, ast.StatementExtension)
		}
		return op.Validate()
	}, func(_ renderer.ExtensionContext, op *Operation) ([]string, error) {
		d := op.Object
		if op.Previous != nil {
			stmt, err := op.alterServer()
			if err != nil {
				return nil, err
			}
			return []string{stmt}, nil
		}
		if op.Drop {
			return []string{"DROP " + d.target() + ";"}, nil
		}
		s, err := d.statement()
		if err != nil {
			return nil, err
		}
		statements := []string{s + ";"}
		if d.Class == Trigger && d.Mode != "" {
			statements = append(statements, "ALTER "+d.target()+" "+d.Mode+";")
		}
		return statements, nil
	})}
}
