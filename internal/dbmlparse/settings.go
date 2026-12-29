package dbmlparse

import (
	"fmt"
	"strings"

	"ptah.run/core/schemamodel"
)

// setting is one entry of a bracketed list: a flag with no value, or a key and
// a value.
type setting struct {
	ref *reference
	key string
	// value is the value as written, and kind says which spelling it had, so a
	// literal default and an expression default stay apart.
	value string
	kind  tokenKind
	// hasValue separates `[unique]` from `[name: "x"]`.
	hasValue bool
}

// exportMetadataSettings are Ptah's API-contract attributes. DBML has no
// lossless spelling for them: a table setting is presentation metadata and a
// column setting has a closed DBML meaning, so borrowing either would make the
// same document mean different things to Ptah and other DBML readers.
var exportMetadataSettings = map[string]bool{
	"api_name":     true,
	"openapi_name": true,
	"graphql_name": true,
	"proto_name":   true,
	"api_type":     true,
	"api_expose":   true,
}

func rejectExportMetadataSetting(kind string, entry setting) error {
	if !exportMetadataSettings[entry.key] {
		return nil
	}
	article := "a"
	if strings.HasPrefix(kind, "enum ") {
		article = "an"
	}
	return fmt.Errorf(
		"DBML cannot represent export metadata %q on %s %s; use YAML, HCL, or Go annotations",
		entry.key,
		article,
		kind,
	)
}

// settings reads a `[ ... ]` list.
func (p *parser) settings() ([]setting, error) {
	if err := p.expectPunct("["); err != nil {
		return nil, err
	}
	out := make([]setting, 0, 4)
	for !p.isPunct("]") {
		if p.tok.kind == tokenEOF {
			return nil, p.errorf("unterminated settings list")
		}
		entry, err := p.setting()
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
		if p.isPunct(",") {
			if err := p.advance(); err != nil {
				return nil, err
			}
		}
	}
	return out, p.advance()
}

// setting reads one entry.
func (p *parser) setting() (setting, error) {
	pos := p.tok
	key, err := p.settingKey()
	if err != nil {
		return setting{}, err
	}
	if !p.isPunct(":") {
		return setting{key: key}, nil
	}
	if err := p.advance(); err != nil {
		return setting{}, err
	}
	if p.tok.kind == tokenEOF {
		return setting{}, p.errorf("setting %q has no value", key)
	}
	// A quoted, numeric or backticked value is one token. A bare one may be
	// several words -- `no action` and `set null` are single referential
	// actions -- so words are joined until the entry ends. Reading only the
	// first turned `update: no action` into the value `no` and a second setting
	// called `action`.
	switch {
	case key == "ref":
		return p.inlineReference(pos)
	case key == "default" && (p.isPunct("-") || p.isPunct("+")):
		sign := p.tok.text
		if err := p.advance(); err != nil {
			return setting{}, err
		}
		if p.tok.kind != tokenNumber {
			return setting{}, p.errorf("expected a signed number")
		}
		entry := setting{key: key, kind: tokenNumber, value: sign + p.tok.text, hasValue: true}
		return entry, p.advance()
	case key == "headercolor" && p.isPunct("#"):
		return p.colorSetting(key)
	}
	if p.tok.kind != tokenWord {
		entry := setting{key: key, value: p.tok.text, kind: p.tok.kind, hasValue: true}
		return entry, p.advance()
	}
	parts := make([]string, 0, 2)
	kind := p.tok.kind
	for p.tok.kind == tokenWord {
		parts = append(parts, p.tok.text)
		if err := p.advance(); err != nil {
			return setting{}, err
		}
	}
	return setting{key: key, value: strings.Join(parts, " "), kind: kind, hasValue: true}, nil
}

// settingKey reads a key, which may be several words -- `not null` is one.
func (p *parser) settingKey() (string, error) {
	parts := make([]string, 0, 2)
	for p.tok.kind == tokenWord {
		parts = append(parts, strings.ToLower(p.tok.text))
		if err := p.advance(); err != nil {
			return "", err
		}
		if p.isPunct(":") || p.isPunct(",") || p.isPunct("]") {
			break
		}
	}
	if len(parts) == 0 {
		return "", p.errorf("expected a setting, found %s", p.tok.describe())
	}
	return strings.Join(parts, " "), nil
}

// applyColumnSettings maps a column's bracketed list onto the field.
//
// An unknown setting is refused rather than ignored. A document that says
// something Ptah does not implement is a document whose schema Ptah would apply
// differently than it reads, and silently dropping the difference is how a
// declared property disappears from a database (stokaro/ptah#2065 asks for
// exactly this: an unsupported property fails rather than being removed).
func (p *parser) applyColumnSettings(field *schemamodel.Field, settings []setting, schema string) error {
	for _, entry := range settings {
		if err := rejectExportMetadataSetting("column", entry); err != nil {
			return err
		}
		switch entry.key {
		case "pk", "primary key":
			// Primary only. `pk` says the column is the key and says nothing
			// about NULL, and inferring NOT NULL from it made DBML and SQL
			// describe different schemas for one intent: measured, the same
			// primary key rendered as `INTEGER PRIMARY KEY` from a .sql
			// document and `INTEGER NOT NULL PRIMARY KEY` from this one, so a
			// database built from either planned a rebuild against the other.
			//
			// Engines that imply NOT NULL from PRIMARY KEY still do; what
			// changes is only what Ptah's model claims the document said
			// (stokaro/ptah#2065).
			field.Primary = true
		case "increment":
			field.AutoInc = true
		case "unique":
			field.Unique = true
		case "not null":
			field.Nullable = false
		case "null":
			field.Nullable = true
		case "default":
			applyDefault(field, entry)
		case "note":
			field.Comment = entry.value
		case "check":
			if entry.kind != tokenExpr {
				return fmt.Errorf("a column check on %q is an expression in backticks", field.Name)
			}
			// The model holds one check per column; a second would replace the
			// first without a word.
			if field.Check != "" {
				return fmt.Errorf("column %q declares more than one check; write the others in the table's Checks block", field.Name)
			}
			field.Check = entry.value
		case "ref":
			if entry.ref == nil {
				return fmt.Errorf("inline ref on column %q names no target", field.Name)
			}
			ref := *entry.ref
			ref.left, ref.leftColumns, ref.schema = field.StructName, []string{field.Name}, schema
			p.references = append(p.references, ref)
		default:
			return fmt.Errorf("unsupported column setting %q", entry.key)
		}
	}
	return nil
}

// applyDefault keeps a literal default and an expression default apart.
//
// DBML writes an expression in backticks and a literal in quotes, and the
// difference decides what the column does: 'now()' is a six-character string
// and `now()` is a call.
func applyDefault(field *schemamodel.Field, entry setting) {
	if entry.kind == tokenWord && strings.EqualFold(entry.value, "null") {
		field.Default = ""
		field.DefaultExpr = ""
		field.DefaultSet = false
		return
	}
	if entry.kind == tokenExpr {
		field.DefaultExpr = entry.value
		return
	}
	field.Default = entry.value
	field.DefaultSet = true
}

// A hex color can straddle word and number tokens.
func (p *parser) colorSetting(key string) (setting, error) {
	if err := p.advance(); err != nil {
		return setting{}, err
	}
	var value strings.Builder
	value.WriteByte('#')
	for p.tok.kind == tokenNumber || p.tok.kind == tokenWord {
		value.WriteString(p.tok.text)
		if err := p.advance(); err != nil {
			return setting{}, err
		}
	}
	return setting{key: key, kind: tokenWord, value: value.String(), hasValue: true}, nil
}

// inlineReference uses the same endpoint grammar for bare and quoted values.
func (p *parser) inlineReference(pos token) (setting, error) {
	reader := p
	if p.tok.kind == tokenQuoted || p.tok.kind == tokenString {
		reader = &parser{lex: newLexer(p.tok.text), file: p.file}
		if err := reader.advance(); err != nil {
			return setting{}, err
		}
		if err := p.advance(); err != nil {
			return setting{}, err
		}
	}
	operator := ">"
	if reader.tok.kind == tokenPunct {
		op, err := reader.refOperator()
		if err != nil {
			return setting{}, err
		}
		operator = op
	}
	table, columns, err := reader.refEndpoint()
	if err != nil {
		return setting{}, err
	}
	if reader != p && reader.tok.kind != tokenEOF {
		return setting{}, p.errorf("unexpected text in inline reference")
	}
	ref := &reference{pos: pos, operator: operator, right: table, rightColumns: columns}
	return setting{key: "ref", hasValue: true, ref: ref}, nil
}
