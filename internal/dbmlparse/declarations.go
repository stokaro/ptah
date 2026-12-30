package dbmlparse

import (
	"fmt"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// enum reads `Enum name { value ... }`.
func (p *parser) enum() error {
	if err := p.advance(); err != nil {
		return err
	}
	schema, name, err := p.qualifiedName()
	if err != nil {
		return err
	}
	if err := p.expectPunct("{"); err != nil {
		return err
	}
	enum := schemamodel.Enum{Name: name, Schema: schema}
	for !p.isPunct("}") {
		if p.tok.kind == tokenEOF {
			return p.errorf("unterminated enum %q", name)
		}
		value, err := p.name()
		if err != nil {
			return err
		}
		// A value may carry a note, which describes it rather than defines it.
		if p.isPunct("[") {
			settings, err := p.settings()
			if err != nil {
				return err
			}
			for _, entry := range settings {
				if err := rejectExportMetadataSetting("enum value", entry); err != nil {
					return p.wrapAt(err)
				}
				if entry.key != "note" {
					return p.errorf("unsupported enum value setting %q", entry.key)
				}
				p.opts.diagnosef("%s: note on enum value %q is not applied", p.tok.position(p.file), value)
			}
		}
		enum.Values = append(enum.Values, value)
	}
	p.db.Enums = append(p.db.Enums, enum)
	return p.advance()
}

// table reads `Table name { column ... Indexes { ... } Note: '...' }`.
func (p *parser) table() error {
	if err := p.advance(); err != nil {
		return err
	}
	schema, name, err := p.qualifiedName()
	if err != nil {
		return err
	}
	structName := structNameFor(schema, name)
	table := schemamodel.Table{StructName: structName, Name: name, Schema: schema}
	if err := p.tableHeader(&table); err != nil {
		return err
	}
	if err := p.expectPunct("{"); err != nil {
		return err
	}

	for !p.isPunct("}") {
		if p.tok.kind == tokenEOF {
			return p.errorf("unterminated table %q", name)
		}
		if err := p.tableEntry(&table); err != nil {
			return err
		}
	}
	if err := p.singlePrimaryKey(table); err != nil {
		return err
	}
	p.db.Tables = append(p.db.Tables, table)
	return p.advance()
}

// tableHeader records both names so an alias cannot shadow a real table.
func (p *parser) tableHeader(declared *schemamodel.Table) error {
	table := declared.StructName
	if named, ok := p.aliases[table]; ok && named != table {
		return p.errorf("table %q conflicts with an alias of %q", table, named)
	}
	p.aliases[table] = table
	if p.isWord("as") {
		if err := p.advance(); err != nil {
			return err
		}
		pos := p.tok
		alias, err := p.name()
		if err != nil {
			return err
		}
		if named, ok := p.aliases[alias]; ok && named != table {
			return fmt.Errorf("%s: alias %q already names %q", pos.position(p.file), alias, named)
		}
		p.aliases[alias] = table
	}
	if !p.isPunct("[") {
		return nil
	}
	settings, err := p.settings()
	if err != nil {
		return err
	}
	for _, entry := range settings {
		if err := rejectExportMetadataSetting("table", entry); err != nil {
			return p.wrapAt(err)
		}
		switch entry.key {
		case "note":
			declared.Comment = entry.value
		case "headercolor":
			p.opts.diagnosef("%s: headercolor on table %q affects only the diagram and is not applied", p.tok.position(p.file), table)
		default:
			return p.errorf("unsupported table setting %q", entry.key)
		}
	}
	return nil
}

// tableEntry reads one entry of a table body: its Indexes, its Checks, its
// Note, or a column.
func (p *parser) tableEntry(table *schemamodel.Table) error {
	switch {
	case p.isPunct("~"):
		return p.errorf("TablePartial references are not supported. Expand the columns in this table")
	case p.isWord("indexes") && p.nextPunct("{"):
		return p.indexes(table)
	case p.isWord("checks") && p.nextPunct("{"):
		return p.checks(table)
	case p.isWord("note") && (p.nextPunct(":") || p.nextPunct("{")):
		note, err := p.noteValue()
		if err != nil {
			return err
		}
		table.Comment = note
		return nil
	default:
		return p.column(table.StructName, table.Schema)
	}
}

// singlePrimaryKey refuses a table that declares its key both ways: on columns
// with `pk` and as an `[pk]` entry in Indexes. Taking either would drop the
// other, and they need not agree.
func (p *parser) singlePrimaryKey(table schemamodel.Table) error {
	if len(table.PrimaryKey) == 0 {
		return nil
	}
	for _, field := range p.db.Fields {
		if field.StructName == table.StructName && field.Primary {
			return p.errorf("table %q declares a primary key both on column %q and in Indexes", table.Name, field.Name)
		}
	}
	return nil
}

// noteValue reads `Note: '...'` or `Note { '...' }`.
func (p *parser) noteValue() (string, error) {
	if err := p.advance(); err != nil {
		return "", err
	}
	switch {
	case p.isPunct(":"):
		if err := p.advance(); err != nil {
			return "", err
		}
	case p.isPunct("{"):
		if err := p.advance(); err != nil {
			return "", err
		}
		value, err := p.stringValue()
		if err != nil {
			return "", err
		}
		return value, p.expectPunct("}")
	default:
		return "", p.errorf("expected %q or %q after Note, found %s", ":", "{", p.tok.describe())
	}
	return p.stringValue()
}

// stringValue reads one string literal.
func (p *parser) stringValue() (string, error) {
	if p.tok.kind != tokenString {
		return "", p.errorf("expected a quoted string, found %s", p.tok.describe())
	}
	value := p.tok.text
	return value, p.advance()
}

// column reads one column line: a name, a type, and optional settings.
func (p *parser) column(structName, schema string) error {
	name, err := p.name()
	if err != nil {
		return err
	}
	columnType, err := p.columnType()
	if err != nil {
		return err
	}
	field := schemamodel.Field{
		StructName: structName,
		FieldName:  name,
		Name:       name,
		Type:       columnType,
		// DBML columns are nullable unless the document says otherwise, which
		// is the opposite of Ptah's zero value, so it is set here rather than
		// left to the struct.
		Nullable: true,
	}
	if p.isPunct("[") {
		settings, err := p.settings()
		if err != nil {
			return err
		}
		if err := p.applyColumnSettings(&field, settings, schema); err != nil {
			return p.wrapAt(err)
		}
	}
	p.db.Fields = append(p.db.Fields, field)
	return nil
}

// wrapAt attaches the current position to an error raised while interpreting a
// construct that has already been read.
func (p *parser) wrapAt(err error) error {
	return fmt.Errorf("%s: %w", p.tok.position(p.file), err)
}

// columnType reads a type name, with its optional parenthesized arguments and
// array suffix kept verbatim.
func (p *parser) columnType() (string, error) {
	schema, base, err := p.qualifiedName()
	if err != nil {
		return "", err
	}
	var out strings.Builder
	if schema != "" {
		base = tableref.Canonical(schema, base)
	}
	out.WriteString(base)
	if err := p.writeTypeArguments(&out, base); err != nil {
		return "", err
	}
	for p.isPunct("[") && p.nextPunct("]") {
		out.WriteString("[]")
		if err := p.advance(); err != nil {
			return "", err
		}
		if err := p.expectPunct("]"); err != nil {
			return "", err
		}
	}
	return out.String(), nil
}

func (p *parser) writeTypeArguments(out *strings.Builder, base string) error {
	if !p.isPunct("(") {
		return nil
	}
	out.WriteString("(")
	if err := p.advance(); err != nil {
		return err
	}
	for !p.isPunct(")") {
		if p.tok.kind == tokenEOF {
			return p.errorf("unterminated type arguments for %q", base)
		}
		if p.tok.kind == tokenString {
			out.WriteString("'" + strings.ReplaceAll(p.tok.text, "'", "''") + "'")
		} else {
			out.WriteString(p.tok.text)
		}
		if err := p.advance(); err != nil {
			return err
		}
	}
	out.WriteString(")")
	return p.advance()
}

// nextPunct distinguishes a block keyword from a column name and an
// array suffix from a settings list without consuming the next token.
func (p *parser) nextPunct(want string) bool {
	saved := *p.lex
	next, err := p.lex.next()
	*p.lex = saved
	return err == nil && next.kind == tokenPunct && next.text == want
}

// structNameFor derives the identity a table is recorded under. Ptah keys
// fields and indexes by struct name, and a DBML document has no structs, so the
// qualified table name stands in for one.
func structNameFor(schema, name string) string {
	return tableref.Canonical(schema, name)
}
