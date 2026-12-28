package mysqlschema

import (
	"fmt"
	"strings"
	"unicode"

	"ptah.run/core/schemaext"
)

// Owner is the provider identity under which the bundled runtime registers the
// MySQL-family models.
const Owner = "ptah.run/mysql"

// TableKind identifies the options a MySQL or MariaDB table is created with:
// `CREATE TABLE ... ENGINE=... AUTO_INCREMENT=... CHARSET=...`. They apply when
// the table is created. A read reports the character set and the effective
// engine. A non-default engine is retained for creating a copy.
const TableKind schemaext.Kind = "ptah.run/mysql/table"

// DesiredTable is the options a declaration states for one table. An empty
// field is an option the declaration leaves out, which the server's default
// then decides.
type DesiredTable struct {
	// Engine is the storage engine, such as InnoDB.
	Engine string `json:"engine,omitempty"`
	// AutoIncrement is the first value the table's auto-increment column
	// takes, as a decimal number.
	AutoIncrement string `json:"auto_increment,omitempty"`
	// Charset is the table's default character set, such as utf8mb4.
	Charset string `json:"charset,omitempty"`
}

// ObservedTable is the options a read reports for a table: its default
// character set, which the server reports as part of its collation. Empty is a
// table whose collation names none. A read of a MySQL or MariaDB server
// records it with [WithObservedTable], and a declaration projects to it with
// [DesiredTable.Observed].
type ObservedTable struct {
	// DefaultEngine marks the server default. A schema copy need not state it.
	DefaultEngine bool   `json:"default_engine,omitempty"`
	Engine        string `json:"engine,omitempty"`
	Charset       string `json:"charset,omitempty"`
}

// WithObservedTable returns facets with an observation of the table's default
// character set added, bound to [Targets], as a read of a MySQL or MariaDB
// server records it. An empty charset returns facets unchanged; a collection
// that already holds the kind is refused, and so is a charset that is not a
// name.
func WithObservedTable(facets schemaext.Facets, charset string) (schemaext.Facets, error) {
	return WithObservedStorage(facets, charset, "")
}

// WithObservedStorage records the table character set and non-default engine
// that inspecting a table must specify to recreate it.
func WithObservedStorage(facets schemaext.Facets, charset, engine string) (schemaext.Facets, error) {
	return ObserveStorage(facets, charset, engine, "")
}

// ObserveStorage records the effective engine for comparison. An export
// omits it when the same engine is already the server default.
func ObserveStorage(facets schemaext.Facets, charset, engine, fallback string) (schemaext.Facets, error) {
	if charset == "" && engine == "" {
		return facets, nil
	}
	observed := &ObservedTable{Charset: charset, Engine: engine, DefaultEngine: engine != "" && strings.EqualFold(engine, fallback)}
	if err := ValidateObservedTable(observed); err != nil {
		return schemaext.Facets{}, err
	}
	return withScoped(facets, observed)
}

// Kind returns the owned table options identity.
func (*DesiredTable) Kind() schemaext.Kind { return TableKind }

// Kind returns the owned table options identity.
func (*ObservedTable) Kind() schemaext.Kind { return TableKind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredTable) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredTable)(nil)
	}
	return new(*v)
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedTable) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedTable)(nil)
	}
	return new(*v)
}

// Equal compares declarations option by option, as written.
func (v *DesiredTable) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredTable)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Equal compares observations option by option.
func (v *ObservedTable) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedTable)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Desired captures the observation as a declaration that keeps it. A nil
// receiver remains nil.
func (v *ObservedTable) Desired() *DesiredTable {
	if v == nil {
		return nil
	}
	engine := v.Engine
	if v.DefaultEngine {
		engine = ""
	}
	return &DesiredTable{Charset: v.Charset, Engine: engine}
}

// Observed projects a declaration as the options a read of a table created
// from it reports: its character set. Nil and invalid declarations are
// refused with schemaext.ErrInvalidValue.
func (v *DesiredTable) Observed() (*ObservedTable, error) {
	if err := ValidateDesiredTable(v); err != nil {
		return nil, err
	}
	return &ObservedTable{Charset: v.Charset, Engine: v.Engine}, nil
}

// ValidateDesiredTable refuses options no statement can write: an engine or a
// character set that is not a name of letters, digits and underscores, and an
// auto-increment value that is not a whole decimal number. Nil is invalid.
// Errors are schemaext.InvalidModelError values wrapping
// schemaext.ErrInvalidValue.
func ValidateDesiredTable(v *DesiredTable) error {
	if v == nil {
		return tableValidation(schemaext.Desired, fmt.Errorf("%w: nil MySQL table options declaration", schemaext.ErrInvalidValue))
	}
	for _, option := range []struct{ name, value string }{{"engine", v.Engine}, {"charset", v.Charset}} {
		if err := validName(option.name, option.value); err != nil {
			return tableValidation(schemaext.Desired, err)
		}
	}
	if v.AutoIncrement != "" && strings.TrimFunc(v.AutoIncrement, unicode.IsDigit) != "" {
		return tableValidation(schemaext.Desired, fmt.Errorf("%w: MySQL table auto_increment %q is not a whole decimal number",
			schemaext.ErrInvalidValue, v.AutoIncrement))
	}
	return nil
}

// ValidateObservedTable refuses a character set that is not a name. Nil is
// invalid.
func ValidateObservedTable(v *ObservedTable) error {
	if v == nil {
		return tableValidation(schemaext.Observed, fmt.Errorf("%w: nil MySQL table options observation", schemaext.ErrInvalidValue))
	}
	if err := validName("charset", v.Charset); err != nil {
		return tableValidation(schemaext.Observed, err)
	}
	return tableValidation(schemaext.Observed, validName("engine", v.Engine))
}

// validName accepts empty, and otherwise a name of ASCII letters, digits and
// underscores, the spelling engines and character sets have.
func validName(option, value string) error {
	for _, r := range value {
		if r != '_' && (r > unicode.MaxASCII || (!unicode.IsLetter(r) && !unicode.IsDigit(r))) {
			return fmt.Errorf("%w: MySQL %s %q is not a name of letters, digits and underscores", schemaext.ErrInvalidValue, option, value)
		}
	}
	return nil
}

func tableValidation(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: TableKind, Representation: representation, Message: err.Error()}
}
