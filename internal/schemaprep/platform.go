package schemaprep

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/columnoverride"
	"ptah.run/internal/pgtypename"
)

// NamesOwnType reports whether typeName is one of the names under which
// targetPlatform has a type of its own while a portable declaration means
// another type by it, or none; see [descriptor.Preparation.OwnTypeNames]. The
// arguments of the type are not part of the name.
//
// The caller asks it only for a type that was named for targetPlatform: a
// column of a SQL file read for it, a platform type override, or a type read
// from its catalog. The type then stands as written, which
// [schemamodel.Field.TypeIsDeclaredText] says.
func NamesOwnType(targetPlatform, typeName string) bool {
	name, _, _ := strings.Cut(typeName, "(")
	name = strings.TrimSpace(name)
	return slices.ContainsFunc(describe(targetPlatform).preparation.OwnTypeNames, func(own string) bool {
		return strings.EqualFold(own, name)
	})
}

// FieldsWithOverrides returns fields with the values each one overrides for
// targetPlatform in place of the declared ones, and fields itself where none
// overrides anything. The type map is not applied, so a type no override
// replaces is still the declared one.
//
// A comparison reads the desired side through it: the renderer writes the
// overridden values ([EffectiveFieldForPlatform]), so those are what the
// server holds. Compared by the declared ones, a TEXT column overridden to
// INTEGER plans the same change on every run.
func FieldsWithOverrides(fields []schemamodel.Field, targetPlatform string) []schemamodel.Field {
	if !slices.ContainsFunc(fields, func(field schemamodel.Field) bool {
		_, found := PlatformOverrideGroup(field.Overrides, targetPlatform)
		return found
	}) {
		return fields
	}
	effective := make([]schemamodel.Field, len(fields))
	for i, field := range fields {
		effective[i] = withOverrides(field, targetPlatform)
	}
	return effective
}

// EffectiveFieldForPlatform returns the field after applying the target's
// declared platform overrides and portable type mapping. A type override
// replaces the declared type and what was said about its text: it is kept
// verbatim ([schemamodel.Field.TypeIsDeclaredText]) only where [NamesOwnType]
// says the target has the type under that name.
func EffectiveFieldForPlatform(field schemamodel.Field, targetPlatform string) schemamodel.Field {
	// A serial type is an auto-increment integer on the targets that write it
	// as a plain one, so the column takes their auto-increment clause with
	// it: written as INT alone, a SERIAL key on MySQL or SQL Server took no
	// value of its own.
	if SerialWritesAutoIncrement(field, targetPlatform) {
		field.AutoInc = true
	}
	field.Type = platformFieldType(field, targetPlatform)
	return withOverrides(field, targetPlatform)
}

// withOverrides returns field with the values it overrides for targetPlatform.
func withOverrides(field schemamodel.Field, targetPlatform string) schemamodel.Field {
	if targetPlatform == "" {
		return field
	}
	overrides, ok := PlatformOverrideGroup(field.Overrides, targetPlatform)
	if !ok {
		return field
	}
	if value, found := overrides[columnoverride.Type]; found {
		if value != field.Type {
			field.TypeRawSQL, field.TypeIsDeclaredText = false, false
		}
		field.Type = withWrittenAttributes(value, targetPlatform)
		field.TypeIsDeclaredText = field.TypeIsDeclaredText || NamesOwnType(targetPlatform, value)
	}
	if value, found := overrides[columnoverride.Check]; found {
		field.Check = value
	}
	if value, found := overrides[columnoverride.CheckName]; found {
		field.CheckName = value
	}
	if value, found := overrides[columnoverride.Comment]; found {
		field.Comment = value
	}
	if value, found := overrides[columnoverride.Collate]; found {
		field.Collate = value
	}
	if value, found := overrides[columnoverride.Default]; found {
		field.Default, field.DefaultSet, field.DefaultExpr = value, true, ""
	}
	if value, found := overrides[columnoverride.DefaultExpr]; found {
		field.DefaultExpr, field.Default, field.DefaultSet = value, "", false
	}
	return field
}

// PlatformOverrideGroup returns the deterministic override group for a target
// dialect, including an alias-keyed group for the same canonical engine.
func PlatformOverrideGroup(
	overrides map[string]map[string]string,
	targetPlatform string,
) (map[string]string, bool) {
	if len(overrides) == 0 {
		return nil, false
	}
	canonical := canonicalPlatform(targetPlatform)
	if group, ok := overrides[canonical]; ok {
		return group, true
	}
	candidates := make([]string, 0, len(overrides))
	for key := range overrides {
		if canonicalPlatform(key) == canonical {
			candidates = append(candidates, key)
		}
	}
	if len(candidates) == 0 {
		return nil, false
	}
	slices.Sort(candidates)
	return overrides[candidates[0]], true
}

func canonicalPlatform(targetPlatform string) string {
	if canonical := platform.NormalizeDialect(targetPlatform); canonical != "" {
		return canonical
	}
	return targetPlatform
}

func platformFieldType(field schemamodel.Field, targetPlatform string) string {
	fieldType, _ := platformType(field, targetPlatform)
	return fieldType
}

// platformType is the type targetPlatform writes for field's declared type,
// and whether it writes that type, a serial one, as its own auto-increment
// integer. The dialect's descriptor states both
// (descriptor.Preparation.SerialAutoIncrement and TypeSubstitutions). A
// dialect with serial types of its own, such as YDB, keeps the declared type
// for its type map, which writes it as one of those.
func platformType(field schemamodel.Field, targetPlatform string) (fieldType string, serialAutoIncrement bool) {
	if field.TypeRawSQL || field.TypeIsDeclaredText {
		return field.Type, false
	}
	preparation := describe(targetPlatform).preparation
	if preparation.SerialAutoIncrement {
		if integer, ok := serialInteger(field.Type); ok {
			return integer, true
		}
	}
	if substitute, ok := preparation.TypeSubstitutions[strings.ToUpper(strings.TrimSpace(field.Type))]; ok {
		return substitute, false
	}
	return field.Type, false
}

// serialInteger is the integer type a serial type stands for: SERIAL is INT,
// BIGSERIAL BIGINT and SMALLSERIAL SMALLINT, as PostgreSQL builds them over a
// sequence.
func serialInteger(declared string) (string, bool) {
	switch integer := pgtypename.SerialInteger(declared); integer {
	case "integer":
		return "INT", true
	default:
		return strings.ToUpper(integer), integer != ""
	}
}

// SerialWritesAutoIncrement reports whether targetPlatform writes field's
// serial type as its own auto-increment integer: INT, BIGINT or SMALLINT with
// AUTO_INCREMENT on MySQL and MariaDB, and with IDENTITY(1,1) on SQL Server.
//
// A type written as raw SQL or kept as declared text is the server's to read,
// and a type the field overrides for the target is the one written there, so
// neither is one: `type="SERIAL" platform.mysql.type="INT AUTO_INCREMENT"`
// already says what MySQL gets.
func SerialWritesAutoIncrement(field schemamodel.Field, targetPlatform string) bool {
	if _, serial := platformType(field, targetPlatform); !serial {
		return false
	}
	overrides, _ := PlatformOverrideGroup(field.Overrides, targetPlatform)
	_, typed := overrides["type"]
	return !typed
}

// DeclaresIndexesInCreateTable reports whether a target writes a new table's
// indexes inside its CREATE TABLE rather than as statements after it: the
// targets without a CREATE INDEX statement, [capability.CreateIndexStatement].
//
// YDB is the target that has none. Its only standalone form is ALTER TABLE ...
// ADD INDEX, and that refuses a unique index on every measured line (`Adding a
// unique index to an existing table is disabled`, even on an empty table),
// while the same index inside CREATE TABLE is accepted. Writing every index of
// a new table there keeps one rule for unique and plain indexes alike, and
// makes the table and its indexes one statement.
//
// A nil set, which is what a dialect without a preset has, keeps indexes
// standalone: that is what every target with a CREATE INDEX statement does,
// and the renderer refuses such a dialect anyway.
func DeclaresIndexesInCreateTable(caps capability.Capabilities) bool {
	return caps.Len() != 0 && !caps.Has(capability.CreateIndexStatement)
}
