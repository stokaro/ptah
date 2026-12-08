// Package oracletrigger reads what Oracle's catalog says about a trigger into
// the parts the trigger model holds, and says which triggers the model cannot
// hold.
//
// ALL_TRIGGERS states a trigger's shape in columns rather than in one
// statement: TRIGGER_TYPE joins the timing and the level ("BEFORE EACH ROW"),
// TRIGGERING_EVENT lists the events without the columns of an UPDATE OF, which
// ALL_TRIGGER_COLS holds, and REFERENCING_NAMES spells the row aliases as
// "REFERENCING NEW AS NEW OLD AS OLD". Measured on Oracle 21.3 and 23.26.4,
// the views have the same columns on both lines.
//
// The model holds a trigger that fires BEFORE, AFTER or INSTEAD OF an INSERT,
// UPDATE or DELETE of a table or a view, for each row or for each statement,
// with its WHEN condition, its row aliases, its status and a PL/SQL body.
// [Classify] refuses every other trigger with a [NotModeled] that names it, so
// a read records the trigger as one it does not describe rather than dropping
// it in silence.
package oracletrigger

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Catalog is what ALL_TRIGGERS says about one trigger, as stored.
type Catalog struct {
	// Type is TRIGGER_TYPE, such as "BEFORE EACH ROW" or "COMPOUND".
	Type string
	// BaseObject is BASE_OBJECT_TYPE: TABLE, VIEW, SCHEMA, DATABASE or
	// NESTED TABLE.
	BaseObject string
	// Action is ACTION_TYPE: PL/SQL, or CALL for a body that calls a routine.
	Action string
	// Crossedition is CROSSEDITION: NO, FORWARD or REVERSE.
	Crossedition string
	// Ordered reports a FOLLOWS or PRECEDES clause, a row of
	// ALL_TRIGGER_ORDERING.
	Ordered bool
	// Referencing is REFERENCING_NAMES.
	Referencing string
}

// Shape is the part of a trigger's definition [Classify] reads from the
// catalog's columns.
type Shape struct {
	// Timing is BEFORE, AFTER or INSTEAD OF.
	Timing string
	// ForEach is ROW or STATEMENT. An INSTEAD OF trigger fires for each row.
	ForEach string
	// OldAlias and NewAlias are the row aliases, empty where the trigger
	// keeps the default name, OLD or NEW.
	OldAlias string
	NewAlias string
}

// NotModeled refuses a trigger the model cannot hold. Kind names its kind as a
// singular noun, such as "compound trigger", and Reason says why in one line.
type NotModeled struct {
	Kind   string
	Reason string
}

// Error implements error.
func (e *NotModeled) Error() string {
	return fmt.Sprintf("%s: %s", e.Kind, e.Reason)
}

// Classify reads the timing, the level and the row aliases of the trigger the
// catalog describes, or refuses one the model cannot hold with a
// [*NotModeled].
func Classify(trigger Catalog) (Shape, error) {
	if refusal := notModeled(trigger); refusal != nil {
		return Shape{}, refusal
	}
	var shape Shape
	switch kind := normalized(trigger.Type); kind {
	case "BEFORE EACH ROW", "AFTER EACH ROW":
		shape.Timing, shape.ForEach = strings.TrimSuffix(kind, " EACH ROW"), "ROW"
	case "BEFORE STATEMENT", "AFTER STATEMENT":
		shape.Timing, shape.ForEach = strings.TrimSuffix(kind, " STATEMENT"), "STATEMENT"
	case "INSTEAD OF":
		shape.Timing, shape.ForEach = kind, "ROW"
	default:
		return Shape{}, &NotModeled{Kind: "trigger", Reason: fmt.Sprintf("its type %s is not one Ptah models", kind)}
	}
	aliases, err := Referencing(trigger.Referencing)
	if err != nil {
		return Shape{}, &NotModeled{Kind: "trigger", Reason: err.Error()}
	}
	if aliases.Parent != "" {
		return Shape{}, &NotModeled{Kind: "trigger", Reason: "its REFERENCING names a parent row, which Ptah does not model"}
	}
	shape.OldAlias, shape.NewAlias = aliases.Old, aliases.New
	return shape, nil
}

// notModeled is the refusal of a trigger whose kind, object or body the model
// does not hold, or nil.
func notModeled(trigger Catalog) *NotModeled {
	switch base := normalized(trigger.BaseObject); {
	case normalized(trigger.Type) == "COMPOUND":
		return &NotModeled{Kind: "compound trigger", Reason: "Ptah does not model compound triggers"}
	case base == "SCHEMA":
		return &NotModeled{Kind: "schema trigger", Reason: "it fires on a schema event, and Ptah models triggers on a table or a view"}
	case strings.HasSuffix(base, "DATABASE"):
		return &NotModeled{Kind: "database trigger", Reason: "it fires on a database event, and Ptah models triggers on a table or a view"}
	case base != "TABLE" && base != "VIEW":
		return &NotModeled{Kind: "trigger", Reason: fmt.Sprintf("it fires on a %s, and Ptah models triggers on a table or a view", strings.ToLower(base))}
	case normalized(trigger.Action) == "CALL":
		return &NotModeled{Kind: "trigger", Reason: "its body is a CALL of a routine, and Ptah models a PL/SQL block"}
	case normalized(trigger.Crossedition) != "" && normalized(trigger.Crossedition) != "NO":
		return &NotModeled{Kind: "trigger", Reason: "it is a crossedition trigger, which Ptah does not model"}
	case trigger.Ordered:
		return &NotModeled{Kind: "trigger", Reason: "it states FOLLOWS or PRECEDES, which Ptah does not model on Oracle"}
	default:
		return nil
	}
}

// Aliases are the row aliases a REFERENCING clause names. Each is empty where
// the clause keeps the default name: OLD, NEW or PARENT.
type Aliases struct {
	Old, New, Parent string
}

// Referencing reads REFERENCING_NAMES, such as "REFERENCING NEW AS N OLD AS
// O", into the aliases it names, each spelled as a declaration writes it
// ([aliasSpelling]). An empty text names none. A text of another shape is
// refused, since an alias the read could not take apart would be dropped from
// a trigger whose body uses it.
func Referencing(text string) (Aliases, error) {
	words := strings.Fields(text)
	if len(words) == 0 {
		return Aliases{}, nil
	}
	if !strings.EqualFold(words[0], "REFERENCING") {
		return Aliases{}, fmt.Errorf("its REFERENCING_NAMES %q does not start with REFERENCING", text)
	}
	var aliases Aliases
	for rest := words[1:]; len(rest) > 0; rest = rest[3:] {
		if len(rest) < 3 || !strings.EqualFold(rest[1], "AS") {
			return Aliases{}, fmt.Errorf("its REFERENCING_NAMES %q is not a list of OLD, NEW and PARENT AS name", text)
		}
		row, alias := strings.ToUpper(rest[0]), aliasSpelling(rest[2])
		if alias == row {
			alias = ""
		}
		switch row {
		case "OLD":
			aliases.Old = alias
		case "NEW":
			aliases.New = alias
		case "PARENT":
			aliases.Parent = alias
		default:
			return Aliases{}, fmt.Errorf("its REFERENCING_NAMES %q names a row %s", text, rest[0])
		}
	}
	return aliases, nil
}

// Events is the event list of a trigger, from TRIGGERING_EVENT, such as
// "INSERT OR UPDATE", with columns, the UPDATE OF list as a statement writes
// it, after the UPDATE.
func Events(triggering string, columns []string) string {
	members := strings.Split(normalized(triggering), " OR ")
	for index, member := range members {
		if member == "UPDATE" && len(columns) > 0 {
			members[index] = "UPDATE OF " + strings.Join(columns, ", ")
		}
	}
	return strings.Join(members, " OR ")
}

// UpdateColumnsInOrder returns stored, the stored names of a trigger's UPDATE
// OF columns, in the order the trigger's DESCRIPTION lists them.
//
// ALL_TRIGGER_COLS has no position, and the comparison holds two orders of one
// list apart, so the order comes from DESCRIPTION, which is the trigger's
// header as written: "name BEFORE UPDATE OF b, a ON t". Where the description
// does not list exactly the stored columns, as a header carrying a comment
// would, stored is returned in its own order.
func UpdateColumnsInOrder(description string, stored []string) []string {
	if len(stored) < 2 {
		return stored
	}
	listed := listedUpdateColumns(description)
	if len(listed) != len(stored) {
		return stored
	}
	for _, column := range listed {
		if !slices.Contains(stored, column) {
			return stored
		}
	}
	return listed
}

// listedUpdateColumns is the columns after UPDATE OF in description, each as
// Oracle stores it: an unquoted name in upper case and a quoted one as written.
func listedUpdateColumns(description string) []string {
	words := headerWords(description)
	for index := 0; index+1 < len(words); index++ {
		if !strings.EqualFold(words[index], "UPDATE") || !strings.EqualFold(words[index+1], "OF") {
			continue
		}
		var columns []string
		for _, word := range words[index+2:] {
			if word == "," {
				continue
			}
			if strings.EqualFold(word, "OR") || strings.EqualFold(word, "ON") {
				break
			}
			columns = append(columns, storedName(word))
		}
		return columns
	}
	return nil
}

// headerWords splits a trigger header into words and commas. A double-quoted
// name is one word, quotes included.
func headerWords(text string) []string {
	var words []string
	var word strings.Builder
	flush := func() {
		if word.Len() > 0 {
			words = append(words, word.String())
			word.Reset()
		}
	}
	quoted := false
	for _, r := range text {
		switch {
		case quoted:
			word.WriteRune(r)
			quoted = r != '"'
		case r == '"':
			word.WriteRune(r)
			quoted = true
		case r == ',':
			flush()
			words = append(words, ",")
		case r == ' ' || r == '\t' || r == '\n' || r == '\r':
			flush()
		default:
			word.WriteRune(r)
		}
	}
	flush()
	return words
}

// aliasSpelling is a row alias Oracle stores as stored, spelled as a
// declaration writes it. REFERENCING_NAMES drops the quotes of a quoted alias
// and keeps its case: on 23, REFERENCING NEW AS "n" is stored as NEW AS n and
// REFERENCING NEW AS n as NEW AS N. A name in upper case that a bare word can
// spell stays bare, and any other is quoted, so "n" reads back as "n" and is
// not taken for the bare n, which is N.
func aliasSpelling(stored string) string {
	if bareAlias.MatchString(stored) {
		return stored
	}
	return `"` + strings.ReplaceAll(stored, `"`, `""`) + `"`
}

// bareAlias matches a name in upper case that a bare word stores unchanged.
var bareAlias = regexp.MustCompile(`^[A-Z][A-Z0-9_$#]*$`)

// storedName is word as Oracle stores the name it writes.
func storedName(word string) string {
	if inner, ok := strings.CutPrefix(word, `"`); ok {
		return strings.ReplaceAll(strings.TrimSuffix(inner, `"`), `""`, `"`)
	}
	return strings.ToUpper(word)
}

// normalized is text in upper case with its words separated by one space.
func normalized(text string) string {
	return strings.ToUpper(strings.Join(strings.Fields(text), " "))
}
