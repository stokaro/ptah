package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// unexpectedReply compares a reply with the one the author expects, and says
// where they differ first. An empty result is an equal reply, or a call
// without an expectation.
func unexpectedReply(got, want proto.Message) []string {
	if want == nil || proto.Equal(got, want) {
		return nil
	}
	return []string{"the reply is not the expected one: " + difference("", got.ProtoReflect(), want.ProtoReflect())}
}

// unexpectedTables looks for each table the author expects after a change in
// the read, and says where the two differ first, without what differs in each
// run; see [clearRunParts]. A table the author does not name is left alone,
// because the database may hold others.
func unexpectedTables(snapshot *protocol.Schema, want []*protocol.Table) []string {
	var failures []string
	for _, expected := range want {
		identity := expected.GetIdentity()
		position := slices.IndexFunc(snapshot.GetTables(), func(table *protocol.Table) bool { return sameTable(table.GetIdentity(), identity) })
		if position < 0 {
			failures = append(failures, fmt.Sprintf("after the change, the read has no table %s; it holds %s", tableText(identity), tablesText(snapshot.GetTables())))
			continue
		}
		read := proto.CloneOf(snapshot.GetTables()[position])
		expected = proto.CloneOf(expected)
		clearRunParts(read.ProtoReflect())
		clearRunParts(expected.ProtoReflect())
		if !proto.Equal(read, expected) {
			failures = append(failures, fmt.Sprintf("after the change, table %s is not the expected one: %s", tableText(identity),
				difference("", read.ProtoReflect(), expected.ProtoReflect())))
		}
	}
	return failures
}

// sameTable reports whether two identities name one table of a database.
func sameTable(a, b *protocol.Reference) bool {
	return a.GetCatalog() == b.GetCatalog() && a.GetSchema() == b.GetSchema() && a.GetName() == b.GetName() && slices.Equal(a.GetPath(), b.GetPath())
}

// tableText names a table by the parts [sameTable] compares.
func tableText(identity *protocol.Reference) string {
	text := strconv.Quote(identity.GetName())
	if len(identity.GetPath()) != 0 {
		text += fmt.Sprintf(" at path %q", identity.GetPath())
	}
	if identity.GetSchema() != "" {
		text += fmt.Sprintf(" in schema %q", identity.GetSchema())
	}
	if identity.GetCatalog() != "" {
		text += fmt.Sprintf(" of catalog %q", identity.GetCatalog())
	}
	return text
}

// maxTablesText bounds how many tables a failure lists.
const maxTablesText = 10

func tablesText(tables []*protocol.Table) string {
	if len(tables) == 0 {
		return "none"
	}
	names := make([]string, 0, maxTablesText+1)
	for _, table := range tables[:min(len(tables), maxTablesText)] {
		names = append(names, tableText(table.GetIdentity()))
	}
	if more := len(tables) - maxTablesText; more > 0 {
		names = append(names, fmt.Sprintf("and %d more", more))
	}
	return strings.Join(names, ", ")
}

// clearRunParts clears, in every identity message holds, the database, which
// differs in each run, and the display name, which may spell it and which no
// comparison of identities reads.
func clearRunParts(message protoreflect.Message) {
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		switch {
		case field.Name() == "database", field.Name() == "display_name":
			message.Clear(field)
		case field.IsMap() || field.Message() == nil:
		case field.IsList():
			for i := range value.List().Len() {
				clearRunParts(value.List().Get(i).Message())
			}
		default:
			clearRunParts(value.Message())
		}
		return true
	})
}

// difference names the first field, in the order the protocol declares them,
// in which got is not want.
func difference(path string, got, want protoreflect.Message) string {
	fields := want.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		if !got.Has(field) && !want.Has(field) || got.Has(field) && want.Has(field) && got.Get(field).Equal(want.Get(field)) {
			continue
		}
		name := path + string(field.Name())
		switch {
		case field.IsList():
			return listDifference(name, field, got.Get(field).List(), want.Get(field).List())
		case field.IsMap():
			return name + " holds other entries"
		case field.Message() != nil && got.Has(field) && want.Has(field):
			return difference(name+".", got.Get(field).Message(), want.Get(field).Message())
		default:
			return fmt.Sprintf("%s is %s, not %s", name, fieldText(field, got.Has(field), got.Get(field)), fieldText(field, want.Has(field), want.Get(field)))
		}
	}
	return "a field this SDK does not know"
}

func listDifference(name string, field protoreflect.FieldDescriptor, got, want protoreflect.List) string {
	for i := range min(got.Len(), want.Len()) {
		if got.Get(i).Equal(want.Get(i)) {
			continue
		}
		element := fmt.Sprintf("%s[%d]", name, i)
		if field.Message() != nil {
			return difference(element+".", got.Get(i).Message(), want.Get(i).Message())
		}
		return fmt.Sprintf("%s is %s, not %s", element, fieldText(field, true, got.Get(i)), fieldText(field, true, want.Get(i)))
	}
	return fmt.Sprintf("%s has %d entries, not %d", name, got.Len(), want.Len())
}

// maxFieldText bounds how much of a value a difference shows.
const maxFieldText = 200

func fieldText(field protoreflect.FieldDescriptor, set bool, value protoreflect.Value) string {
	switch {
	case !set && (field.HasPresence() || field.Message() != nil):
		return "unset"
	case field.Message() != nil:
		return "set"
	case field.Enum() != nil:
		if known := field.Enum().Values().ByNumber(value.Enum()); known != nil {
			return string(known.Name())
		}
		return strconv.Itoa(int(value.Enum()))
	case field.Kind() == protoreflect.StringKind:
		return quoted(value.String())
	case field.Kind() == protoreflect.BytesKind:
		return quoted(string(value.Bytes()))
	default:
		return fmt.Sprint(value.Interface())
	}
}

func quoted(text string) string {
	if len(text) > maxFieldText {
		return strconv.Quote(text[:maxFieldText]) + "..."
	}
	return strconv.Quote(text)
}
