package providerhost

// White-box testing required: lexicalRules is the one place where a rule a
// provider states becomes a rule the shared lexer reads, and a rule it leaves
// out changes no error a caller sees: the lexer reads the engine's text
// another way. The test compares both field lists, so a rule either side gains
// fails it.

import (
	"reflect"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/reflect/protoreflect"

	"ptah.run/core/platform/descriptor"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// rulesWithoutAField are the fields of a descriptor's lexical section that a
// provider engine does not state, each with the reason.
var rulesWithoutAField = map[string]string{
	"lexer": "names a lexer of the host's own; an engine whose text needs another lexer lists sql.scan",
}

// statedRule returns declared lexical rules that state field alone.
func statedRule(field protoreflect.FieldDescriptor) *protocol.QueryLexical {
	rules := &protocol.QueryLexical{}
	message := rules.ProtoReflect()
	value := map[protoreflect.Kind]protoreflect.Value{protoreflect.BoolKind: protoreflect.ValueOfBool(true), protoreflect.StringKind: protoreflect.ValueOfString("\u3000")}[field.Kind()]
	if field.IsList() {
		list := message.NewField(field).List()
		list.Append(protoreflect.ValueOfString("#"))
		value = protoreflect.ValueOfList(list)
	}
	message.Set(field, value)
	return rules
}

// TestLexicalRulesCarryEveryRuleOfADescriptor holds the message a provider
// states its engine's lexical rules in to the lexical section of a built-in
// dialect's descriptor: each rule has a field of the same name or a reason in
// rulesWithoutAField, and the host copies each field into that rule and into
// no other.
func TestLexicalRulesCarryEveryRuleOfADescriptor(t *testing.T) {
	declared := (&protocol.QueryLexical{}).ProtoReflect().Descriptor().Fields()
	section := reflect.TypeFor[descriptor.Lexical]()
	c := qt.New(t)
	c.Assert(declared.Len()+len(rulesWithoutAField), qt.Equals, section.NumField())
	for i := range declared.Len() {
		field := declared.Get(i)
		t.Run(string(field.Name()), func(t *testing.T) {
			c := qt.New(t)
			copied := reflect.ValueOf(lexicalRules(statedRule(field)))
			var set []string
			for j := range copied.NumField() {
				name, _, _ := strings.Cut(section.Field(j).Tag.Get("json"), ",")
				set = append(set, map[bool][]string{false: {name}}[copied.Field(j).IsZero()]...)
			}
			c.Assert(set, qt.DeepEquals, []string{string(field.Name())})
		})
	}
}
