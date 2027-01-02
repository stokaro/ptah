package chcollection

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"ptah.run/internal/rolepassword"
)

// hiddenText is what every printed form of a [Secret] shows.
const hiddenText = "[secret]"

// Secret is a text that only [Secret.Reveal] returns: the value a declaration
// states for a key. Printing one with any verb of package fmt, logging it with
// package log/slog and encoding it as JSON show [hiddenText] instead. The text
// is held behind a function, so a printer that follows unexported fields by
// reflection meets a function and no text. The zero value holds none.
type Secret struct{ reveal func() string }

// NewSecret holds text.
func NewSecret(text string) Secret { return Secret{reveal: func() string { return text }} }

// IsZero reports a secret that holds no text. An empty text is one.
func (s Secret) IsZero() bool { return s.reveal == nil }

// Reveal returns the text, for the statement that stores it and for a
// comparison with what a server holds.
func (s Secret) Reveal() string {
	if s.reveal == nil {
		return ""
	}
	return s.reveal()
}

// Equal reports whether both hold the same text, or neither holds one.
func (s Secret) Equal(other Secret) bool {
	return s.IsZero() == other.IsZero() && s.Reveal() == other.Reveal()
}

// String returns a fixed text and never the secret.
func (Secret) String() string { return hiddenText }

// GoString returns a fixed text and never the secret.
func (Secret) GoString() string { return hiddenText }

// Format writes a fixed text for every verb and never the secret.
func (Secret) Format(state fmt.State, _ rune) { _, _ = state.Write([]byte(hiddenText)) }

// LogValue returns a fixed text and never the secret.
func (Secret) LogValue() slog.Value { return slog.StringValue(hiddenText) }

// MarshalJSON encodes a fixed text and never the secret.
func (Secret) MarshalJSON() ([]byte, error) { return json.Marshal(hiddenText) }

// Item is one key of a declared collection. Its value is never in the encoded
// model: a statement reads it from the variable, and the declaration that
// stated the value itself carries it beside the model, see [Item.Declared].
type Item struct {
	// Key is the key, such as `password`.
	Key string `json:"key"`
	// Variable is the environment variable the value is read from. Empty is
	// the one derived from the names of the collection and the key; see
	// [VariableOf].
	Variable string `json:"variable,omitempty"`
	// Overridable says whether a table or a query that uses the collection may
	// state the key with another value. Nil leaves that to the server.
	Overridable *bool `json:"overridable,omitempty"`

	declared Secret
	// read says that a server holds the key and no declaration states it, and
	// matches is the [Matcher] of that read.
	read    bool
	matches Matcher
}

// NewItem is the item of a declaration that states value: the value itself, or
// `$PTAH_SECRET_NAME`, a reference to the environment variable that holds it.
func NewItem(key, value string) Item {
	if variable, named := rolepassword.Named(strings.TrimSpace(value)); named {
		return Item{Key: key, Variable: variable}
	}
	return Item{Key: key, declared: NewSecret(value)}
}

// Declared is the value the declaration states itself. It is zero where the
// declaration names a variable, or states no value at all.
func (i Item) Declared() Secret { return i.declared }

// equal compares two items, their declared values among them.
func (i Item) equal(other Item) bool {
	return i.Key == other.Key && i.Variable == other.Variable && sameFlag(i.Overridable, other.Overridable) && i.declared.Equal(other.declared)
}

// statesValueOf reports whether both items state one value, or name one variable
// for it.
func (i Item) statesValueOf(other Item) bool {
	return i.Variable == other.Variable && i.declared.Equal(other.declared)
}

func (i Item) copied() Item {
	if i.Overridable != nil {
		i.Overridable = new(*i.Overridable)
	}
	return i
}

func sameFlag(a, b *bool) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }
