package sqlcompound_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlcompound"
)

// TestAtTriggerBody_InsideBody feeds a MySQL trigger body to a state that
// starts at it and asks whether the text read so far is still inside the
// body. An END followed by IF, CASE, LOOP, WHILE or REPEAT closes no block,
// and an END followed by a label closes the block.
func TestAtTriggerBody_InsideBody(t *testing.T) {
	tests := []struct {
		name  string
		words []string
		want  bool
	}{
		{name: "nothing read", words: nil, want: false},
		{name: "an open block", words: []string{"BEGIN", "SET"}, want: true},
		{name: "a closed block", words: []string{"BEGIN", "SET", "END"}, want: false},
		{name: "a block ending after END IF", words: []string{"BEGIN", "IF", "THEN", "END", "IF"}, want: true},
		{name: "a block ending after END CASE", words: []string{"BEGIN", "CASE", "WHEN", "THEN", "END", "CASE"}, want: true},
		{name: "a labeled block closed with its label", words: []string{"body", "BEGIN", "SET", "END", "body"}, want: false},
		{name: "a nested block closed", words: []string{"BEGIN", "BEGIN", "END"}, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state := sqlcompound.AtTriggerBody("mysql")
			for _, word := range test.words {
				state.Word(word)
			}

			c.Assert(state.InsideBody(), qt.Equals, test.want)
		})
	}
}

// TestAtTriggerBody_KeepsTheSemicolonsOfItsBody feeds a body with END IF and
// a nested block to a state that starts at it, a semicolon after each row of
// words: every semicolon inside the body stays in the statement, and the one
// after the outermost END ends it.
func TestAtTriggerBody_KeepsTheSemicolonsOfItsBody(t *testing.T) {
	c := qt.New(t)
	state := sqlcompound.AtTriggerBody("mariadb")
	statements := [][]string{
		{"BEGIN", "IF", "x", "THEN", "SET"},
		{"END", "IF"},
		{"inner", "BEGIN", "SET"},
		{"END", "inner"},
		{"END"},
	}
	kept := make([]bool, 0, len(statements))
	for _, words := range statements {
		for _, word := range words {
			state.Word(word)
		}
		kept = append(kept, state.KeepSemicolonInsideStatement())
	}

	c.Assert(kept, qt.DeepEquals, []bool{true, true, true, true, false})
}
