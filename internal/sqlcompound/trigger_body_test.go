package sqlcompound_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlcompound"
)

// token feeds one token to a state.
type token func(*sqlcompound.State)

// word feeds value as a word.
func word(value string) token {
	return func(state *sqlcompound.State) { state.Word(value) }
}

// colon feeds the colon that ends a label.
func colon(state *sqlcompound.State) { state.Symbol(":") }

// semicolon feeds a semicolon and leaves its answer unread.
func semicolon(state *sqlcompound.State) { state.KeepSemicolonInsideStatement() }

// TestAtTriggerBody_InsideBody feeds a MySQL trigger body to a state that
// starts at it and asks whether the text read so far is still inside the
// body. An END followed by IF, CASE, LOOP, WHILE or REPEAT closes no block,
// and an END followed by a label closes the block. A column named begin or end
// opens and closes nothing.
func TestAtTriggerBody_InsideBody(t *testing.T) {
	tests := []struct {
		name   string
		tokens []token
		want   bool
	}{
		{name: "nothing read", tokens: nil, want: false},
		{name: "an open block", tokens: []token{word("BEGIN"), word("SET")}, want: true},
		{name: "a closed block", tokens: []token{word("BEGIN"), word("SET"), semicolon, word("END")}, want: false},
		{
			name:   "a block ending after END IF",
			tokens: []token{word("BEGIN"), word("IF"), word("THEN"), word("SET"), semicolon, word("END"), word("IF")},
			want:   true,
		},
		{
			name:   "a block ending after END CASE",
			tokens: []token{word("BEGIN"), word("CASE"), word("WHEN"), word("THEN"), word("SET"), semicolon, word("END"), word("CASE")},
			want:   true,
		},
		{
			name:   "a labeled block closed with its label",
			tokens: []token{word("body"), colon, word("BEGIN"), word("SET"), semicolon, word("END"), word("body")},
			want:   false,
		},
		{name: "a nested block closed", tokens: []token{word("BEGIN"), word("BEGIN"), word("END")}, want: true},
		{name: "a column named end", tokens: []token{word("BEGIN"), word("SELECT"), word("end"), word("FROM")}, want: true},
		{
			name:   "a column named begin, then the block's END",
			tokens: []token{word("BEGIN"), word("SELECT"), word("begin"), word("FROM"), semicolon, word("END")},
			want:   false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state := sqlcompound.AtTriggerBody("mysql")
			for _, feed := range test.tokens {
				feed(&state)
			}

			c.Assert(state.InsideBody(), qt.Equals, test.want)
		})
	}
}

// TestAtTriggerBody_KeepsTheSemicolonsOfItsBody feeds a body with END IF and
// a nested labeled block to a state that starts at it, a semicolon after each
// row of tokens: every semicolon inside the body stays in the statement, and
// the one after the outermost END ends it.
func TestAtTriggerBody_KeepsTheSemicolonsOfItsBody(t *testing.T) {
	c := qt.New(t)
	state := sqlcompound.AtTriggerBody("mariadb")
	statements := [][]token{
		{word("BEGIN"), word("IF"), word("x"), word("THEN"), word("SET")},
		{word("END"), word("IF")},
		{word("inner"), colon, word("BEGIN"), word("SET")},
		{word("END"), word("inner")},
		{word("END")},
	}
	kept := make([]bool, 0, len(statements))
	for _, tokens := range statements {
		for _, feed := range tokens {
			feed(&state)
		}
		kept = append(kept, state.KeepSemicolonInsideStatement())
	}

	c.Assert(kept, qt.DeepEquals, []bool{true, true, true, true, false})
}
