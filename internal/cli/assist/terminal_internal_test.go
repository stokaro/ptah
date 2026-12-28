package assist

// White-box testing required: the terminal model takes key and stream events
// directly. A scripted stdin runs the plain conversation instead.

import (
	"context"
	"testing"

	tea "charm.land/bubbletea/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/assistloop"
)

type blockedQuestion struct{ stopped chan error }

func (q blockedQuestion) ask(ctx context.Context, _ string, _ func(string)) (*assistloop.Result, error) {
	<-ctx.Done()
	q.stopped <- ctx.Err()
	return nil, ctx.Err()
}

func TestRunningQuestionCancelKeys(t *testing.T) {
	for _, key := range []tea.KeyPressMsg{{Code: tea.KeyEsc}, {Code: 'c', Mod: tea.ModCtrl}} {
		t.Run(key.Keystroke(), func(t *testing.T) {
			c := qt.New(t)
			q := blockedQuestion{make(chan error, 1)}
			m := newTUIModel(q, false)
			m.startCall("wait")
			defer m.cancel()
			m.Update(key)
			c.Assert(m.phase, qt.Equals, atPrompt)
			c.Assert(<-q.stopped, qt.ErrorIs, context.Canceled)
		})
	}
}

func TestTerminalFiltersBeforeRendering(t *testing.T) {
	c := qt.New(t)
	m := newTUIModel(nil, false)
	m.Update(fragmentMsg{text: "safe\x1b"})
	m.Update(fragmentMsg{text: "[J\u009b\a"})
	c.Assert(m.answer.String(), qt.Equals, "safe[J")
}
