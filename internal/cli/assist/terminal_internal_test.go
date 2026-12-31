package assist

// White-box testing required: the terminal model takes key and stream events
// directly. A scripted stdin runs the plain conversation instead.

import (
	"context"
	"errors"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	qt "github.com/frankban/quicktest"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"ptah.run/internal/aiprovider"
	"ptah.run/internal/assistsession"
)

type blockedQuestion struct{ stopped chan error }

func (q blockedQuestion) ask(ctx context.Context, _ string, _ func(string)) doneMsg {
	<-ctx.Done()
	q.stopped <- ctx.Err()
	return doneMsg{err: ctx.Err()}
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

// fullDisk is a session file on a file system with no space left.
type fullDisk struct{ assistsession.Discard }

func (fullDisk) Append(assistsession.Record) error { return errors.New("no space left on device") }

// oneTool offers the model something to call, which a run needs to start.
type oneTool struct{ toolSession }

func (oneTool) ListTools(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
	return &mcp.ListToolsResult{Tools: []*mcp.Tool{{Name: "describe_session"}}}, nil
}

// The person believes the conversation is saved, and the file is also the only
// place that keeps what stood behind an answer. Each answer says that it was
// not saved, and the conversation goes on.
func TestAnswerThatWasNotSaved_IsReportedBesideTheAnswer(t *testing.T) {
	c := qt.New(t)
	session := &loopSession{
		provider: aiprovider.NewFake(aiprovider.TextTurn("first"), aiprovider.TextTurn("second")),
		tools:    oneTool{}, talk: &conversation{recorder: fullDisk{}}, maxToolCalls: 1,
	}
	m := newTUIModel(session, false)
	m.inFlight = true // what the surface prints stays in the queue

	for _, answer := range []string{"first", "second"} {
		done := session.ask(t.Context(), "q", func(string) {})
		c.Assert(done.err, qt.IsNil)
		c.Assert(done.result.Answer, qt.Equals, answer)

		m.queue = nil
		m.Update(done)

		printed := strings.Join(m.queue, "\n")
		c.Assert(printed, qt.Contains, "ptah: the session was not saved: no space left on device")
		c.Assert(printed, qt.Contains, "1 turn(s)")
		c.Assert(m.phase, qt.Equals, atPrompt)
	}
}

func TestCanceledQuestionThatWasNotSaved_IsReported(t *testing.T) {
	c := qt.New(t)
	m := newTUIModel(nil, false)
	m.inFlight = true
	m.dropDone = true

	m.Update(doneMsg{err: context.Canceled, unsaved: errors.New("no space left on device")})

	c.Assert(m.queue, qt.HasLen, 1)
	c.Assert(m.queue[0], qt.Contains, "ptah: the session was not saved: no space left on device")
	c.Assert(m.dropDone, qt.IsFalse)
}

// The control: an exchange that was saved adds no line.
func TestSavedQuestion_PrintsNoNotice(t *testing.T) {
	c := qt.New(t)
	session := &loopSession{
		provider: aiprovider.NewFake(aiprovider.TextTurn("first")),
		tools:    oneTool{}, talk: &conversation{recorder: assistsession.Discard{}}, maxToolCalls: 1,
	}
	m := newTUIModel(session, false)
	m.inFlight = true

	m.Update(session.ask(t.Context(), "q", func(string) {}))

	c.Assert(strings.Join(m.queue, "\n"), qt.Not(qt.Contains), "not saved")
}

func TestTerminalFiltersBeforeRendering(t *testing.T) {
	c := qt.New(t)
	m := newTUIModel(nil, false)
	m.Update(fragmentMsg{text: "safe\x1b"})
	m.Update(fragmentMsg{text: "[J\u009b\a"})
	c.Assert(m.answer.String(), qt.Equals, "safe[J")
}
