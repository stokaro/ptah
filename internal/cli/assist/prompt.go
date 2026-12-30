package assist

// Bubble Tea owns the interactive chat editor. Scripted chat shares
// one reader for questions and approvals. Explain needs only approvals.

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"golang.org/x/term"
)

// The interactive surface reads a line two ways, and which one it gets depends
// on what is on the other end of stdin.
//
// At a real terminal the line is edited: arrow keys move the cursor, Up walks
// the history, Alt-arrows move by word, Home and End jump, Ctrl-W and Ctrl-U
// delete, Tab completes a directive, and a multi-line paste arrives as one
// line instead of being run a line at a time. Reading with bufio gives none of
// that. The terminal driver is in cooked mode, so it knows about Backspace and
// nothing else: an arrow key reaches the program as the three bytes the
// terminal sent, and `ESC [ D` ends up inside the question. That was the
// behaviour this file replaces -- typing `hello` and pressing Left left
// `hello^[[D` on screen and sent it to the model.
//
// Everywhere else -- a pipe, a file, a test, CI -- stdin is not a terminal,
// raw mode is neither available nor wanted, and the bufio path stays exactly
// as it was. That seam is what keeps the surface scriptable, and every
// existing test drives it.

type approvalPrompt interface {
	confirm(prompt string) (string, error)
}

// newPrompter gives explain a terminal confirmation only when both
// streams are terminals. Redirected input stays in line mode.
func newPrompter(in io.Reader, out io.Writer) approvalPrompt {
	if atTerminal(in, out) {
		return newTermPrompter(in.(*os.File), out.(*os.File))
	}
	return newPlainPrompter(in, out)
}

func newPlainPrompter(in io.Reader, out io.Writer) *plainPrompter {
	return &plainPrompter{reader: bufio.NewReader(in), out: out}
}

// atTerminal reports whether both halves are a terminal.
//
// Both, deliberately: reading in raw mode while output goes somewhere else
// leaves the echo on a screen nobody is looking at. It is the one decision
// that separates the interactive surface from the scripted one, so it is
// written once and both callers ask it.
func atTerminal(in io.Reader, out io.Writer) bool {
	inFile, inOK := in.(*os.File)
	outFile, outOK := out.(*os.File)
	return inOK && outOK &&
		term.IsTerminal(int(inFile.Fd())) && term.IsTerminal(int(outFile.Fd()))
}

// plainPrompter is the scripted path: one buffered reader, as before.
//
// One reader for the whole surface, deliberately. The approval prompt and the
// question prompt read the same stdin, and two buffered readers would each
// hold a partial line, so the second would consume what the first was waiting
// for.
type plainPrompter struct {
	reader *bufio.Reader
	out    io.Writer
}

func (p *plainPrompter) ask(prompt string) (string, error) { return p.read(prompt) }

func (p *plainPrompter) confirm(prompt string) (string, error) { return p.read(prompt) }

// read is both of them: with no line editor there is no history to keep out of.
func (p *plainPrompter) read(prompt string) (string, error) {
	fmt.Fprint(p.out, prompt)
	line, err := p.reader.ReadString('\n')
	return strings.TrimRight(line, "\r\n"), err
}

// termPrompter reads a single approval for assist explain.
type termPrompter struct {
	in       *os.File
	out      *os.File
	terminal *term.Terminal
}

func newTermPrompter(in, out *os.File) *termPrompter {
	p := &termPrompter{in: in, out: out}
	p.terminal = term.NewTerminal(struct {
		io.Reader
		io.Writer
	}{in, out}, "")
	return p
}

// confirm restores terminal settings before the caller handles the reply.
func (p *termPrompter) confirm(prompt string) (string, error) {
	state, err := term.MakeRaw(int(p.in.Fd()))
	if err != nil {
		// No raw mode: fall back rather than fail. A terminal that refuses it
		// still reads lines, just without the editing.
		fmt.Fprint(p.out, prompt)
		line, readErr := bufio.NewReader(p.in).ReadString('\n')
		return strings.TrimRight(line, "\r\n"), readErr
	}
	defer func() { _ = term.Restore(int(p.in.Fd()), state) }()

	// Bracketed paste is what makes a pasted block one question. Without it
	// the terminal sends the newlines inside the paste as Enter, and a
	// three-line paste asks three questions, the first two of them fragments.
	// It is turned off again below, because a terminal left in that mode
	// confuses the shell this program returns to.
	p.terminal.SetBracketedPasteMode(true)
	defer p.terminal.SetBracketedPasteMode(false)

	p.terminal.SetPrompt(prompt)
	line, err := p.terminal.ReadLine()
	return strings.TrimRight(line, "\r\n"), err
}

// interactiveDirectives is every directive the loop answers, including the
// spellings runDirective accepts as synonyms, so Tab completes what the loop
// will actually run rather than what the help text lists.
var interactiveDirectives = []string{"/exit", "/help", "/quit", "/session", "/tools", "/trace"}

// directivesWithPrefix is the completion set for one partial directive, in a
// stable order so the single-match test means the same thing on every run.
func directivesWithPrefix(prefix string) []string {
	var matches []string
	for _, directive := range interactiveDirectives {
		if strings.HasPrefix(directive, prefix) {
			matches = append(matches, directive)
		}
	}
	sort.Strings(matches)
	return matches
}
