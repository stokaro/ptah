package quickstart

import (
	"regexp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/doccommands"
)

// optInKey is the frontmatter key that puts a page under this runner.
//
// Opting in explicitly, rather than executing every page that happens to carry
// a Bash block, keeps an unrelated page from starting to run because someone
// pasted a command into it.
const optInKey = "quickstart"

// continuesKey names the page a reader is sent to next, as a path relative to
// the documentation root.
//
// A journey is a sequence, and #2995 is what a per-page runner cannot see: the
// quick start ended by deleting its own working directory and linked to a
// continuation whose first line assumed that directory. Every command on each
// page was correct, the link resolved, and the transition was impossible. A
// declared continuation is what lets the runner cross that boundary.
const continuesKey = "quickstartContinues"

var (
	fenceOpen  = regexp.MustCompile("^\\s*(`{3,}|~{3,})\\s*(\\S+)(.*)$")
	tabItemTag = regexp.MustCompile(`<TabItem\b[^>]*\blabel="([^"]*)"`)
	// expectationIntro is the sentence STYLE_GUIDE section 8 asks for, with the
	// stream named. The stream is what makes the assertion checkable, so it is
	// part of the pattern rather than a nicety.
	expectationIntro = regexp.MustCompile(`(?i)\bexpected output\b.*\bon standard (output|error)\s*:\s*$`)
	// expectationLead matches any sentence that announces output. A sentence
	// that leads with it and does not name a stream is refused: that is the
	// drift this pattern exists to catch.
	expectationLead = regexp.MustCompile(`(?i)\bexpected output\b`)
	codeSpan        = regexp.MustCompile("`([^`]+)`")
	filePathSpan    = regexp.MustCompile(`^[A-Za-z0-9_.][A-Za-z0-9_./-]*\.[A-Za-z0-9]+$`)
	frontmatterKey  = regexp.MustCompile(`^([A-Za-z0-9_-]+):\s*(.*)$`)
)

// entry is one block in page order, before it is split into per-shell programs.
type entry struct {
	kind         ActionKind
	line         int
	shells       []Shell
	path         string
	body         string
	expectations []Expectation
	exitCode     int
}

// Extract reads one page and returns what it publishes.
//
// A page without the opt-in key returns (nil, nil): not every documentation
// page is a quick start, and saying so is not an error. Every other refusal is
// an *ExtractError naming the line.
func Extract(path string, source []byte) (*Page, error) {
	lines := splitLines(source)
	front, body := splitFrontmatter(lines)
	if !isOptedIn(front) {
		return nil, nil
	}
	return extractPage(path, lines, body, front["title"], front[continuesKey])
}

// ExtractSkill reads one agent skill's SKILL.md and returns what it publishes.
//
// A skill needs no opt-in key, since every skill runs: the runner is how a
// skill stays true to the CLI it tells an agent to drive. Nor could it carry
// one, since the agents that load the file read its frontmatter, and a key
// they do not define is not Ptah's to add. The page is titled with the
// skill's name. A skill never continues into another page.
func ExtractSkill(path string, source []byte) (*Page, error) {
	lines := splitLines(source)
	front, body := splitFrontmatter(lines)
	return extractPage(path, lines, body, front["name"], "")
}

func splitLines(source []byte) []string {
	return strings.Split(strings.ReplaceAll(string(source), "\r\n", "\n"), "\n")
}

func extractPage(path string, lines []string, body int, title, continues string) (*Page, error) {
	entries, err := scanBlocks(path, lines, body)
	if err != nil {
		return nil, err
	}
	page := &Page{Path: path, Title: title, Continues: continues, Programs: make(map[Shell]*Program)}
	buildPrograms(page, entries)
	return page, nil
}

// splitFrontmatter returns the frontmatter keys and the index of the first body
// line. A page with no frontmatter has no keys and starts at line 0.
func splitFrontmatter(lines []string) (map[string]string, int) {
	front := make(map[string]string)
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "---" {
		return front, 0
	}
	for i := 1; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == "---" {
			return front, i + 1
		}
		if match := frontmatterKey.FindStringSubmatch(lines[i]); match != nil {
			front[match[1]] = strings.Trim(strings.TrimSpace(match[2]), `"'`)
		}
	}
	return front, len(lines)
}

func isOptedIn(front map[string]string) bool {
	return strings.EqualFold(front[optInKey], "true")
}

// scanner carries the state one pass over the page needs.
type scanner struct {
	path     string
	lines    []string
	entries  []entry
	tabLabel string
	// para is the paragraph being read, and lastPara the most recent complete
	// one. A fence is introduced by whichever is not empty, so a blank line
	// between the sentence and the block -- which is how markdown is written --
	// does not lose the introduction.
	para     []string
	lastPara []string
	// exitCode is the status the fence being read declared with exits=, and 0
	// for every fence that declared none. It is scanner state rather than a
	// parameter because a block is dispatched by language through one switch,
	// and threading it would give every arm an argument only two use.
	exitCode int
}

func scanBlocks(path string, lines []string, from int) ([]entry, error) {
	s := &scanner{path: path, lines: lines}
	for i := from; i < len(lines); i++ {
		line := lines[i]
		if match := fenceOpen.FindStringSubmatch(line); match != nil {
			end := closingFence(lines, i, match[1])
			language := strings.ToLower(match[2])
			// An HCL block can also be a fragment of a project file. Only
			// an explicit file block creates the project for later steps.
			if isIllustration(match[3]) || (language == "hcl" && strings.TrimSpace(match[3]) != "file") {
				// A page that teaches a command it cannot run here says so on
				// the fence, and the block keeps its language so a reader still
				// gets the highlighting.
				language = ""
			}
			exitCode, err := fenceExitCode(path, i+1, match[3])
			if err != nil {
				return nil, err
			}
			s.exitCode = exitCode
			if err := s.block(i, end, language); err != nil {
				return nil, err
			}
			s.exitCode = 0
			i = end
			s.para, s.lastPara = nil, nil
			continue
		}
		s.prose(line)
	}
	return s.entries, nil
}

// closingFence returns the index of the line that closes the fence opened at
// open, or the last line when the page never closes it. An unclosed fence is
// check-style's finding to report, not this runner's.
func closingFence(lines []string, open int, marker string) int {
	for i := open + 1; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if strings.HasPrefix(trimmed, marker) && strings.TrimSpace(strings.TrimLeft(trimmed, string(marker[0]))) == "" {
			return i
		}
	}
	return len(lines) - 1
}

// prose consumes one non-fence line: tab tags, paragraph breaks, and text.
func (s *scanner) prose(line string) {
	trimmed := strings.TrimSpace(line)
	if match := tabItemTag.FindStringSubmatch(trimmed); match != nil {
		s.tabLabel = match[1]
		return
	}
	if strings.Contains(trimmed, "</TabItem>") {
		s.tabLabel = ""
		return
	}
	if trimmed == "" {
		if len(s.para) > 0 {
			s.lastPara = s.para
			s.para = nil
		}
		return
	}
	if strings.HasPrefix(trimmed, "<") {
		// A component tag on its own line is markup, not an introduction.
		return
	}
	s.para = append(s.para, trimmed)
}

// isIllustration reports whether a fence's info string marks the block as one
// this page shows rather than runs.
//
// A reference page carries commands the runner must not execute -- one against
// a database the page never creates, one in a directory format it never builds
// -- and output quoted from a failure rather than captured from a step. Before
// this marker the only way to keep such a block out of a run was to drop its
// language, which check-style refuses and which costs the highlighting, so a
// page had to choose between two gates (stokaro/ptah#3018).
//
// The word sits after the language, where Starlight already reads fence
// options, so the block renders as it always did:
//
//	```bash illustration
//	ptah migrations repair --db-url "$DATABASE_URL" ...
//	```
func isIllustration(options string) bool {
	for field := range strings.FieldsSeq(options) {
		if strings.EqualFold(field, "illustration") {
			return true
		}
	}
	return false
}

// fenceExitCode reads an `exits=` option off a fence, and 0 when there is none.
//
// A step is expected to succeed, and the generated script stops on the first
// one that does not. That is the right default and it cannot express the
// journey a drift check belongs to: `ptah schema drift` exits 1 when it finds
// drift, which is the command working, and a page teaching a pipeline gate has
// nothing else to demonstrate (stokaro/ptah#3018).
//
// The status is declared rather than tolerated. A block saying "this may fail"
// would pass whether the command exited 1 or 3, and would keep passing after
// the command stopped failing at all -- which is the regression this page's
// reader would care about most.
//
//	```console exits=1
//	ptah schema drift --schema-file schema.sql --db-url "sqlite://app.db"
//	```
func fenceExitCode(path string, line int, options string) (int, error) {
	for field := range strings.FieldsSeq(options) {
		value, found := strings.CutPrefix(field, "exits=")
		if !found {
			continue
		}
		code, err := strconv.Atoi(value)
		if err != nil || code < 0 || code > 255 {
			return 0, &ExtractError{
				Path: path, Line: line,
				Problem: "exits= takes a process exit status from 0 to 255, not " + strconv.Quote(value),
			}
		}
		return code, nil
	}
	return 0, nil
}

// intro returns the sentence that introduces the block about to be read.
func (s *scanner) intro() string {
	para := s.para
	if len(para) == 0 {
		para = s.lastPara
	}
	return strings.TrimSpace(strings.Join(para, " "))
}

func (s *scanner) block(open, end int, language string) error {
	body := strings.Join(s.lines[open+1:end], "\n")
	switch language {
	case "bash", "sh", "shell":
		return s.step(open, Bash, body)
	case "powershell", "pwsh", "ps1":
		return s.step(open, PowerShell, body)
	case "console":
		return s.neutralStep(open, body)
	case "sql", "hcl":
		return s.file(open, body, language)
	case "text":
		return s.expectation(open, body)
	default:
		return nil
	}
}

// neutralStep records a console block, which is one command for both shells.
//
// The refusal below is about a shell-specific tab, and only a tab whose label
// selects one shell is that. A page may also tab something else -- the adoption
// page tabs four representations of one schema, SQL beside HCL, DBML and Go --
// and there the panel is not a shell at all, so a shell-neutral command inside
// it is exactly right. Refusing every tab made such a page choose between
// running its commands and keeping its layout (stokaro/ptah#3018).
func (s *scanner) neutralStep(line int, body string) error {
	if len(tabShells(s.tabLabel)) == 1 {
		return &ExtractError{
			Path: s.path, Line: line + 1,
			Problem: "a console block is shell-neutral and must sit outside a tab that selects one shell",
		}
	}
	if strings.TrimSpace(body) == "" {
		return &ExtractError{Path: s.path, Line: line + 1, Problem: "an empty console block runs nothing"}
	}
	// The runner executes the block as written, so a transcript would run its
	// prompts and its output. doccommands reads a console block by the same
	// predicate, which keeps the two agreeing on which lines are commands.
	if doccommands.Transcript(strings.Split(body, "\n")) {
		return &ExtractError{
			Path: s.path, Line: line + 1,
			Problem: `a console block on a quick start runs as written, so its "$ " prompts would run too; drop the prompts and put the output in its own block`,
		}
	}
	s.entries = append(s.entries, entry{kind: ActionStep, line: line + 1, shells: Shells(), body: body, exitCode: s.exitCode})
	return nil
}

func (s *scanner) step(line int, shell Shell, body string) error {
	scope := tabShells(s.tabLabel)
	if !slices.Contains(scope, shell) {
		return &ExtractError{
			Path: s.path, Line: line + 1,
			Problem: "a " + string(shell) + " block sits in the tab labeled \"" + s.tabLabel +
				"\", which selects the other shell; move it to the tab for its own shell",
		}
	}
	if strings.TrimSpace(body) == "" {
		return &ExtractError{Path: s.path, Line: line + 1, Problem: "an empty " + string(shell) + " block runs nothing"}
	}
	s.entries = append(s.entries, entry{kind: ActionStep, line: line + 1, shells: []Shell{shell}, body: body, exitCode: s.exitCode})
	return nil
}

func (s *scanner) file(line int, body, language string) error {
	path := filePathIn(s.intro())
	if path == "" {
		return &ExtractError{
			Path: s.path, Line: line + 1,
			Problem: "an " + language + ` block names no file: put the path in a code span in the sentence above it, ` +
				`or label a block that is not written to disk with a language other than "` + language + `"`,
		}
	}
	s.entries = append(s.entries, entry{kind: ActionFile, line: line + 1, shells: tabShells(s.tabLabel), path: path, body: body})
	return nil
}

func (s *scanner) expectation(line int, body string) error {
	intro := s.intro()
	match := expectationIntro.FindStringSubmatch(intro)
	if match == nil {
		if !expectationLead.MatchString(intro) {
			return &ExtractError{
				Path: s.path, Line: line + 1,
				Problem: "a text block that is not compared: introduce it with " +
					`"Expected output on standard output:" or "... on standard error:", ` +
					"or mark its fence with illustration",
			}
		}
		return &ExtractError{
			Path: s.path, Line: line + 1,
			Problem: `an output block that names no stream cannot be asserted: end its introduction with ` +
				`"on standard output:" or "on standard error:"`,
		}
	}

	stream := Stdout
	if strings.EqualFold(match[1], "error") {
		stream = Stderr
	}
	expectation := Expectation{Line: line + 1, Stream: stream, Lines: strings.Split(body, "\n")}

	// A shell-neutral step belongs to both shells, so both lookups land on the
	// same entry and the expectation would be attached twice -- checked twice
	// and counted twice, which inflates every published assertion count on a
	// page written with console blocks. Attach once per entry.
	attached := false
	carried := make(map[int]bool, len(Shells()))
	for _, shell := range tabShells(s.tabLabel) {
		index, ok := s.lastStep(shell)
		if !ok {
			continue
		}
		attached = true
		if carried[index] {
			continue
		}
		carried[index] = true
		s.entries[index].expectations = append(s.entries[index].expectations, expectation)
	}
	if !attached {
		return &ExtractError{
			Path: s.path, Line: line + 1,
			Problem: "an output block with no command block above it in the same tab asserts nothing",
		}
	}
	return nil
}

func (s *scanner) lastStep(shell Shell) (int, bool) {
	for i, candidate := range slices.Backward(s.entries) {
		if candidate.kind == ActionStep && slices.Contains(candidate.shells, shell) {
			return i, true
		}
	}
	return 0, false
}

// tabShells maps a TabItem label onto the shells its contents belong to. A
// block outside any tab belongs to every shell, which is what lets one output
// block serve both tabs of a set whose panels print the same thing.
func tabShells(label string) []Shell {
	lower := strings.ToLower(label)
	switch {
	case strings.Contains(lower, "powershell"), strings.Contains(lower, "windows"):
		return []Shell{PowerShell}
	case strings.Contains(lower, "bash"), strings.Contains(lower, "linux"),
		strings.Contains(lower, "macos"), strings.Contains(lower, "unix"):
		return []Shell{Bash}
	default:
		return Shells()
	}
}

// filePathIn returns the one path a sentence names in a code span, or "" when
// it names none or names more than one.
func filePathIn(intro string) string {
	found := ""
	for _, match := range codeSpan.FindAllStringSubmatch(intro, -1) {
		candidate := strings.TrimSpace(match[1])
		if !filePathSpan.MatchString(candidate) {
			continue
		}
		if found != "" {
			return ""
		}
		found = candidate
	}
	return found
}

// buildPrograms replays the entries once per shell. A shell gets a program only
// when the page gave it a command to run, so a file block that belongs to every
// tab does not invent a PowerShell program on a page that has no PowerShell.
func buildPrograms(page *Page, entries []entry) {
	for _, shell := range Shells() {
		if !hasStep(entries, shell) {
			continue
		}
		program := &Program{Shell: shell}
		number := 0
		for _, e := range entries {
			if !slices.Contains(e.shells, shell) {
				continue
			}
			action := Action{Kind: e.kind, Line: e.line, Path: e.path, Body: e.body,
				Expectations: e.expectations, ExitCode: e.exitCode}
			if e.kind == ActionStep {
				number++
				action.Number = number
			} else {
				action.Expectations = nil
			}
			program.Actions = append(program.Actions, action)
		}
		page.Programs[shell] = program
	}
}

func hasStep(entries []entry, shell Shell) bool {
	for _, e := range entries {
		if e.kind == ActionStep && slices.Contains(e.shells, shell) {
			return true
		}
	}
	return false
}
