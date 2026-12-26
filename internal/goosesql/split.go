package goosesql

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/internal/sqlscript"
)

// Options name the rules in which a reading departs from Goose's own. The zero
// value reads a file as Goose does.
//
// Each option is a rule of the Atlas community binary for a Goose file that Goose
// refuses. The Atlas-compatible reader sets them, because that binary runs such a
// file, keeps all of its SQL and records it, and a drop-in replacement runs it
// too.
type Options struct {
	// SQLAboveUp keeps the lines above the first Up as the start of the up
	// migration, and takes a file without a section as one up migration. A comment
	// that only resembles an annotation, such as `-- +goose Up the table`, stays a
	// comment above the first statement, where it can change nothing. Below that
	// statement it may be a misspelled Down, and is refused as Goose refuses it.
	SQLAboveUp bool
	// OpenBlock accepts a StatementBegin that no StatementEnd closes. The block
	// runs to the end of the file.
	OpenBlock bool
	// UpOnly is for a caller that drops the rollback. Nothing in the down section
	// stops the up migration then, except an Up, which would open a second up
	// section.
	UpOnly bool
}

// File is a Goose migration read apart.
type File struct {
	// Up and Down are the statements of each direction as Goose runs them. A
	// StatementBegin block whose text ends in no semicolon ends in one here, since
	// the annotations are its only boundary in Goose. The comments of a section
	// stay in it.
	Up   string
	Down string
	// WrittenUp is the up migration as the file writes it: no semicolon added, no
	// dollar sign of an ENVSUB section replaced, and the ENVSUB annotations kept.
	WrittenUp string
	// NoTransaction reports NO TRANSACTION, which covers the whole file.
	NoTransaction bool
	// HasUp reports a line that opens the up section.
	HasUp bool
}

// byteOrderMark hides the first line of a file from Goose.
const byteOrderMark = "\ufeff"

// Split reads the content of a Goose migration file into its up and down SQL.
//
// It refuses what Goose refuses, except where options say otherwise: an
// annotation Goose does not have, one out of place, and SQL above the first Up,
// which belongs to no section. Comments above the first Up are left out.
//
// Inside a StatementBegin block a line that only resembles an annotation is text
// of the statement, for example a comment in a function body. A section marker
// there is refused: with the StatementEnd above it missing or misspelled, the
// rollback would become the end of the up migration.
//
// The error names the line and not the file, which the caller knows.
func Split(content string, options Options) (File, error) {
	if err := checkByteOrderMark(content, options); err != nil {
		return File{}, err
	}
	reader := splitter{options: options}
	for index, line := range strings.Split(content, "\n") {
		if err := reader.read(line); err != nil {
			return File{}, fmt.Errorf("line %d: %w", index+1, err)
		}
	}
	switch {
	case reader.inBlock && !options.OpenBlock:
		return File{}, fmt.Errorf("line %d: -- +goose StatementBegin has no -- +goose StatementEnd below it", reader.blockLine)
	case reader.section == None && !options.SQLAboveUp:
		return File{}, errors.New("has no -- +goose Up, so Goose runs none of it")
	}
	reader.closeText()
	return File{
		Up:            reader.up.String(),
		Down:          reader.down.String(),
		WrittenUp:     reader.writtenUp.String(),
		NoTransaction: reader.noTransaction,
		HasUp:         reader.section != None,
	}, nil
}

// checkByteOrderMark refuses a file whose first line a byte order mark hides.
// Goose refuses every file that starts with one. With [Options.SQLAboveUp] the
// hidden line matters only where another marker follows it.
func checkByteOrderMark(content string, options Options) error {
	text, marked := strings.CutPrefix(content, byteOrderMark)
	if !marked {
		return nil
	}
	first, rest, _ := strings.Cut(text, "\n")
	if options.SQLAboveUp && (!HasAnnotation(first) || !HasSection(rest)) {
		return nil
	}
	return errors.New("line 1: the file starts with a byte order mark, which hides the line from Goose; " +
		"save the file without the mark")
}

// HasSection reports whether a line of content opens an up or a down section,
// which is what makes a file a Goose migration.
func HasSection(content string) bool {
	for line := range strings.SplitSeq(strings.TrimPrefix(content, byteOrderMark), "\n") {
		if annotation, _ := AnnotationOf(line); annotation == Up || annotation == Down {
			return true
		}
	}
	return false
}

// HasAnnotation reports whether content holds a line Goose reads as an
// annotation, one it refuses included.
func HasAnnotation(content string) bool {
	for line := range strings.SplitSeq(strings.TrimPrefix(content, byteOrderMark), "\n") {
		if annotation, err := AnnotationOf(line); err != nil || annotation != None {
			return true
		}
	}
	return false
}

// splitter is the state of [Split] between two lines.
type splitter struct {
	options Options
	// line is the number of the last line read.
	line int
	// section is the open section, [None] above the first Up.
	section Annotation
	// inBlock reports an open StatementBegin block, which blockLine opened.
	inBlock   bool
	blockLine int
	// envsub reports an open ENVSUB section.
	envsub bool
	// text holds the lines read since the last section or block boundary.
	text strings.Builder
	// up, down and writtenUp hold the lines before those in text.
	up, down, writtenUp strings.Builder
	noTransaction       bool
}

func (s *splitter) read(line string) error {
	s.line++
	annotation, err := AnnotationOf(line)
	if s.section == Down && s.options.UpOnly && annotation != Up {
		s.write(line)
		return nil
	}
	switch annotation {
	case NoTransaction:
		s.noTransaction = true
		return nil
	case EnvsubOn, EnvsubOff:
		s.envsub = annotation == EnvsubOn
		s.keepWritten(line)
		return nil
	case StatementEnd:
		return s.endBlock()
	case None:
		return s.readText(line, err)
	default:
	}
	switch {
	case s.inBlock:
		return fmt.Errorf("-- +goose %s stands inside the -- +goose StatementBegin block of line %d; "+
			"the -- +goose StatementEnd above it is missing or misspelled", annotation, s.blockLine)
	case annotation == StatementBegin:
		return s.beginBlock()
	default:
		return s.open(annotation)
	}
}

// open starts the up or the down section.
func (s *splitter) open(section Annotation) error {
	switch {
	case section == Up && s.section != None:
		return errors.New("a Goose migration has one -- +goose Up")
	case section == Down && s.section == None:
		return errors.New("-- +goose Down stands above -- +goose Up")
	case section == Down && s.section == Down:
		return errors.New("a Goose migration has one -- +goose Down")
	case s.section == None && !s.options.SQLAboveUp && !sqlscript.CommentOnly(s.text.String()):
		return errors.New("SQL stands above -- +goose Up, so it belongs to no section, and Goose refuses such a file")
	}
	s.closeText()
	s.section = section
	return nil
}

func (s *splitter) beginBlock() error {
	if s.section == None {
		return errors.New("-- +goose StatementBegin stands above -- +goose Up")
	}
	s.closeText()
	s.inBlock, s.blockLine = true, s.line
	return nil
}

// endBlock closes the statement of a block, whose text takes a semicolon where
// it ends in none.
func (s *splitter) endBlock() error {
	if !s.inBlock {
		return errors.New("-- +goose StatementEnd has no -- +goose StatementBegin above it")
	}
	s.inBlock = false
	statement := s.text.String()
	if closed := sqlscript.Terminated("", statement); closed != statement {
		s.text.Reset()
		s.text.WriteString(closed + "\n")
	}
	s.closeText()
	return nil
}

// readText adds one line that is no annotation. err is the reason Goose refuses
// it, for a line that resembles one.
//
// In an ENVSUB section the line is the one Goose runs. A comment line between
// statements is no part of what runs and stays as it is.
func (s *splitter) readText(line string, err error) error {
	if err != nil && !s.inBlock && !s.aboveSQL() {
		return err
	}
	s.keepWritten(line)
	if s.envsub && (s.inBlock || !strings.HasPrefix(strings.TrimSpace(line), "--")) {
		substituted, err := Substitute(line)
		if err != nil {
			return err
		}
		line = substituted
	}
	s.write(line)
	return nil
}

// aboveSQL reports that [Options.SQLAboveUp] applies and no statement stands
// above the next line.
func (s *splitter) aboveSQL() bool {
	return s.options.SQLAboveUp && s.section == None && sqlscript.CommentOnly(s.text.String())
}

func (s *splitter) write(line string) {
	s.text.WriteString(line)
	s.text.WriteByte('\n')
}

func (s *splitter) keepWritten(line string) {
	if s.section == Up || s.section == None && s.options.SQLAboveUp {
		s.writtenUp.WriteString(line)
		s.writtenUp.WriteByte('\n')
	}
}

// closeText moves the lines read so far into their section.
func (s *splitter) closeText() {
	switch {
	case s.section == Up, s.section == None && s.options.SQLAboveUp:
		s.up.WriteString(s.text.String())
	case s.section == Down:
		s.down.WriteString(s.text.String())
	}
	s.text.Reset()
}
