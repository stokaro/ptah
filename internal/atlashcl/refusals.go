package atlashcl

import (
	"errors"
	"fmt"
	"strings"

	"github.com/hashicorp/hcl/v2"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/docrefusal"
	"ptah.run/internal/hcldiag"
	"ptah.run/internal/sourcepos"
)

// refusalAt returns the refusal of a document at rng. Its text names rng in
// front of the reason, in the form the HCL library writes a range.
func refusalAt(rng hcl.Range, format string, args ...any) error {
	reason := fmt.Errorf(format, args...)
	return refusalReading(rng, reason, fmt.Sprintf("parse HCL schema at %s: %v", rng, reason))
}

// refusalReading returns the refusal of a document at rng whose text is text
// and whose reason, without the position, is reason.
func refusalReading(rng hcl.Range, reason error, text string) error {
	return docrefusal.At(ptaherr.ParseError{
		File: rng.Filename, Line: rng.Start.Line, Column: rng.Start.Column, Offset: rng.Start.Byte, Err: reason,
	}, text)
}

// diagnosed returns the refusal the HCL library's diagnostics state, at the
// first error that points into the document. intro opens its text, and about,
// which names no position, the reason.
func diagnosed(intro, about string, diags hcl.Diagnostics) error {
	stated := hcldiag.Stable(diags).Error()
	text := intro + stated
	for _, diag := range diags {
		if diag.Severity != hcl.DiagError || diag.Subject == nil {
			continue
		}
		reason := strings.TrimPrefix(stated, diag.Subject.String()+": ")
		return refusalReading(*diag.Subject, errors.New(about+reason), text)
	}
	return errors.New(text)
}

// errorStart returns the byte offset in the document err points at, and false
// for a refusal that names no position.
func errorStart(err error) (int, bool) {
	at, placed := docrefusal.Position(err)
	if !placed {
		return 0, false
	}
	return at.Offset, true
}

// earliestError returns the refusal that points earlier in the document, of
// one the walk raised and one an owner raised for a block the walk claimed
// before it stopped. The document is refused where it is first wrong, whichever
// of the two read that place, so the order does not depend on when the owners
// run. A refusal that names no position yields to one that does: an owner's
// claimed block came earlier in the walk than the walk's own refusal, and a
// failing owner service says nothing about the document.
func earliestError(walkErr, ownerErr error) error {
	switch {
	case walkErr == nil:
		return ownerErr
	case ownerErr == nil:
		return walkErr
	}
	ownerAt, ownerKnown := errorStart(ownerErr)
	if !ownerKnown {
		return walkErr
	}
	if walkAt, walkKnown := errorStart(walkErr); walkKnown && walkAt < ownerAt {
		return walkErr
	}
	return ownerErr
}

// unnamedDocument is what the HCL library calls a document whose caller gave it
// no name.
const unnamedDocument = "schema.hcl"

// refusedDocument returns err as the refusal of the document data holds, which
// the caller calls filename.
func refusedDocument(data []byte, filename string, err error) error {
	if at, placed := docrefusal.Position(err); placed {
		countCharacters(at, data)
		if filename == "" {
			at.File = ""
		}
	}
	return docrefusal.Of(filename, err)
}

// countCharacters counts the position of at again from its byte offset in data.
// The library counts a column in grapheme clusters, and [ptaherr.ParseError]
// counts it in characters, as a refusal of a SQL document does.
func countCharacters(at *ptaherr.ParseError, data []byte) {
	if at.Column > 0 {
		at.Line, at.Column = sourcepos.Locate(string(data), at.Offset)
	}
}
