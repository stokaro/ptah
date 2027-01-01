// Package jsonreport declares the fields a versioned JSON report starts with.
//
// A native command prints a JSON document for a program to read. The document
// names its own shape, so that a reader can refuse one it does not know instead
// of reading the fields it recognizes. [ptah.run/internal/errorkind.Failure]
// carries the same two fields for a run that failed.
package jsonreport

// Header is the start of a versioned JSON report. A report type embeds it, or a
// command writes it in front of a type other packages use without it.
type Header struct {
	// ContractVersion is the version of this command's document. It rises when
	// a field changes meaning or leaves, or when the document takes a new
	// shape. A new field a reader may ignore is not a new version.
	ContractVersion int `json:"contract_version"`
	// Command is the native command that defines the document, without the
	// binary's name.
	Command string `json:"command"`
}
