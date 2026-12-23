package sqlschema

import "ptah.run/internal/parser"

// CanParse reports whether the grammar of dialect takes data, one document of a
// load. False means that no load of the document succeeds. True promises
// nothing more: what an owner's syntax and the statements mean is not looked
// at, because that can depend on the other documents, and a dialect that reads
// its documents as one load ([ReadsAsLoad]) always answers true.
//
// A caller that tries a document in one dialect after another asks this first,
// because it costs a parse of one document and not a read of the whole schema.
func CanParse(data []byte, dialect string, opts Options) bool {
	if ReadsAsLoad(dialect, opts.Owners) {
		return true
	}
	document := parser.NewParser(string(data),
		parser.WithDialect(dialect), parser.WithSQL(opts.Owners), parser.WithNameFolding(opts.NameFolding), parser.WithOneDatabase())
	return document.CheckGrammar() == nil
}
