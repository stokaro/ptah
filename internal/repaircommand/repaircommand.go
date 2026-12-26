// Package repaircommand spells the `ptah migrations repair` command that ends a
// dirty migration revision or removes the record of a repeatable migration.
// The migrator names it in the refusals of `ptah migrations up --allow-dirty`
// and of a rollback over repeatable migrations, and
// internal/cli/internal/dirtyhint names it in the hint `ptah migrations status`
// prints under the revision. Both read it here, so a refusal names the command
// the hint names for the same row, and never one the repair refuses.
package repaircommand

import (
	"fmt"
	"io/fs"
	"strings"

	"ptah.run/migration/migrationfile"
)

// Runner is the runner flag a command carries, with its leading space, or
// nothing for the default runner.
type Runner string

const (
	// DefaultRunner adds no flag.
	DefaultRunner Runner = ""
	// GolangMigrate is what every command carries for a body that opens and
	// closes transactions of its own, because only the golang-migrate runner
	// reads such a body with its transactions.
	GolangMigrate Runner = " --runner golang-migrate"
)

// CommandPrefix is how every command this package spells begins: the quote
// that opens it, the ptah binary and the migrations namespace. A text that
// holds it names a command only the ptah binary runs.
const CommandPrefix = "'ptah migrations "

// Selection is the flags that make a command read the migration directory and
// the revision table the command that names it reads, each with its leading
// space, or nothing where the defaults read them. Every command a refusal or a
// hint names carries it last: a repair of v1 without --revision-format atlas
// reads the Ptah revision table, which refuses the directory, and one without
// --migrations-schema reads the table of the default schema, which holds no
// row of a history the command that named it kept in another.
type Selection string

const (
	// AtlasDirectory selects a directory whose Atlas files only
	// --dir-format atlas reads. It comes before [AtlasTable] where both apply.
	AtlasDirectory Selection = " --dir-format atlas"
	// AtlasTable selects the Atlas revision table.
	AtlasTable Selection = " --revision-format atlas"
)

// Reading is how a command reads the migration directory and the revision
// table: what it hands the migrator it builds.
type Reading struct {
	// Dir is the migration directory, and nil for a provider that reads none.
	Dir fs.FS
	// DirFormat is the directory format the command selected.
	DirFormat migrationfile.DirFormat
	// AtlasRepeatables reports that R__<identity>.sql files of an Atlas
	// directory are read as repeatable migrations, which only the Atlas format
	// reads.
	AtlasRepeatables bool
	// AtlasTable reports that the command keeps an Atlas revision table.
	AtlasTable bool
	// Schema is the schema of the revision table as the command was given it,
	// on a flag or in its project file, and empty where it named none and the
	// default placement chose it.
	Schema string
	// Table is the name of the revision table as the command was given it,
	// and empty for the revision format's default name.
	Table string
}

// SelectionFor returns the flags a command that reads the directory and the
// table as reading does carries: [AtlasDirectory] when it reads Atlas files the
// default directory format would not read, [AtlasTable] for an Atlas revision
// table, and --migrations-schema and --migrations-table for a schema and a
// table the command was given, each value written as one shell word. It is
// empty where the defaults read all of them, so a command names no flag it
// does not need. The migrator's refusals and the hints of the commands that
// print a revision read it here, so a refusal and a hint name the same command
// for the same row.
func SelectionFor(reading Reading) Selection {
	var selection Selection
	if needsAtlasDirectory(reading) {
		selection += AtlasDirectory
	}
	if reading.AtlasTable {
		selection += AtlasTable
	}
	if reading.Schema != "" {
		selection += Selection(" --migrations-schema " + shellWord(reading.Schema))
	}
	if reading.Table != "" {
		selection += Selection(" --migrations-table " + shellWord(reading.Table))
	}
	return selection
}

// RepeatableSelectionFor is [SelectionFor] for a command that repairs the
// record of a repeatable migration. Over a directory read in the Atlas format,
// the record was written by a run that read R__<identity>.sql as a repeatable
// migration, so the repair reads the directory that way even where the command
// that names it does not, and tells a row whose file is still in the directory
// from one no file carries.
func RepeatableSelectionFor(reading Reading) Selection {
	reading.AtlasRepeatables = reading.DirFormat == migrationfile.DirFormatAtlas
	return SelectionFor(reading)
}

// needsAtlasDirectory reports that reading reads Atlas files the default
// directory format reads differently: Atlas repeatables are read only under
// the Atlas format, and the default reads Ptah files where the directory holds
// any. A directory with no Atlas file needs no flag, since there is nothing
// the flag would select.
func needsAtlasDirectory(reading Reading) bool {
	if reading.Dir == nil || reading.DirFormat != migrationfile.DirFormatAtlas {
		return false
	}
	if reading.AtlasRepeatables {
		versioned, _, err := migrationfile.DiscoverAtlasRepeatables(reading.Dir)
		return err == nil && len(versioned) > 0
	}
	versioned, err := migrationfile.Discover(reading.Dir, migrationfile.DirFormatAtlas)
	if err != nil || len(versioned) == 0 {
		return false
	}
	auto, err := migrationfile.Discover(reading.Dir, migrationfile.DirFormatAuto)
	return err != nil || len(auto) == 0 || auto[0].Format != migrationfile.DirFormatAtlas
}

// SetPrevious returns the command that records a rollback the operator
// finished by hand, quoted: it moves the revision boundary below the
// migration. The operator names the version before it, or 0 where it is the
// oldest migration in the directory.
func SetPrevious(selection Selection) string {
	return CommandPrefix + "set --version <previous>" + string(selection) + "'"
}

// Repair returns the repair command for version, quoted, with flags after the
// version, then runner and then selection. A version a shell would split or
// interpret, such as one holding a space or a semicolon, is written as one
// shell word in single quotes, so the command between the outer quotes runs
// as printed.
func Repair(version, flags string, runner Runner, selection Selection) string {
	return CommandPrefix + "repair --version " + shellWord(version) + flags + string(runner) + string(selection) + "'"
}

// shellWord returns value as one POSIX shell word: as it is when every byte is
// one no shell treats specially, and otherwise in single quotes, with each
// single quote it holds ending the quoted part, escaped, and starting the next.
func shellWord(value string) string {
	if value != "" && strings.Trim(value, shellSafe) == "" {
		return value
	}
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

// shellSafe holds the bytes a POSIX shell reads as themselves anywhere in a
// word.
const shellSafe = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-+,/:@%"

// RepeatableRepair returns the repair command that removes the record of the
// repeatable migration identity, quoted, with selection last. The identity is
// written as one shell word, as [Repair] writes a version. Without
// [AtlasTable] the repair reads the Ptah record, which holds no row an Atlas
// revision table's record holds.
func RepeatableRepair(identity string, selection Selection) string {
	return repeatableRepair(shellWord(identity), "", selection)
}

// RepeatableRestart is [RepeatableRepair] for a file that is still in the
// directory, which the repair removes the row of only when forced. The next up
// run then executes the file as new.
func RepeatableRestart(identity string, selection Selection) string {
	return repeatableRepair(shellWord(identity), " --force", selection)
}

// RepeatableRepairTemplate is [RepeatableRepair] with the placeholder
// <identity> where the identity goes, for a hint that names several records no
// file carries.
func RepeatableRepairTemplate(selection Selection) string {
	return repeatableRepair("<identity>", "", selection)
}

// RepeatableRollbackRepair is the repair a refusal to roll back over the
// record of repeatable migrations names, with the placeholder <identity> where
// each identity goes. It carries --force: the files are normally still in the
// directory, the repair removes a row a file still carries only when forced,
// and the next up run then executes the file as new against the rolled-back
// schema, which is what the rollback asks for.
func RepeatableRollbackRepair(selection Selection) string {
	return repeatableRepair("<identity>", " --force", selection)
}

// repeatableRepair is the quoted repair of the record of identity, written as
// the shell reads it, with flags after the identity and selection last.
func repeatableRepair(identity, flags string, selection Selection) string {
	return CommandPrefix + "repair --repeatable " + identity + flags + string(selection) + "'"
}

// Reconciled returns the repair command that records the migration applied
// once the operator has reconciled the database by hand. It ends every row
// whose recorded progress does not say what the database holds: a statement
// whose outcome is unknown, a transaction whose rollback may have left some
// statements in place, and a body whose statement count changed after
// the run. A plain repair refuses each of them, because it cannot show the
// rest of the body ran, so the command carries --force.
func Reconciled(version string, runner Runner, selection Selection) string {
	return Repair(version, " --force", runner, selection)
}

// FailedStatement is the statement of an up file that a run stopped in, for a
// revision row that cannot say what the database kept of it.
type FailedStatement struct {
	// Version is the migration's version as the revision names it.
	Version string
	// Index is the statement's 1-based place among the Total statements the run
	// recorded.
	Index, Total int
	// Changed reports that the file holds another number of statements now, so
	// a number the row recorded does not index into it. A resume from the first
	// statement still runs the file as it is.
	Changed bool
	// Unknown reports that the outcome of the whole statement is unknown, so
	// that a resume needs --force.
	Unknown bool
	// Unsaid reports that the row does not say what the database kept, because
	// another tool or an older Ptah wrote it. A run in one transaction counts
	// none of its statements, so the one that failed can come after Index, and
	// the statement after Index is no place to go on from.
	Unsaid bool
	// Runner is the runner the repair needs for the file. A file that opens its
	// own transactions, which [GolangMigrate] runs, cannot be resumed.
	Runner Runner
	// Selection makes the commands read the same directory and table.
	Selection Selection
}

// Endings returns the commands that end such a row, one for each answer the
// operator can find in the database, as the last part of a sentence that asks
// to inspect it. Only the operator can tell whether the statement has to run
// again, so a refusal and a hint name both. For an Unsaid row the answer is
// about every statement the row does not count.
func (s FailedStatement) Endings() string {
	record := Reconciled(s.Version, s.Runner, s.Selection)
	if s.Runner != DefaultRunner || s.Changed && s.Index > 1 {
		return fmt.Sprintf("finish what statement %d left undone, run the rest of the file yourself, then use %s", s.Index, record)
	}
	force := ""
	if s.Unknown {
		force = " --force"
	}
	resume := func(from int) string {
		return Repair(s.Version, fmt.Sprintf(" --resume-from %d%s", from, force), s.Runner, s.Selection)
	}
	if s.Unsaid {
		return fmt.Sprintf("if it kept nothing of statement %d and of the ones after it, use %s to run the file from there; "+
			"otherwise finish the file yourself, then use %s", s.Index, resume(s.Index), record)
	}
	rest := record
	if s.Index < s.Total && !s.Changed {
		rest = resume(s.Index + 1)
	}
	return fmt.Sprintf("if it kept nothing of statement %d, use %s to run the statement again; if the statement did its "+
		"work, or once you have finished it by hand, use %s", s.Index, resume(s.Index), rest)
}
