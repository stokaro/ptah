package migrationwrite

import (
	"cmp"
	"fmt"
	"strings"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/sqlscript"
)

// This file is the write half of `migrate diff`'s layout rules: given the
// planned migrations of one run, the FILES they become in each directory
// convention the verb can be pointed at.
//
// The names come from the functions `migrate new` uses,
// [atlasmigrateimport.AtlasFileName] and [atlasmigrateimport.ExternalFileNames],
// and for the same reason that file states: a name
// this composes has to be a name [atlasmigrateimport.SumFileNames] covers and
// the loader accepts, or the run would hand the operator a directory its own
// `migrate hash` does not cover and its own `migrate apply` cannot read.
// TestComposeMigrationArtifactsAreCoveredAndLoadable states that over both.
//
// Every shape below was measured against the pinned community binary v1.3.0 on
// 2026-08-08, by running `migrate diff demo --dir 'file://<empty>?format=<f>'`
// against a PostgreSQL dev database with one CREATE TABLE as the desired state:
//
//	golang-migrate  20260808232952_demo.up.sql    "-- create \"orders\" table\nCREATE TABLE …"
//	                20260808232952_demo.down.sql  "-- reverse: create \"orders\" table\nDROP TABLE …"
//	flyway          V20260808233006__demo.sql     forward
//	                U20260808233006__demo.sql     reverse
//	goose           20260808233014_demo.sql       "-- +goose Up\n…\n\n-- +goose Down\n…"
//	dbmate          20260808233023_demo.sql       "-- migrate:up\n…\n\n-- migrate:down\n…"
//	liquibase       20260808233032_demo.sql       "--liquibase formatted sql\n--changeset atlas:<v>-1\n…\n--rollback: …"
//
// In every case that binary's atlas.sum covered only the forward half — the
// `.up.sql`, the `V…` file, or the single file — which is what
// [atlasmigrateimport.SumFileNames] already computes per layout. The Liquibase
// rollback is the one spelling not copied: see [liquibaseRollbackPrefix].
//
// The SQL text itself is Ptah's own renderer's, not that binary's, on every
// layout including the native one. Matching the layout is what this closes;
// matching the generated DDL byte for byte never was, and is not, the contract.
const (
	// gooseUpDirective and gooseDownDirective are the annotations Goose needs
	// to recognize the two halves of a migration. A Goose file without them is
	// not an empty migration, it is an unparseable one.
	gooseUpDirective   = "-- +goose Up"
	gooseDownDirective = "-- +goose Down"
	// gooseNoTransactionDirective opts the whole Goose migration file out of
	// transaction wrapping. Because Goose keeps both directions in that file,
	// one leading directive represents a requirement from either half.
	gooseNoTransactionDirective = "-- +goose NO TRANSACTION"
	// dbmateUpDirective and dbmateDownDirective are dbmate's equivalents.
	dbmateUpDirective   = "-- migrate:up"
	dbmateDownDirective = "-- migrate:down"
	// dbmateNoTransactionOption is dbmate's own spelling for a migration half
	// that must not be wrapped in a transaction. dbmate documents it as an
	// option on the directive line, which is why this layout can express the
	// requirement where golang-migrate cannot (stokaro/ptah#1630).
	dbmateNoTransactionOption = " transaction:false"
	// liquibaseHeader is the first line of a Liquibase formatted-SQL changelog.
	liquibaseHeader = "--liquibase formatted sql"
	// liquibaseChangesetAuthor is the author half of the `author:id` pair on
	// the changeset line.
	//
	// It is `atlas` rather than `ptah` because the value identifies the FORMAT
	// convention a reader of this directory has to recognize, not the program
	// that wrote the line: a directory this verb writes is meant to be one the
	// community binary's own `migrate hash`, `validate` and `apply` read back,
	// and that binary writes `--changeset atlas:<version>-<n>`.
	liquibaseChangesetAuthor = "atlas"
	// flywayScriptConfigSuffix names a Flyway script configuration file, which
	// Flyway locates by the migration's own file name plus this suffix.
	flywayScriptConfigSuffix = ".conf"
	// flywayNoTransactionSetting is the line that file carries to opt its
	// migration out of transaction wrapping.
	flywayNoTransactionSetting = "executeInTransaction=false\n"
	// liquibaseNoTransactionAttribute opts a changeset out of transaction
	// wrapping. Liquibase takes it as an attribute on the changeset line, and
	// this layout writes ONE changeset carrying both directions, so the
	// attribute covers the pair the way Goose's whole-file directive does
	// rather than marking a direction the way dbmate's does.
	//
	// Liquibase documents the cost: with the attribute set and a changeset of
	// several statements, a failure part way through can leave DATABASECHANGELOG
	// inconsistent. That is the same trade the requirement itself carries -- a
	// statement that cannot run in a transaction cannot be rolled back as part
	// of one either (stokaro/ptah#1630).
	liquibaseNoTransactionAttribute = " runInTransaction:false"
	// liquibaseRollbackPrefix introduces one line of a changeset's rollback.
	// Liquibase adds each line's SQL and a line break to the changeset's
	// rollback, which is why a multi-line statement is emitted as several of
	// these rather than as one line carrying newlines.
	//
	// It is Liquibase's `--rollback <SQL>`, with one blank after the keyword,
	// and not the `--rollback: <SQL>` the pinned community binary v1.3.0
	// writes. Liquibase 5.0.4 reads a rollback line only with that blank
	// (`\s*--[\s]*rollback (.*)` in its formatted-SQL parser), and a line with
	// the colon is a comment in the changeset's SQL: measured on SQLite, the
	// changeset then has no rollback and rollback-count refuses it, where this
	// spelling drops the table. Copying the colon would lose the rollback the
	// plan wrote, so this is a deliberate difference, and strict mode keeps
	// it: the layout this writes is Ptah's in both profiles (stokaro/ptah#3752).
	liquibaseRollbackPrefix = "--rollback "
)

// ComposeMigrationArtifacts turns the planned migrations of one `migrate diff`
// run into the files a directory read as format consists of, in creation order.
//
// versions holds the version of each planned migration, as its file name spells
// it. name goes into each file name without its surrounding white space and
// otherwise unchanged, followed by the suffix of a migration that is one part of
// a plan split into several files. A name that the layout cannot carry is
// refused; see [atlasmigrateimport.ValidateAtlasName] and
// [atlasmigrateimport.ExternalFileNames].
//
// Without a name, a native Atlas file has the version alone, as the community
// binary writes it. An external layout gets [unnamedMigration] instead.
//
// The forward file is emitted before the rollback file of the same migration.
// The order is the caller's, not the layout's: staging writes them in this
// order, so an interrupted run leaves behind the file atlas.sum would have
// covered rather than an orphaned rollback half the integrity file cannot see.
func ComposeMigrationArtifacts(
	format atlasmigrateimport.Format,
	name string,
	versions []string,
	contents []MigrationFileContent,
) ([]PublicationArtifact, error) {
	if len(contents) == 0 {
		return nil, fmt.Errorf("migration SQL is empty")
	}
	name = strings.TrimSpace(name)
	artifacts := make([]PublicationArtifact, 0, 2*len(contents))
	for i, content := range contents {
		if err := validateForeignTransactionMode(format, content); err != nil {
			return nil, err
		}
		composed, err := composeMigrationArtifact(format, name, versions[i], content)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, composed...)
	}
	return artifacts, nil
}

// unnamedMigration stands in for an omitted name in an external layout.
//
// The community binary writes the version alone there, `<version>.up.sql`, and
// the source tool need not run that file: golang-migrate and Goose read a
// version only in front of an underscore. `migrate new` refuses for the same
// reason; see [atlasmigrateimport.ErrSkeletonNameRequired]. A plan that is
// already computed is worth more than that refusal.
const unnamedMigration = "migration"

// partName is the name of one file of a plan: name and the suffix of its part,
// which stands alone when there is no name.
func partName(name, suffix string) string {
	if name == "" {
		return strings.TrimPrefix(suffix, "_")
	}
	return name + suffix
}

func composeMigrationArtifact(
	format atlasmigrateimport.Format,
	name, version string,
	content MigrationFileContent,
) ([]PublicationArtifact, error) {
	part := partName(name, content.NameSuffix)
	if format == "" || ReadsNativeAtlasDir(format) {
		// The name is checked without the suffix, so whether it is refused does
		// not depend on how many files the plan takes.
		if err := atlasmigrateimport.ValidateAtlasName(name); err != nil {
			return nil, err
		}
		return []PublicationArtifact{{
			Name:     atlasmigrateimport.AtlasFileName(version, part),
			Contents: []byte(content.SQL),
		}}, nil
	}
	up, down, err := atlasmigrateimport.ExternalFileNames(format, version, cmp.Or(part, unnamedMigration))
	if err != nil {
		return nil, err
	}
	switch format {
	case atlasmigrateimport.FormatGolangMigrate:
		return pairedArtifacts(up, down, content), nil
	case atlasmigrateimport.FormatFlyway:
		return flywayArtifacts(up, down, content), nil
	case atlasmigrateimport.FormatGoose:
		return gooseArtifact(up, content), nil
	case atlasmigrateimport.FormatDBMate:
		return dbmateArtifact(up, content), nil
	case atlasmigrateimport.FormatLiquibase:
		return composeLiquibaseArtifact(up, version, content), nil
	default:
		return nil, fmt.Errorf("unknown migration import format %q", format)
	}
}

// dbmateArtifact composes the layout that marks each direction separately.
//
// dbmate keeps both directions in one file under a directive each and takes
// `transaction:false` as an option on that line, so a forward requirement and a
// rollback requirement are independent. Goose, below, has only a whole-file
// directive and has to opt the entire file out when either half needs it.
//
// Measured against dbmate v2.35.0 on PostgreSQL 17: a migration carrying the
// option applies a CREATE INDEX CONCURRENTLY that fails without it. Note the
// statement still has to be the only one in its send, but that is PostgreSQL's
// rule and not dbmate's -- a multi-statement send is an implicit transaction
// block on every layout, the native one included (stokaro/ptah#1630).
func dbmateArtifact(name string, content MigrationFileContent) []PublicationArtifact {
	up, down := dbmateUpDirective, dbmateDownDirective
	if content.NoTransaction {
		up += dbmateNoTransactionOption
	}
	if content.ReverseNoTransaction {
		down += dbmateNoTransactionOption
	}
	return directiveArtifact(name, up, down, content)
}

func gooseArtifact(name string, content MigrationFileContent) []PublicationArtifact {
	// BuildMigrationFileContents carries Atlas's directive in SQL because the
	// native layout writes that string directly. Goose needs its own whole-file
	// directive instead, so do not leak Atlas metadata into the source format.
	content.SQL = strings.TrimPrefix(content.SQL, AtlasTxModeNoneDirective+"\n\n")
	artifacts := directiveArtifact(name, gooseUpDirective, gooseDownDirective, content)
	if !content.NoTransaction && !content.ReverseNoTransaction {
		return artifacts
	}
	artifacts[0].Contents = append(
		[]byte(gooseNoTransactionDirective+"\n"),
		artifacts[0].Contents...,
	)
	return artifacts
}

// flywayArtifacts composes the layout whose no-transaction marker is a FILE.
//
// Flyway keeps the two directions in two migration files and takes the setting
// from a script configuration file named after each -- `V1__x.sql` is
// configured by `V1__x.sql.conf` -- so the directions are marked independently,
// as dbmate's are, but by adding an artifact rather than editing a line.
//
// The sidecar is written only when it says something. An empty `.conf` beside
// every migration would be noise in a directory the source tool also owns.
//
// It is deliberately not part of the Atlas integrity set: the file does not end
// in `.sql`, so SumFileNames does not select it and `migrate validate` neither
// covers nor rejects it. That matches what the community binary would do with a
// directory it did not write the sidecar into (stokaro/ptah#1630).
func flywayArtifacts(upName, downName string, content MigrationFileContent) []PublicationArtifact {
	artifacts := pairedArtifacts(upName, downName, content)
	if content.NoTransaction {
		artifacts = append(artifacts, flywayScriptConfig(upName))
	}
	if content.ReverseNoTransaction {
		artifacts = append(artifacts, flywayScriptConfig(downName))
	}
	return artifacts
}

func flywayScriptConfig(migrationName string) PublicationArtifact {
	return PublicationArtifact{
		Name:     migrationName + flywayScriptConfigSuffix,
		Contents: []byte(flywayNoTransactionSetting),
	}
}

// pairedArtifacts composes the two layouts that keep the rollback in a file of
// its own.
//
// The rollback file is written even when the run planned no reverse, and it is
// then empty. That is what the community binary's `migrate new` writes on these
// two layouts, and it is what keeps the pair complete: a golang-migrate
// migration whose `.down.sql` is missing is a migration the source tool cannot
// roll back past, while an empty one is a no-op it can.
func pairedArtifacts(upName, downName string, content MigrationFileContent) []PublicationArtifact {
	return []PublicationArtifact{
		{Name: upName, Contents: []byte(content.SQL)},
		{Name: downName, Contents: []byte(content.DownSQL)},
	}
}

// directiveArtifact composes the two layouts that keep both halves in one file
// under a directive each.
//
// The down section is emitted even when it is empty, because the directive is
// what makes the file parseable rather than what makes it useful: a Goose file
// carrying only `-- +goose Up` is a migration the source tool cannot roll back
// past, and both readers expect the pair.
func directiveArtifact(
	name, upDirective, downDirective string,
	content MigrationFileContent,
) []PublicationArtifact {
	var body strings.Builder
	body.WriteString(upDirective)
	body.WriteString("\n")
	body.WriteString(ensureTrailingNewline(content.SQL))
	body.WriteString("\n")
	body.WriteString(downDirective)
	body.WriteString("\n")
	body.WriteString(ensureTrailingNewline(content.DownSQL))
	return []PublicationArtifact{{Name: name, Contents: []byte(body.String())}}
}

// liquibaseChangesetAttributes returns the attributes the one changeset carries.
//
// The changeset holds both directions, so a requirement on either half opts the
// whole changeset out -- there is no narrower unit to mark.
func liquibaseChangesetAttributes(content MigrationFileContent) string {
	if !content.NoTransaction && !content.ReverseNoTransaction {
		return ""
	}
	return liquibaseNoTransactionAttribute
}

// composeLiquibaseArtifact composes the one layout whose rollback is attached
// to a changeset rather than appended as a block.
//
// # One changeset, where the community binary writes one per statement
//
// Measured on the pinned v1.3.0, a two-table diff produces two changesets there
// — `atlas:<version>-1` and `atlas:<version>-2` — each carrying its own
// forward statement and its own `--rollback:` line. This writes one changeset
// carrying the whole migration and every rollback line for it, and the
// difference is deliberate.
//
// Ptah plans the rollback of the migration in reverse dependency order.
// A forward statement has no required one-to-one pairing with a reverse
// statement. For example, a table and its two indexes can be removed with
// one DROP TABLE.
// Emitting a changeset per forward statement would therefore attach some
// statement's rollback to a different statement, and rolling back a single
// changeset would run SQL that does not undo it. One changeset per migration is
// the granularity Ptah can state truthfully: rolling it back runs the reverse
// of exactly what applying it ran.
//
// The cost is per-changeset rollback granularity, which is the ability to undo
// part of one migration. Nothing else moves: the file name, the covered set,
// the header and the changeset marker are the layout's, and the rollback is
// complete.
//
// A statement spanning several lines becomes several `--rollback` lines, which
// Liquibase joins into one rollback statement, a line break after each.
// Emitting it as a single line carrying newlines would end the rollback at the
// first one and silently drop the rest.
func composeLiquibaseArtifact(
	name, version string,
	content MigrationFileContent,
) []PublicationArtifact {
	var body strings.Builder
	body.WriteString(liquibaseHeader)
	body.WriteString("\n")
	fmt.Fprintf(&body, "--changeset %s:%s-1%s\n",
		liquibaseChangesetAuthor, version, liquibaseChangesetAttributes(content))
	body.WriteString(ensureTrailingNewline(content.Checks))
	for _, statement := range content.Statements {
		if statement.Change != "" {
			fmt.Fprintf(&body, "%s\n", sqlutil.LineComment(statement.Change))
		}
		sql := strings.TrimRight(statement.SQL, "\n")
		body.WriteString(sql)
		body.WriteString(sqlscript.Terminator(sql))
		body.WriteString("\n")
	}
	// A rollback line carries the statement alone, as the community binary
	// writes it: the change comments head the forward statements.
	for _, statement := range content.ReverseStatements {
		sql := strings.TrimRight(statement.SQL, "\n")
		for line := range strings.SplitSeq(sql+sqlscript.Terminator(sql), "\n") {
			body.WriteString(liquibaseRollbackPrefix)
			body.WriteString(line)
			body.WriteString("\n")
		}
	}
	return []PublicationArtifact{{Name: name, Contents: []byte(body.String())}}
}

func ensureTrailingNewline(sql string) string {
	if sql == "" || strings.HasSuffix(sql, "\n") {
		return sql
	}
	return sql + "\n"
}
