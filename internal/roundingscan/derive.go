package roundingscan

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlsafety"
	"ptah.run/internal/sqlservertype"
	"ptah.run/internal/storedtype"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// Held is a column of the database that a name a statement writes can mean.
type Held struct {
	// Table is the table's name as the scan reads it.
	Table string
	// Column is the column's name as the catalog spells it.
	Column string
	// Type is the type the database holds, as its catalog spells it.
	Type string
	// Collation is the column's effective collation. DatabaseCollation is
	// the default a SQL Server ALTER takes when it names none.
	Collation, DatabaseCollation string
}

// HeldColumn answers the columns of the database that table and column, as a
// statement names them, can mean, and none where the database holds no such
// column. Engines fold a name written without quotes differently, and some
// compare names without regard to case, so an answer that keeps every column
// whose name differs only in letter case reads each column the statement can
// convert.
type HeldColumn func(table tableref.Ref, column string) []Held

// FromStatements reads statements, written for dialect, and lists each column
// type change they make that would change a value the column holds
// ([typechange.Engine.Loses]), in statement order. The type held is what held
// answers for the column's first conversion, and the type an earlier
// statement of the list converts it to for a later one, so a column widened
// and then narrowed is read as it is narrowed. A dialect that states no
// condition at all lists nothing. One that states conditions but none for a
// change's kind lists the change, as [Changes] does, and [Refuse] refuses it.
// The engine of an executable provider lists nothing, even where its provider
// declares conditions ([roundingrules.Of]): the reading takes the grammar of
// ALTER TABLE from the dialect's descriptor, and a provider states none.
//
// It is how a saved plan's statements are read as they will run, whatever
// records the plan file carries. Each ALTER TABLE is read for the types it
// converts ([conversions]); a statement that holds several is divided into the
// statements the server runs from it first ([statementsOf]). An executable comment of the MySQL family is read as the
// SQL it holds, whatever version it names
// ([sqlsafety.SQLForAssessment]): the plan may run on a server that runs it.
// A type is read as the server stores it ([declaredType]), so a synonym or a
// quoted name converts the column it names. A conversion of a column in a
// table an earlier statement creates, or of a column an earlier statement
// adds, holds no value the plan did not write, and is left out; one created
// only IF NOT EXISTS is left out only where the database does not hold the
// column already.
//
// A type a statement converts a column to, and a type the column holds, is
// read as the server stores it through domains ([typechange.Domains.Resolve]):
// a domain's name is read as its base type, as the database holds it, or as a
// CREATE DOMAIN earlier in statements declares it, which takes the place of the
// database's.
//
// It returns an error, and no changes, for a statement whose statement
// boundaries the dialect's reader cannot find, for an ALTER TABLE that
// converts a type in a form this build cannot read, for a table name it cannot
// place, and for a converted column the database does not hold and no earlier
// statement creates: what such a statement converts cannot be told. A
// conversion from or to a type this build reads no values of, where either
// type holds digits ([typechange.Engine.Reads]), or a domain whose base type
// neither the database nor the statements declare among them, is listed as
// [Change.Unread], whose check counts every non-NULL value.
func FromStatements(dialect string, statements []string, held HeldColumn, domains typechange.Domains) ([]Change, error) {
	if !ReviewsStatements(dialect) {
		return nil, nil
	}
	described, _ := platform.Lookup(dialect)
	derivation := derivation{
		dialect: dialect, rules: described.Rounding, engine: typechange.EngineOf(described.Comparison), held: held,
		created: make(map[string]creation), converted: make(map[Held]Held), domains: domains,
		databaseDefault: described.Columns.CollationNames.DatabaseDefault,
	}
	for i, statement := range statements {
		parts, err := statementsOf(dialect, sqlsafety.SQLForAssessment(statement, dialect))
		if err != nil {
			return nil, fmt.Errorf("statement %d of the plan cannot be read, so the column types it converts cannot be told: %w", i+1, err)
		}
		for _, part := range parts {
			if err := derivation.read(part); err != nil {
				return nil, fmt.Errorf("statement %d of the plan %w", i+1, err)
			}
		}
	}
	return derivation.changes, nil
}

// derivation is the state [FromStatements] keeps across the statements of a
// plan.
type derivation struct {
	dialect string
	rules   descriptor.Rounding
	engine  typechange.Engine
	held    HeldColumn
	// databaseDefault is the COLLATE spelling that inherits the database's
	// default, where the dialect's DDL accepts one.
	databaseDefault string
	// created holds the tables earlier statements create and the columns
	// they add, by [createdKey].
	created map[string]creation
	// converted holds each column's type and collation after its last ALTER.
	converted map[Held]Held
	// domains are the domains the database holds, with each one an earlier
	// statement creates in place of the database's.
	domains typechange.Domains
	changes []Change
}

// creation is how a statement creates a table or adds a column.
type creation int

const (
	// notCreated is a statement that creates nothing.
	notCreated creation = iota
	// createdIfMissing is CREATE TABLE IF NOT EXISTS or ADD COLUMN IF NOT
	// EXISTS, which leave an object the database holds as it is.
	createdIfMissing
	// createdAlways is a creation that fails where the object exists, so a
	// later statement meets the object it made.
	createdAlways
)

// read reads one statement of the plan.
func (d *derivation) read(statement string) error {
	if ref, base, created := createdDomain(d.dialect, statement); created {
		d.domains = d.domains.Declare(ref.Schema, ref.Name, storedtype.Read(d.dialect, d.rules, base))
		return nil
	}
	if table, how := createdTable(d.dialect, statement); how != notCreated {
		ref, placed := writtenTable(d.dialect, table)
		if placed {
			d.create(createdKey(ref, ""), how)
		}
		return nil
	}
	altered, ok := readAlteration(d.dialect, statement)
	if !ok {
		if isAlterTable(d.dialect, statement) {
			return fmt.Errorf("alters a table in a form this build cannot read, so it cannot tell whether a column " +
				"type change rounds stored values")
		}
		return nil
	}
	ref, placed := writtenTable(d.dialect, altered.table)
	if !placed {
		return fmt.Errorf("alters the table %s, a name this build cannot place in a schema, so it cannot tell "+
			"which values a column type change rounds", altered.table)
	}
	for _, operation := range altered.operations {
		if column, how := addedColumn(d.dialect, operation); how != notCreated {
			d.create(createdKey(ref, column), how)
		}
	}
	read, err := conversions(d.dialect, statement)
	if err != nil {
		return fmt.Errorf("alters a table in a form this build cannot read, so it cannot tell whether a column "+
			"type change rounds stored values: %w", err)
	}
	for _, conversion := range read {
		if err := d.convert(conversion); err != nil {
			return err
		}
	}
	return nil
}

// create records a creation under key, keeping the stronger of two: a table
// created always and then again IF NOT EXISTS is still one the plan made.
func (d *derivation) create(key string, how creation) {
	d.created[key] = max(d.created[key], how)
}

// convert lists the change conversion makes to each column it can mean that
// would change a value the column holds, or that this build cannot read.
func (d *derivation) convert(conversion parser.ColumnTypeChange) error {
	column, named := storedtype.TokenName(d.dialect, lexer.Token{Type: lexer.TokenIdentifier, Value: conversion.Column})
	ref, placed := writtenTable(d.dialect, conversion.Table)
	if !named || !placed {
		return fmt.Errorf("converts column %s of table %s, names this build cannot read, so it cannot tell "+
			"which values the conversion rounds", conversion.Column, conversion.Table)
	}
	created := max(d.created[createdKey(ref, "")], d.created[createdKey(ref, column)])
	if created == createdAlways {
		return nil
	}
	matches := d.held(ref, column)
	switch {
	case len(matches) == 0 && created == createdIfMissing:
		return nil
	case len(matches) == 0:
		return fmt.Errorf("converts column %s of table %s, which the database does not hold under that name and "+
			"no earlier statement creates, so Ptah cannot read the values it would convert",
			conversion.Column, conversion.Table)
	}
	declared := d.domains.Resolve(d.rules.BuiltIns, storedtype.Of(d.dialect, conversion.Type))
	for _, match := range matches {
		current := match
		current.Type = d.domains.Resolve(d.rules.BuiltIns, strings.TrimSpace(match.Type))
		if earlier, ok := d.converted[match]; ok {
			current = earlier
		}
		destination := match
		destination.Type = declared
		change := Change{Table: match.Table, Column: match.Column, HeldType: current.Type, DeclaredType: declared}
		if d.rules.CodePage != "" {
			change.Collation = conversion.Collation
			destination.Collation = conversion.Collation
			if destination.Collation == "" || strings.EqualFold(destination.Collation, d.databaseDefault) {
				destination.Collation = match.DatabaseCollation
			}
			change.CodePageConversion = sqlservertype.CodePageString(current.Type) && sqlservertype.CodePageString(declared) &&
				!strings.EqualFold(current.Collation, destination.Collation)
		}
		d.converted[match] = destination
		loss, loses, unread := d.engine.Conversion(d.rules.BuiltIns, current.Type, declared)
		if !loses && !unread && !change.CodePageConversion {
			continue
		}
		change.Temporal, change.Unread = loss.Temporal, unread
		d.changes = append(d.changes, change)
	}
	return nil
}

// createdKey is the key under which [derivation] records a table, or a column
// of it, that an earlier statement creates: the names in lower case, so a
// spelling that differs only in case counts, and the schema only where the
// statement writes one.
func createdKey(ref tableref.Ref, column string) string {
	key := strings.ToLower(ref.Name)
	if ref.Qualified {
		key = strings.ToLower(ref.Schema) + "." + key
	}
	return key + "\x00" + strings.ToLower(column)
}

// writtenTable reads a table name as a statement writes it: name, schema.name,
// or the three-part database.schema.name or catalog.schema.name, whose first
// part names the database the connection reads.
func writtenTable(dialect, written string) (tableref.Ref, bool) {
	var parts []string
	for _, token := range words(dialect, written) {
		if name, ok := storedtype.TokenName(dialect, token); ok {
			parts = append(parts, name)
		}
	}
	switch len(parts) {
	case 1:
		return tableref.Ref{Name: parts[0]}, true
	case 2, 3:
		return tableref.Ref{Schema: parts[len(parts)-2], Name: parts[len(parts)-1], Qualified: true}, true
	default:
		return tableref.Ref{}, false
	}
}

// isAlterTable reports whether statement begins ALTER [ONLINE | IGNORE] TABLE.
func isAlterTable(dialect, statement string) bool {
	tokens := words(dialect, statement)
	i := 1
	if word := keyword(tokens, i); word == "online" || word == "ignore" {
		i++
	}
	return keyword(tokens, 0) == "alter" && keyword(tokens, i) == "table"
}

// ReviewsStatements reports whether deriving conversions from SQL requires
// a catalog read on this dialect.
func ReviewsStatements(dialect string) bool {
	described, found := platform.Lookup(dialect)
	return found && states(described.Rounding)
}
