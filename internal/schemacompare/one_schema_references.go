package schemacompare

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tablelookup"
)

// refuseReferencesBeyondOneSchemaReads refuses a diff whose database side was
// read at one schema ([oneSchemaReads]) while the other side declares, in that
// schema, a foreign key to a table it declares in a schema the read left out.
//
// The comparison reads such a table as absent and plans to create it, and
// the key references it, so the plan is wrong on the database the key already
// works on. Measured on SQL Server 2025, a database holding dbo.u and s1.t,
// whose key references dbo.u, read through a URL naming schema s1 against a
// file declaring both and the key as REFERENCES u, planned CREATE TABLE
// [dbo].[u], which fails there. Reading the referenced schema as well would
// compare the rest of it too and plan to drop every table there the file does
// not declare, so the diff asks for the schemas instead.
//
// The reference resolves as the server reads it: a name without a schema in
// the session's default schema and then in dbo, as tablelookup.Scope says for
// the database side's connection.
func refuseReferencesBeyondOneSchemaReads(reads []oneSchemaRead) error {
	for _, read := range reads {
		if len(read.beyond) == 0 || read.declared == nil {
			continue
		}
		for _, key := range declaredForeignKeys(read.declared) {
			if !strings.EqualFold(key.owner.Schema, read.schema) {
				continue
			}
			resolved := tablelookup.ResolveReference(read.declared.Tables, key.owner, key.reference, read.references)
			for _, table := range read.declared.Tables {
				if table.QualifiedName() != resolved ||
					!slices.ContainsFunc(read.beyond, func(name string) bool { return strings.EqualFold(name, table.Schema) }) {
					continue
				}
				return fmt.Errorf("%s declares %s with a foreign key to %s, in schema %q, and the %s database was read at schema %q alone, "+
					"so the plan would create %s: pass --schemas %s,%s to compare both",
					read.other, key.owner.QualifiedName(), table.QualifiedName(), table.Schema, read.side, read.schema,
					table.QualifiedName(), read.schema, table.Schema)
			}
		}
	}
	return nil
}

// declaredForeignKey is one foreign key of a desired state: the table that
// declares it and the reference as written.
type declaredForeignKey struct {
	owner     schemamodel.Table
	reference string
}

// declaredForeignKeys lists the foreign keys database declares, on a column
// and as a table constraint.
func declaredForeignKeys(database *schemamodel.Database) []declaredForeignKey {
	var keys []declaredForeignKey
	for _, field := range database.Fields {
		if field.Foreign == "" {
			continue
		}
		for _, table := range database.Tables {
			if table.StructName == field.StructName {
				keys = append(keys, declaredForeignKey{owner: table, reference: schemaprep.ParseForeignKeyReference(field.Foreign).Table})
			}
		}
	}
	for _, constraint := range database.Constraints {
		if !strings.EqualFold(strings.TrimSpace(constraint.Type), "FOREIGN KEY") || constraint.ForeignTable == "" {
			continue
		}
		for _, table := range database.Tables {
			if schemaprep.ConstraintBelongsToTable(constraint, table) {
				keys = append(keys, declaredForeignKey{owner: table, reference: constraint.ForeignTable})
			}
		}
	}
	return keys
}
