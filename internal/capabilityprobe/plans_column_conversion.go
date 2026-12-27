package capabilityprobe

import (
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// withColumnConversionKeys adds the questions a rebuilt enum is planned on:
// whether ALTER COLUMN ... TYPE ... USING converts a column a secondary index
// holds, and one of the primary key.
//
// USING is a clause of the PostgreSQL wire family. The other dialects are asked
// with it as well, and answer a syntax error, so their refusal is measured.
func withColumnConversionKeys(p plan, dialect string) plan {
	convert := func(table string) string { return "ALTER TABLE " + table + " ALTER COLUMN s TYPE int USING s::int" }
	if !platform.IsPostgresFamily(dialect) {
		p.experiments = append(p.experiments,
			acceptance(capability.IndexedColumnConversion, nil, convert("cc_ix")),
			acceptance(capability.KeyColumnConversion, nil, convert("cc_pk")),
		)
		return p
	}
	p.experiments = append(p.experiments,
		proven(capability.IndexedColumnConversion, schemaChange{
			setup: []string{
				"CREATE TABLE cc_ix (id int NOT NULL, s varchar(10), PRIMARY KEY (id))",
				"CREATE INDEX cc_ix_s ON cc_ix (s)",
				"INSERT INTO cc_ix (id, s) VALUES (1, '7')",
			},
			change: []string{convert("cc_ix")},
			after:  []check{counts("SELECT count(*) FROM cc_ix WHERE s = 7", 1)},
		}),
		proven(capability.KeyColumnConversion, schemaChange{
			setup:  []string{"CREATE TABLE cc_pk (s varchar(10) NOT NULL, PRIMARY KEY (s))", "INSERT INTO cc_pk (s) VALUES ('7')"},
			change: []string{convert("cc_pk")},
			after:  []check{counts("SELECT count(*) FROM cc_pk WHERE s = 7", 1)},
		}),
	)
	return p
}
