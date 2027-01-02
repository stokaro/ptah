package capabilityprobe

import (
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// withIndexReplacement asks whether the server drops an index and adds another
// of the same name in one ALTER TABLE. The statement is the MySQL family's, so
// the other engines leave the key undecided: a refusal there would be about the
// spelling of DROP INDEX inside ALTER TABLE, not about the replacement.
func withIndexReplacement(p plan, dialect string) plan {
	if dialect != platform.MySQL && dialect != platform.MariaDB {
		p.undecided[capability.IndexReplacement] = "the key names the MySQL family's ALTER TABLE ... DROP INDEX, ADD INDEX; " +
			"this server drops an index with a statement of its own, so a refusal would answer a different question"
		return p
	}
	p.experiments = append(p.experiments, acceptance(capability.IndexReplacement,
		[]string{"CREATE TABLE ixr (n int, m int, KEY ixr_k (n))"},
		"ALTER TABLE ixr DROP INDEX ixr_k, ADD INDEX ixr_k (m)"))
	return p
}
