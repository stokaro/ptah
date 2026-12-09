package pgtable_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/dialect/postgres/pgtable"
)

// TestRefuseForeignPartition_RefusesATargetWithInlinePartitions holds the
// refusal to the capability key rather than to a dialect name: each target
// whose default preset has inline partitions refuses a partition key that
// holds no partition definitions, and names where to declare one instead.
func TestRefuseForeignPartition_RefusesATargetWithInlinePartitions(t *testing.T) {
	for _, target := range []string{"mysql", "mariadb"} {
		t.Run(target, func(t *testing.T) {
			c := qt.New(t)

			err := pgtable.RefuseForeignPartition(target)

			c.Assert(capability.ForDialect(target).Has(capability.InlinePartitions), qt.IsTrue)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*a partition key without partition definitions, such as an HCL partition block, on `+
				target+`; declare it with PARTITION BY in SQL or the platform property partition_by: `+
				`Ptah does not model this form of MySQL or MariaDB partitioning`)
		})
	}
}

// TestRefuseForeignPartition_AcceptsATargetWithoutInlinePartitions is the
// control: a target that keeps the PostgreSQL partition key has no inline
// partitions, and is not refused.
func TestRefuseForeignPartition_AcceptsATargetWithoutInlinePartitions(t *testing.T) {
	for _, target := range []string{"postgres", "yugabytedb"} {
		t.Run(target, func(t *testing.T) {
			c := qt.New(t)

			err := pgtable.RefuseForeignPartition(target)

			c.Assert(capability.ForDialect(target).Has(capability.InlinePartitions), qt.IsFalse)
			c.Assert(err, qt.IsNil)
		})
	}
}
