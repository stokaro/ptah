package descriptor_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
)

// withScanLock is a descriptor whose scan lock is lock.
func withScanLock(lock descriptor.ScanLock) descriptor.Dialect {
	described := head("alpha")
	described.ScanLock = lock
	return described
}

func TestNewRegistry_ScanLock_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		lock descriptor.ScanLock
	}{
		{name: "no lock", lock: descriptor.ScanLock{}},
		{name: "a lock the transaction ends", lock: descriptor.ScanLock{Table: "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"}},
		{name: "a session lock and its release", lock: descriptor.ScanLock{Table: "LOCK TABLES {table} WRITE", Release: "UNLOCK TABLES"}},
		{name: "one statement for every table", lock: descriptor.ScanLock{
			Table: "{table} WRITE", Tables: "LOCK TABLES {tables}", Release: "UNLOCK TABLES",
		}},
		{name: "no lock and why", lock: descriptor.ScanLock{Absent: "the engine has no table lock"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			described := withScanLock(test.lock)

			registry, err := descriptor.NewRegistry(described)

			c.Assert(err, qt.IsNil)
			got, found := registry.Lookup("alpha")
			c.Assert(found, qt.IsTrue)
			c.Assert(got.ScanLock, qt.DeepEquals, test.lock)
		})
	}
}

func TestNewRegistry_ScanLock_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		lock descriptor.ScanLock
		want string
	}{
		{
			name: "a lock that names no table",
			lock: descriptor.ScanLock{Table: "LOCK TABLE t IN SHARE MODE"},
			want: `invalid dialect descriptor: dialect "alpha": the scan lock "LOCK TABLE t IN SHARE MODE" has no {table}`,
		},
		{
			name: "a statement for every table without the entry of one",
			lock: descriptor.ScanLock{Tables: "LOCK TABLES {tables}", Release: "UNLOCK TABLES"},
			want: `invalid dialect descriptor: dialect "alpha": the scan lock states a statement for every table ` +
				`"LOCK TABLES {tables}" and no entry for one`,
		},
		{
			name: "a statement for every table that names none",
			lock: descriptor.ScanLock{Table: "{table} WRITE", Tables: "LOCK TABLES t WRITE", Release: "UNLOCK TABLES"},
			want: `invalid dialect descriptor: dialect "alpha": the scan lock "LOCK TABLES t WRITE" has no {tables}`,
		},
		{
			name: "a release without a lock",
			lock: descriptor.ScanLock{Release: "UNLOCK TABLES"},
			want: `invalid dialect descriptor: dialect "alpha": the scan lock states a release "UNLOCK TABLES" and no lock`,
		},
		{
			name: "a lock and a reason it has none",
			lock: descriptor.ScanLock{Table: "LOCK TABLES {table} WRITE", Absent: "none"},
			want: `invalid dialect descriptor: dialect "alpha": the scan lock states a lock and a reason it has none`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			registry, err := descriptor.NewRegistry(withScanLock(test.lock))

			c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(registry, qt.IsNil)
		})
	}
}
