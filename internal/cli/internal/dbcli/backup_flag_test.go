package dbcli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/internal/dbcli"
)

func TestServedBy_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		backups  []string
		backup   string
		wantName string
		wantLine string
	}{
		{
			name:     "a pull with no backup has one store and nothing to report",
			wantName: "",
			wantLine: "",
		},
		{
			name:     "the primary answered",
			backups:  []string{"s3://mirror/app"},
			wantName: "primary",
			wantLine: "Served by: primary\n",
		},
		{
			name:     "a backup answered",
			backups:  []string{"s3://mirror/app"},
			backup:   "s3://mirror/app:prod",
			wantName: "backup",
			wantLine: "Served by: backup s3://mirror/app:prod (the primary was unavailable)\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dbcli.ServedBy(test.backups, test.backup), qt.Equals, test.wantName)
			c.Assert(dbcli.ServedByLine(test.backups, test.backup), qt.Equals, test.wantLine)
		})
	}
}
