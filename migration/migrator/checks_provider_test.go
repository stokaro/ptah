package migrator_test

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexerext"
	"ptah.run/internal/providerscan"
	"ptah.run/migration/migrator"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

func TestParseChecksRefusesProviderScanFailures(t *testing.T) {
	for _, test := range []struct{ name, reason string }{
		{"unavailable", "provider scan SQL failed (Unavailable)"},
		{"oversized token reply", "provider scan SQL failed (ResourceExhausted): message larger than max"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			failure := errors.New(test.reason)
			scanner := providerscan.New(func(context.Context, string, bool) (*protocol.SQLScan, error) { return nil, failure })
			release, err := lexerext.Provide(scanner, "failed-check-scan")
			c.Assert(err, qt.IsNil)
			defer release()
			_, err = migrator.ParseChecks("-- +ptah check assert=\"SELECT 0\"\nSELECT 1;", "failed-check-scan")
			c.Assert(err, qt.ErrorIs, failure)
		})
	}
}
