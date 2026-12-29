//go:build !js

package errorkind_test

import (
	"fmt"
	"testing"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/sijms/go-ora/v3/network"

	"ptah.run/internal/errorkind"
)

func TestTargetDriverAnswers(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want errorkind.Kind
	}{
		{"sql server login", mssql.Error{Number: 18456}, errorkind.AuthenticationFailed},
		{"sql server database", mssql.Error{Number: 4060}, errorkind.DatabaseNotFound},
		{"sql server permission", mssql.Error{Number: 229}, errorkind.PermissionDenied},
		{"sql server unrelated", mssql.Error{Number: 516}, ""},
		{"oracle login", &network.OracleError{ErrCode: 1017}, errorkind.AuthenticationFailed},
		{"oracle locked", &network.OracleError{ErrCode: 28000}, errorkind.AuthenticationFailed},
		{"oracle service", &network.OracleError{ErrCode: 12514}, errorkind.DatabaseNotFound},
		{"oracle privilege", &network.OracleError{ErrCode: 1031}, errorkind.PermissionDenied},
		{"clickhouse login", &clickhouse.Exception{Code: 516}, errorkind.AuthenticationFailed},
		{"clickhouse database", &clickhouse.Exception{Code: 81}, errorkind.DatabaseNotFound},
		{"clickhouse access", &clickhouse.Exception{Code: 497}, errorkind.PermissionDenied},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			wrapped := fmt.Errorf("open: %w", test.err)
			c.Assert(errorkind.Classify(errorkind.TargetConnection(wrapped)), qt.Equals, test.want)
			c.Assert(errorkind.Classify(wrapped), qt.Equals, errorkind.Kind(""))
		})
	}
}
