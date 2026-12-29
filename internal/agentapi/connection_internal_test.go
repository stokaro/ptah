package agentapi

// White-box testing required: the public API opens real database connections.
// Inject driver errors here to cover each answer without a live server.

import (
	"crypto/x509"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/agentdiag"
)

func TestConnectionAnswersNeedOperator(t *testing.T) {
	for _, test := range []struct {
		err  error
		want agentdiag.Code
	}{
		{&mysql.MySQLError{Number: 1045}, agentdiag.CodeAuthenticationFailed},
		{&pgconn.PgError{Code: "3D000"}, agentdiag.CodeDatabaseNotFound},
		{&pgconn.PgError{Code: "42501"}, agentdiag.CodePermissionDenied},
		{x509.UnknownAuthorityError{}, agentdiag.CodeTLSFailed},
		{errors.New("other error"), agentdiag.CodeConnectionFailed},
	} {
		t.Run(string(test.want), func(t *testing.T) {
			c := qt.New(t)
			diagnostic := agentdiag.Of(connectionError(test.err))
			c.Assert(diagnostic.Code, qt.Equals, test.want)
			c.Assert(diagnostic.Actor, qt.Equals, agentdiag.ActorOperator)
			c.Assert(diagnostic.Retryable, qt.IsFalse)
		})
	}
}
