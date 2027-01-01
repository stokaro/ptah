package ociartifact

import (
	"context"
	"fmt"
	"sync"
	"time"

	"oras.land/oras-go/v2/registry/remote/auth"

	"ptah.run/internal/cloudtoken"
	"ptah.run/internal/ecrref"
)

// ecrLoginMargin is how long before its expiry a login is replaced, so that one
// does not expire between the challenge and the request it signs.
const ecrLoginMargin = time.Minute

// ecrLogins keeps the login of each ECR registry a client signed in to. A push
// opens the repository several times, and each new login is a request to the ECR
// API, and to STS for a role.
type ecrLogins struct {
	mu     sync.Mutex
	logins map[ecrref.SignIn]cloudtoken.RegistryLogin
}

func (l *ecrLogins) get(ctx context.Context, signIn ecrref.SignIn) (auth.Credential, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	login, known := l.logins[signIn]
	if !known || time.Until(login.ExpiresAt) < ecrLoginMargin {
		var err error
		login, err = cloudtoken.AWSECRLogin(ctx, cloudtoken.AWSECROptions{
			Region: signIn.Region, DNSSuffix: signIn.DNSSuffix, FIPS: signIn.FIPS, RoleARN: signIn.RoleARN,
		})
		if err != nil {
			return auth.EmptyCredential, fmt.Errorf("sign in to %s: %w", signIn.Registry, err)
		}
		if l.logins == nil {
			l.logins = make(map[ecrref.SignIn]cloudtoken.RegistryLogin)
		}
		l.logins[signIn] = login
	}
	return auth.Credential{Username: login.Username, Password: login.Password}, nil
}
