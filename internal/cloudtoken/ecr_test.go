package cloudtoken_test

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cloudtoken"
)

// ecrAPI answers the n-th request with answers[n], and the last one for good.
func ecrAPI(t *testing.T, answers ...func(http.ResponseWriter)) *atomic.Int64 {
	t.Helper()
	staticAWSEnvironment(t)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		answers[min(int(requests.Add(1)), len(answers))-1](w)
	}))
	t.Cleanup(server.Close)
	t.Setenv("AWS_ENDPOINT_URL_ECR", server.URL)
	return &requests
}

func ecrAnswer(status int, body string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(status)
		_, _ = fmt.Fprint(w, body)
	}
}

func ecrToken(text string) string {
	return fmt.Sprintf(`{"authorizationData":[{"authorizationToken":%q,"expiresAt":1.9e9}]}`, base64.StdEncoding.EncodeToString([]byte(text)))
}

func TestAWSECRLogin_HappyPath(t *testing.T) {
	c := qt.New(t)
	requests := ecrAPI(t, ecrAnswer(http.StatusServiceUnavailable, "busy"), ecrAnswer(http.StatusOK, ecrToken("AWS:a:b")))

	login, err := cloudtoken.AWSECRLogin(t.Context(), cloudtoken.AWSECROptions{Region: "eu-west-1", DNSSuffix: "amazonaws.com"})

	c.Assert(err, qt.IsNil)
	c.Assert(login.Username, qt.Equals, "AWS")
	c.Assert(login.Password, qt.Equals, "a:b")
	c.Assert(login.ExpiresAt.Unix(), qt.Equals, int64(1_900_000_000))
	c.Assert(requests.Load(), qt.Equals, int64(2))
}

func TestAWSECRLogin_FailurePath(t *testing.T) {
	tests := []struct {
		name         string
		answer       func(http.ResponseWriter)
		want         string
		wantRequests int64
	}{
		{
			name:   "a refusal",
			answer: ecrAnswer(http.StatusBadRequest, `{"__type":"com.amazon#AccessDeniedException","message":"no"}`),
			want:   `aws ecr login: the ECR API answered AccessDeniedException: no`, wantRequests: 1,
		},
		{
			name: "a page of a proxy", answer: ecrAnswer(http.StatusForbidden, "<html>login</html>"),
			want: `aws ecr login: the ECR API answered 403 Forbidden`, wantRequests: 1,
		},
		{
			name: "an outage", answer: ecrAnswer(http.StatusInternalServerError, ""),
			want: `aws ecr login: the ECR API answered 500 Internal Server Error`, wantRequests: 3,
		},
		{
			name: "no token", answer: ecrAnswer(http.StatusOK, `{"authorizationData":[]}`),
			want: `aws ecr login: the ECR API answered without an authorization token`, wantRequests: 1,
		},
		{
			name: "a token without a password", answer: ecrAnswer(http.StatusOK, ecrToken("hunter2")),
			want: `aws ecr login: the ECR API answered with an authorization token that does not decode`, wantRequests: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			requests := ecrAPI(t, test.answer)

			login, err := cloudtoken.AWSECRLogin(t.Context(), cloudtoken.AWSECROptions{Region: "eu-west-1", DNSSuffix: "amazonaws.com"})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(login, qt.Equals, cloudtoken.RegistryLogin{})
			c.Assert(requests.Load(), qt.Equals, test.wantRequests)
		})
	}
}
