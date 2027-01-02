package cloudtoken

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sigv4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
)

// ecrEndpointEnv is the variable the AWS SDKs read the endpoint of the ECR API
// from, for a VPC endpoint or a local emulator.
const ecrEndpointEnv = "AWS_ENDPOINT_URL_ECR"

// Limits of one token request. The answer is a token of a few kilobytes.
const (
	ecrAttempts      = 3
	ecrRetryDelay    = 200 * time.Millisecond
	ecrMaxReplyBytes = 64 << 10
)

// AWSECROptions names the registry to get a token for.
type AWSECROptions struct {
	// Region is the AWS region of the registry.
	Region string
	// DNSSuffix is the domain of the registry host, such as amazonaws.com. The
	// API of a partition and its dualstack endpoint have hosts of their own.
	DNSSuffix string
	// FIPS asks the FIPS endpoint of the API.
	FIPS bool
	// RoleARN is an IAM role to assume before the token is asked for. Empty
	// uses the identity the credential chain finds.
	RoleARN string
}

// RegistryLogin is a user name and a password a container registry accepts
// until ExpiresAt.
type RegistryLogin struct {
	Username  string
	Password  string
	ExpiresAt time.Time
}

// AWSECRLogin gets a login for a private Amazon ECR registry from the ambient
// AWS credential chain: environment variables, the shared configuration with
// AWS_PROFILE, web identity, and the container or instance role.
//
// It asks the ECR API for an authorization token, and STS first when a role is
// named. AWS issues the token for 12 hours. The password is a secret: the caller
// keeps it out of output.
func AWSECRLogin(ctx context.Context, opts AWSECROptions) (RegistryLogin, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(opts.Region))
	if err != nil {
		return RegistryLogin{}, fmt.Errorf("aws ecr login: loading aws config: %w", err)
	}
	if opts.RoleARN != "" {
		cfg.Credentials = aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(
			sts.NewFromConfig(cfg), opts.RoleARN, func(role *stscreds.AssumeRoleOptions) { role.RoleSessionName = "ptah" },
		))
	}
	credentials, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return RegistryLogin{}, fmt.Errorf("aws ecr login: retrieving credentials: %w", err)
	}
	endpoint := ecrEndpoint(cfg, opts)
	for attempt := 1; ; attempt++ {
		login, retryable, err := requestECRLogin(ctx, cfg.HTTPClient, endpoint, opts.Region, credentials)
		if err == nil {
			return login, nil
		}
		if !retryable || attempt == ecrAttempts {
			return RegistryLogin{}, fmt.Errorf("aws ecr login: %w", err)
		}
		select {
		case <-ctx.Done():
			return RegistryLogin{}, fmt.Errorf("aws ecr login: %w", errors.Join(err, context.Cause(ctx)))
		case <-time.After(ecrRetryDelay << (attempt - 1)):
		}
	}
}

// ecrEndpoint is the address of the ECR API: the one the AWS configuration
// names, or the public one of the region and partition.
func ecrEndpoint(cfg aws.Config, opts AWSECROptions) string {
	if named := strings.TrimSpace(os.Getenv(ecrEndpointEnv)); named != "" &&
		!strings.EqualFold(os.Getenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"), "true") {
		return named
	}
	if cfg.BaseEndpoint != nil {
		return *cfg.BaseEndpoint
	}
	service, suffix := "api.ecr", opts.DNSSuffix
	if opts.FIPS {
		service = "ecr-fips"
	}
	switch suffix {
	case "amazonaws.eu", "c2s.ic.gov", "sc2s.sgov.gov", "cloud.adc-e.uk", "csp.hci.ic.gov":
		// Only the commercial partition and GovCloud leave the prefix out.
		service = "api." + strings.TrimPrefix(service, "api.")
	case "on.aws":
		service, suffix = strings.TrimPrefix(service, "api."), "api.aws"
	case "on.amazonwebservices.com.cn":
		service, suffix = strings.TrimPrefix(service, "api."), "api.amazonwebservices.com.cn"
	}
	return "https://" + service + "." + opts.Region + "." + suffix
}

// requestECRLogin asks for one token. retryable says that the same request may
// succeed a moment later.
func requestECRLogin(
	ctx context.Context, client aws.HTTPClient, endpoint, region string, credentials aws.Credentials,
) (login RegistryLogin, retryable bool, err error) {
	body := []byte("{}")
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(endpoint, "/")+"/", bytes.NewReader(body))
	if err != nil {
		return RegistryLogin{}, false, fmt.Errorf("building the request: %w", err)
	}
	request.Header.Set("Content-Type", "application/x-amz-json-1.1")
	request.Header.Set("X-Amz-Target", "AmazonEC2ContainerRegistry_V20150921.GetAuthorizationToken")
	hash := sha256.Sum256(body)
	if err := sigv4.NewSigner().SignHTTP(
		ctx, credentials, request, hex.EncodeToString(hash[:]), "ecr", region, time.Now().UTC(),
	); err != nil {
		return RegistryLogin{}, false, fmt.Errorf("signing: %w", err)
	}
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return RegistryLogin{}, ctx.Err() == nil, err
	}
	defer func() { _ = response.Body.Close() }()
	reply, err := io.ReadAll(io.LimitReader(response.Body, ecrMaxReplyBytes))
	if err != nil {
		return RegistryLogin{}, true, fmt.Errorf("reading the answer: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		retryable = response.StatusCode >= http.StatusInternalServerError || response.StatusCode == http.StatusTooManyRequests
		return RegistryLogin{}, retryable, ecrRefusal(response.Status, reply)
	}
	login, err = readECRLogin(reply)
	return login, false, err
}

// ecrRefusal is what the API said, or its status when the body is not the
// API's. The body of a proxy or a captive portal is not repeated.
func ecrRefusal(status string, reply []byte) error {
	var answer struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
		Capital string `json:"Message"`
	}
	if err := json.Unmarshal(reply, &answer); err != nil || answer.Type == "" {
		return fmt.Errorf("the ECR API answered %s", status)
	}
	kind := answer.Type[strings.LastIndex(answer.Type, "#")+1:]
	return fmt.Errorf("the ECR API answered %s: %s", kind, cmp.Or(answer.Message, answer.Capital, status))
}

// readECRLogin reads the token out of a successful answer. It is the base64
// form of a user name, a colon and a password.
func readECRLogin(reply []byte) (RegistryLogin, error) {
	var answer struct {
		AuthorizationData []struct {
			Token     string  `json:"authorizationToken"`
			ExpiresAt float64 `json:"expiresAt"`
		} `json:"authorizationData"`
	}
	if err := json.Unmarshal(reply, &answer); err != nil || len(answer.AuthorizationData) == 0 {
		return RegistryLogin{}, errors.New("the ECR API answered without an authorization token")
	}
	data := answer.AuthorizationData[0]
	decoded, err := base64.StdEncoding.DecodeString(data.Token)
	username, password, found := strings.Cut(string(decoded), ":")
	if err != nil || !found || password == "" {
		return RegistryLogin{}, errors.New("the ECR API answered with an authorization token that does not decode")
	}
	return RegistryLogin{Username: username, Password: password, ExpiresAt: time.Unix(int64(data.ExpiresAt), 0)}, nil
}
