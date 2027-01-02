package artifactstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"ptah.run/internal/httpguard"
)

// defaultS3Region signs requests when neither the reference nor the AWS
// configuration names a region. S3-compatible services accept it, and AWS
// answers a bucket in another region with a redirect error that names the
// right one rather than reading anything.
const defaultS3Region = "us-east-1"

type s3Bucket struct {
	client *s3.Client
	bucket string
}

// openS3 connects with the AWS SDK's default credential chain: environment
// variables, the shared configuration and credentials files with
// AWS_PROFILE or the reference's profile parameter, web identity, and the
// container or instance role. The chain runs on the first request, not here.
func openS3(ctx context.Context, ref Reference) (Bucket, error) {
	var loadOptions []func(*config.LoadOptions) error
	if region := ref.Param(ParamRegion); region != "" {
		loadOptions = append(loadOptions, config.WithRegion(region))
	}
	if profile := ref.Param(ParamProfile); profile != "" {
		loadOptions = append(loadOptions, config.WithSharedConfigProfile(profile))
	}
	cfg, err := config.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load the AWS configuration: %w", err)
	}
	if cfg.Region == "" {
		cfg.Region = defaultS3Region
	}
	if cfg.Credentials != nil {
		cfg.Credentials = s3Credentials{provider: cfg.Credentials}
	}
	// ParseReference validated the value; the empty string is false.
	pathStyle, _ := strconv.ParseBool(ref.Param(ParamUsePathStyle))
	client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		if endpoint := ref.Param(ParamEndpoint); endpoint != "" {
			options.BaseEndpoint = aws.String(endpoint)
		}
		options.UsePathStyle = pathStyle
		// An object without a checksum is ordinary: Ptah did not write the files
		// of a directory. The client logs a line for each one.
		options.DisableLogOutputChecksumValidationSkipped = true
	})
	return &s3Bucket{client: client, bucket: ref.Bucket()}, nil
}

func (b *s3Bucket) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	output, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	if err != nil {
		return nil, classifyS3Read(err)
	}
	defer func() { _ = output.Body.Close() }()
	return readBounded(ctx, output.Body, maxBytes, key)
}

func (b *s3Bucket) Exists(ctx context.Context, key string) (bool, error) {
	_, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	if err == nil {
		return true, nil
	}
	err = classifyS3Read(err)
	if errors.Is(err, ErrObjectNotFound) {
		return false, nil
	}
	return false, err
}

func (b *s3Bucket) Put(ctx context.Context, key string, data []byte) error {
	_, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(data),
	})
	return classifyS3(err)
}

func (b *s3Bucket) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	_, err := b.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(b.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		IfNoneMatch: aws.String("*"),
	})
	return classifyS3(err)
}

func (b *s3Bucket) List(ctx context.Context, prefix string, visit func(Object) error) error {
	pages := s3.NewListObjectsV2Paginator(b.client, &s3.ListObjectsV2Input{Bucket: aws.String(b.bucket), Prefix: aws.String(prefix)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return classifyS3(err)
		}
		for _, object := range page.Contents {
			if err := visit(Object{Key: aws.ToString(object.Key), Size: aws.ToInt64(object.Size)}); err != nil {
				return err
			}
		}
	}
	return nil
}

// s3Credentials marks a failure of the credential chain as [errCredentials].
// The SDK reports a chain that found nothing with the error of its last
// provider, which is usually the instance metadata endpoint refusing a
// connection; unmarked, that reads as an outage of the bucket.
type s3Credentials struct {
	provider aws.CredentialsProvider
}

func (c s3Credentials) Retrieve(ctx context.Context) (aws.Credentials, error) {
	credentials, err := c.provider.Retrieve(ctx)
	if err != nil {
		return credentials, fmt.Errorf("%w: %w", errCredentials, err)
	}
	return credentials, nil
}

// classifyS3Read is [classifyS3] for a read of one key. S3 answers 403 rather
// than 404 for a key that does not exist when the credential may not list the
// bucket, and a first push reads keys that do not exist yet, so a 403 on a
// read names the permission that is likely missing.
func classifyS3Read(err error) error {
	err = classifyS3(err)
	if errors.Is(err, errCredentials) {
		return err
	}
	if response, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && response.HTTPStatusCode() == http.StatusForbidden {
		return fmt.Errorf("%w (S3 answers 403 rather than 404 for a key that does not exist "+
			"when the credential lacks s3:ListBucket on the bucket)", err)
	}
	return err
}

// classifyS3 maps an S3 answer onto this package's sentinels, keeping the
// SDK error beneath so its message still reaches the operator.
//
// 409 ConditionalRequestConflict answers a conditional write that raced
// another one for the same key. It joins 412 as [ErrObjectExists], so the
// caller resolves what the key holds and compares it, as it does when the
// other writer finished first.
func classifyS3(err error) error {
	if err == nil {
		return nil
	}
	err = httpguard.RedactError(err)
	// Metadata services use the same HTTP status codes as S3. Their
	// responses say nothing about the presence of a bucket or object.
	if errors.Is(err, errCredentials) {
		return err
	}
	var noSuchKey *types.NoSuchKey
	var notFound *types.NotFound
	if errors.As(err, &noSuchKey) || errors.As(err, &notFound) {
		return fmt.Errorf("%w: %w", ErrObjectNotFound, err)
	}
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		switch apiErr.ErrorCode() {
		case "NoSuchBucket":
			return err
		case "ConditionalRequestConflict":
			return fmt.Errorf("%w: %w", ErrObjectExists, err)
		}
	}
	if response, ok := errors.AsType[*smithyhttp.ResponseError](err); ok {
		switch status := response.HTTPStatusCode(); {
		case status == http.StatusNotFound:
			return fmt.Errorf("%w: %w", ErrObjectNotFound, err)
		case status == http.StatusPreconditionFailed:
			return fmt.Errorf("%w: %w", ErrObjectExists, err)
		case unavailableStatus(status):
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
	}
	return err
}

// readBounded reads at most maxBytes from r and refuses an object larger than
// that without reading the rest.
func readBounded(ctx context.Context, r io.Reader, maxBytes int64, key string) ([]byte, error) {
	if timer, ok := ctx.Value(attemptTimerKey{}).(*time.Timer); ok {
		timer.Stop()
	}
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %s is larger than the %d bytes expected", ErrDigestMismatch, key, maxBytes)
	}
	return data, nil
}
