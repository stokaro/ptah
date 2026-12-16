package artifactstore

import (
	"context"
	"fmt"
)

// Open returns the repository ref names as a [Target], connected with the
// provider's standard credential chain. The selector, if any, is ignored: a
// Target holds every artifact of the repository.
//
// Open makes no request to the store, and what it reads differs by provider.
// For s3:// it reads the AWS configuration files and variables and fails on
// a profile they do not hold; the credential chain runs on the first request.
// For gs:// it locates Application Default Credentials, which reads
// GOOGLE_APPLICATION_CREDENTIALS and the gcloud configuration and, on Google
// Cloud, asks the metadata server, and it fails when none is found. For
// azureblob:// it reads the storage variables and fails on an account name
// Azure would refuse. A credential that is present but wrong surfaces on the
// first read or write, in the provider's own words. A failure to obtain a
// credential, at Open or on a request, is never an outage; see
// [IsUnavailable].
func Open(ctx context.Context, ref Reference) (*Target, error) {
	if ref.Path() == "" {
		return nil, fmt.Errorf("%w: %s names a bucket and no repository path", ErrInvalidReference, ref)
	}
	bucket, err := openBucket(ctx, ref)
	if err != nil {
		return nil, err
	}
	return NewTarget(bucket, ref.Path()), nil
}

// ReadObject reads one bounded object through the same provider client as
// an artifact repository. The reference path is the complete object key.
func ReadObject(ctx context.Context, ref Reference, maxBytes int64) ([]byte, error) {
	if ref.Path() == "" || ref.Selector() != "" {
		return nil, fmt.Errorf("%w: %s must name an object key without a selector", ErrInvalidReference, ref)
	}
	bucket, err := openBucket(ctx, ref)
	if err != nil {
		return nil, err
	}
	data, err := bucket.Get(ctx, ref.Path(), maxBytes)
	if err != nil {
		return nil, fmt.Errorf("read object %s: %w", ref, err)
	}
	return data, nil
}

func openBucket(ctx context.Context, ref Reference) (Bucket, error) {
	var (
		bucket Bucket
		err    error
	)
	switch ref.Scheme() {
	case SchemeS3:
		bucket, err = openS3(ctx, ref)
	case SchemeGCS:
		bucket, err = openGCS(ctx, ref)
	case SchemeAzure:
		bucket, err = openAzure(ctx, ref)
	default:
		return nil, fmt.Errorf("%w: %q is not one of %s", ErrInvalidReference, ref.Scheme(), schemeList())
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ref, err)
	}
	return bucket, nil
}
