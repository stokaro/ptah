package artifactstore

import (
	"context"
	"fmt"
)

// Open returns the repository ref names as a [Target], connected with the
// provider's standard credential chain. The selector, if any, is ignored: a
// Target holds every artifact of the repository.
//
// Open makes no request. A credential that is missing or wrong surfaces on
// the first read or write, in the provider's own words.
func Open(ctx context.Context, ref Reference) (*Target, error) {
	if ref.Path() == "" {
		return nil, fmt.Errorf("%w: %s names a bucket and no repository path", ErrInvalidReference, ref)
	}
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
	return NewTarget(bucket, ref.Path()), nil
}
