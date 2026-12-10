package artifactstore

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
)

type gcsBucket struct {
	handle *storage.BucketHandle
}

// openGCS connects with Application Default Credentials:
// GOOGLE_APPLICATION_CREDENTIALS, the gcloud user credentials, and the
// metadata server. STORAGE_EMULATOR_HOST points the client at an emulator,
// as every Google Cloud Storage client reads it.
func openGCS(ctx context.Context, ref Reference) (Bucket, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("open the Google Cloud Storage client: %w", err)
	}
	return &gcsBucket{handle: client.Bucket(ref.Bucket())}, nil
}

func (b *gcsBucket) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	reader, err := b.handle.Object(key).NewReader(ctx)
	if err != nil {
		return nil, classifyGCS(err)
	}
	defer func() { _ = reader.Close() }()
	return readBounded(reader, maxBytes, key)
}

func (b *gcsBucket) Exists(ctx context.Context, key string) (bool, error) {
	_, err := b.handle.Object(key).Attrs(ctx)
	if err == nil {
		return true, nil
	}
	err = classifyGCS(err)
	if errors.Is(err, ErrObjectNotFound) {
		return false, nil
	}
	return false, err
}

func (b *gcsBucket) Put(ctx context.Context, key string, data []byte) error {
	return b.write(ctx, b.handle.Object(key), data)
}

// PutIfAbsent sends the generation precondition "the object does not exist",
// which the service evaluates with the write.
func (b *gcsBucket) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	return b.write(ctx, b.handle.Object(key).If(storage.Conditions{DoesNotExist: true}), data)
}

func (b *gcsBucket) write(ctx context.Context, object *storage.ObjectHandle, data []byte) error {
	writer := object.NewWriter(ctx)
	// One request: every object Ptah writes is small, and a resumable
	// session is a second protocol for an emulator to get right.
	writer.ChunkSize = 0
	if _, err := writer.Write(data); err != nil {
		_ = writer.Close()
		return classifyGCS(err)
	}
	return classifyGCS(writer.Close())
}

func classifyGCS(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("%w: %w", ErrObjectNotFound, err)
	}
	if apiErr, ok := errors.AsType[*googleapi.Error](err); ok {
		switch status := apiErr.Code; {
		case status == http.StatusPreconditionFailed:
			return fmt.Errorf("%w: %w", ErrObjectExists, err)
		case unavailableStatus(status):
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
	}
	return err
}
