package artifactstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
)

// The variables the Azure CLI and the storage SDKs read for a storage
// account, in the order [openAzure] consults them.
const (
	azureConnectionStringEnv = "AZURE_STORAGE_CONNECTION_STRING"
	azureAccountEnv          = "AZURE_STORAGE_ACCOUNT"
	azureKeyEnv              = "AZURE_STORAGE_KEY"
	azureSASTokenEnv         = "AZURE_STORAGE_SAS_TOKEN"
)

type azureBucket struct {
	container *container.Client
}

// openAzure connects to the container the reference names.
//
// A connection string in AZURE_STORAGE_CONNECTION_STRING decides the account,
// the endpoint and the credential, which is how an emulator such as Azurite
// is reached. Otherwise the account comes from storage_account or
// AZURE_STORAGE_ACCOUNT, and the credential from AZURE_STORAGE_KEY, then
// AZURE_STORAGE_SAS_TOKEN, then the Azure SDK's default credential chain:
// environment service principal, workload identity, managed identity and the
// Azure CLI login.
func openAzure(_ context.Context, ref Reference) (Bucket, error) {
	client, err := azureClient(ref)
	if err != nil {
		return nil, err
	}
	return &azureBucket{container: client.ServiceClient().NewContainerClient(ref.Bucket())}, nil
}

func azureClient(ref Reference) (*azblob.Client, error) {
	named := ref.Param(ParamStorageAccount)
	if connection := os.Getenv(azureConnectionStringEnv); connection != "" {
		if account := connectionStringAccount(connection); named != "" && account != "" && account != named {
			return nil, fmt.Errorf(
				"%s names the storage account %q and the reference names %q; one of them would be ignored",
				azureConnectionStringEnv, account, named)
		}
		client, err := azblob.NewClientFromConnectionString(connection, nil)
		if err != nil {
			return nil, fmt.Errorf("open the Azure Blob Storage client from %s: %w", azureConnectionStringEnv, err)
		}
		return client, nil
	}
	account := named
	if account == "" {
		account = os.Getenv(azureAccountEnv)
	}
	if account == "" {
		return nil, fmt.Errorf(
			"%s names no storage account: add ?%s=<account>, or set %s or %s",
			ref, ParamStorageAccount, azureAccountEnv, azureConnectionStringEnv)
	}
	serviceURL := "https://" + account + ".blob.core.windows.net/"
	if key := os.Getenv(azureKeyEnv); key != "" {
		credential, err := azblob.NewSharedKeyCredential(account, key)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", azureKeyEnv, err)
		}
		return newAzureClient(azblob.NewClientWithSharedKeyCredential(serviceURL, credential, nil))
	}
	if token := os.Getenv(azureSASTokenEnv); token != "" {
		return newAzureClient(azblob.NewClientWithNoCredential(serviceURL+"?"+strings.TrimPrefix(token, "?"), nil))
	}
	credential, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("open the Azure default credential chain: %w", err)
	}
	return newAzureClient(azblob.NewClient(serviceURL, credential, nil))
}

func newAzureClient(client *azblob.Client, err error) (*azblob.Client, error) {
	if err != nil {
		return nil, fmt.Errorf("open the Azure Blob Storage client: %w", err)
	}
	return client, nil
}

// connectionStringAccount returns the AccountName a connection string
// carries, or the empty string.
func connectionStringAccount(connection string) string {
	for field := range strings.SplitSeq(connection, ";") {
		if name, value, found := strings.Cut(strings.TrimSpace(field), "="); found && strings.EqualFold(name, "AccountName") {
			return value
		}
	}
	return ""
}

func (b *azureBucket) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	response, err := b.container.NewBlobClient(key).DownloadStream(ctx, nil)
	if err != nil {
		return nil, classifyAzure(err)
	}
	defer func() { _ = response.Body.Close() }()
	return readBounded(response.Body, maxBytes, key)
}

func (b *azureBucket) Exists(ctx context.Context, key string) (bool, error) {
	_, err := b.container.NewBlobClient(key).GetProperties(ctx, nil)
	if err == nil {
		return true, nil
	}
	err = classifyAzure(err)
	if errors.Is(err, ErrObjectNotFound) {
		return false, nil
	}
	return false, err
}

func (b *azureBucket) Put(ctx context.Context, key string, data []byte) error {
	_, err := b.container.NewBlockBlobClient(key).Upload(ctx, streaming.NopCloser(bytes.NewReader(data)), nil)
	return classifyAzure(err)
}

// PutIfAbsent sends If-None-Match: *, which the service evaluates with the
// write.
func (b *azureBucket) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	_, err := b.container.NewBlockBlobClient(key).Upload(ctx, streaming.NopCloser(bytes.NewReader(data)), &blockblob.UploadOptions{
		AccessConditions: &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: new(azcore.ETagAny)},
		},
	})
	return classifyAzure(err)
}

func classifyAzure(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case bloberror.HasCode(err, bloberror.BlobNotFound):
		return fmt.Errorf("%w: %w", ErrObjectNotFound, err)
	case bloberror.HasCode(err, bloberror.BlobAlreadyExists, bloberror.ConditionNotMet):
		return fmt.Errorf("%w: %w", ErrObjectExists, err)
	}
	var response *azcore.ResponseError
	if errors.As(err, &response) && unavailableStatus(response.StatusCode) {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return err
}
