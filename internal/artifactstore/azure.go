package artifactstore

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"

	"ptah.run/internal/httpguard"
)

// The variables the Azure CLI and the storage SDKs read for a storage
// account, in the order [openAzure] consults them.
const (
	azureConnectionStringEnv = "AZURE_STORAGE_CONNECTION_STRING"
	azureAccountEnv          = "AZURE_STORAGE_ACCOUNT"
	azureKeyEnv              = "AZURE_STORAGE_KEY"
	azureSASTokenEnv         = "AZURE_STORAGE_SAS_TOKEN"
)

// azureBucket opens a block blob client per object. It builds them from the
// blockblob package rather than the azblob service client, whose container
// package links Apache Arrow for a listing format Ptah does not read.
type azureBucket struct {
	azureOpeners
}

// azureOpeners build clients of one container with the credential
// [azureBlobOpener] chose.
type azureOpeners struct {
	// blob opens the client of one key.
	blob func(key string) (*blockblob.Client, error)
	// listing opens a client whose download is the container's List Blobs
	// answer for query. A listing is a GET of the container's own URL, so it
	// needs nothing the blob client does not have: the credential, the service
	// version and the retries.
	listing func(query url.Values) (*blockblob.Client, error)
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
	openers, err := azureBlobOpener(ref)
	if err != nil {
		return nil, err
	}
	opened := func(client *blockblob.Client, err error) (*blockblob.Client, error) {
		if err != nil {
			return nil, fmt.Errorf("open the Azure Blob Storage client: %w", httpguard.RedactError(err))
		}
		return client, nil
	}
	return &azureBucket{azureOpeners{
		blob:    func(key string) (*blockblob.Client, error) { return opened(openers.blob(key)) },
		listing: func(query url.Values) (*blockblob.Client, error) { return opened(openers.listing(query)) },
	}}, nil
}

// azureBlobOpener returns how the clients of the reference's container are
// built, after choosing the credential once.
func azureBlobOpener(ref Reference) (azureOpeners, error) {
	container := ref.Bucket()
	named := ref.Param(ParamStorageAccount)
	if connection := os.Getenv(azureConnectionStringEnv); connection != "" {
		account := connectionStringAccount(connection)
		if named != "" && account == "" {
			return azureOpeners{}, fmt.Errorf("%s does not identify a unique storage account for reference account %q", azureConnectionStringEnv, named)
		}
		if named != "" && account != named {
			return azureOpeners{}, fmt.Errorf(
				"%s names the storage account %q and the reference names %q; one of them would be ignored",
				azureConnectionStringEnv, account, named)
		}
		blobClient := func(key string) (*blockblob.Client, error) {
			return blockblob.NewClientFromConnectionString(connection, container, key, azureClientOptions())
		}
		return azureOpeners{blob: blobClient, listing: func(query url.Values) (*blockblob.Client, error) {
			return connectionStringListing(connection, blobClient, query)
		}}, nil
	}
	account := named
	if account == "" {
		account = os.Getenv(azureAccountEnv)
		if account != "" && !storageAccountPattern.MatchString(account) {
			return azureOpeners{}, fmt.Errorf("%w: %s is %q; %s", ErrInvalidReference, azureAccountEnv, account, storageAccountRule)
		}
	}
	if account == "" {
		return azureOpeners{}, fmt.Errorf(
			"%s names no storage account: add ?%s=<account>, or set %s or %s",
			ref, ParamStorageAccount, azureAccountEnv, azureConnectionStringEnv)
	}
	containerURL := "https://" + account + ".blob.core.windows.net/" + url.PathEscape(container)
	blobURL := func(key string) string {
		segments := strings.Split(key, "/")
		for i, segment := range segments {
			segments[i] = url.PathEscape(segment)
		}
		return containerURL + "/" + strings.Join(segments, "/")
	}
	if key := os.Getenv(azureKeyEnv); key != "" {
		credential, err := blob.NewSharedKeyCredential(account, key)
		if err != nil {
			return azureOpeners{}, fmt.Errorf("read %s: %w", azureKeyEnv, err)
		}
		open := func(address string) (*blockblob.Client, error) {
			return blockblob.NewClientWithSharedKeyCredential(address, credential, azureClientOptions())
		}
		return azureOpeners{
			blob:    func(name string) (*blockblob.Client, error) { return open(blobURL(name)) },
			listing: func(query url.Values) (*blockblob.Client, error) { return open(containerURL + "?" + query.Encode()) },
		}, nil
	}
	if token := os.Getenv(azureSASTokenEnv); token != "" {
		query := strings.TrimPrefix(token, "?")
		open := func(address string) (*blockblob.Client, error) {
			return blockblob.NewClientWithNoCredential(address, azureClientOptions())
		}
		return azureOpeners{
			blob: func(name string) (*blockblob.Client, error) { return open(blobURL(name) + "?" + query) },
			listing: func(listing url.Values) (*blockblob.Client, error) {
				return open(containerURL + "?" + listing.Encode() + "&" + query)
			},
		}, nil
	}
	chain, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return azureOpeners{}, fmt.Errorf("%w: open the Azure default credential chain: %w", errCredentials, err)
	}
	credential := azureCredential{chain: chain}
	open := func(address string) (*blockblob.Client, error) {
		return blockblob.NewClient(address, credential, azureClientOptions())
	}
	return azureOpeners{
		blob:    func(name string) (*blockblob.Client, error) { return open(blobURL(name)) },
		listing: func(query url.Values) (*blockblob.Client, error) { return open(containerURL + "?" + query.Encode()) },
	}, nil
}

// connectionStringListing opens the listing client of a container a connection
// string reaches. The string's endpoint and its credential come from the SDK's
// own reading of it, taken from the client of a key, and only the account key
// is read here, because a client does not show the key it signs with.
func connectionStringListing(
	connection string, blobClient func(key string) (*blockblob.Client, error), query url.Values,
) (*blockblob.Client, error) {
	const key = "listing"
	client, err := blobClient(key)
	if err != nil {
		return nil, err
	}
	address, err := url.Parse(client.URL())
	if err != nil {
		return nil, err
	}
	address.Path, address.RawPath = strings.TrimSuffix(address.Path, "/"+key), ""
	signature := address.RawQuery
	address.RawQuery = query.Encode()
	if signature != "" {
		address.RawQuery += "&" + signature
		return blockblob.NewClientWithNoCredential(address.String(), azureClientOptions())
	}
	var account, accountKey string
	for field := range strings.SplitSeq(connection, ";") {
		switch name, value, _ := strings.Cut(strings.TrimSpace(field), "="); name {
		case "AccountName":
			account = value
		case "AccountKey":
			accountKey = value
		}
	}
	credential, err := blob.NewSharedKeyCredential(account, accountKey)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", azureConnectionStringEnv, err)
	}
	return blockblob.NewClientWithSharedKeyCredential(address.String(), credential, azureClientOptions())
}

// azureClientOptions retries what [IsUnavailable] calls an outage and
// nothing else. The SDK's default retries every transport error, with
// growing delays, and a server whose certificate nothing trusts gives the
// same answer on every attempt.
func azureClientOptions() *blockblob.ClientOptions {
	return &blockblob.ClientOptions{ClientOptions: azcore.ClientOptions{
		Retry: policy.RetryOptions{ShouldRetry: func(response *http.Response, err error) bool {
			if err != nil {
				return IsUnavailable(err)
			}
			return unavailableStatus(response.StatusCode)
		}},
	}}
}

// azureCredential marks a token the default credential chain cannot obtain
// as [errCredentials]. A chain whose every source is unavailable, and a token
// endpoint that cannot be reached, would otherwise read as an outage of the
// storage account.
type azureCredential struct {
	chain azcore.TokenCredential
}

func (c azureCredential) GetToken(ctx context.Context, options policy.TokenRequestOptions) (azcore.AccessToken, error) {
	token, err := c.chain.GetToken(ctx, options)
	if err != nil {
		return token, fmt.Errorf("%w: %w", errCredentials, err)
	}
	return token, nil
}

// A SAS connection string may identify its account only in the endpoint.
// Never include the connection string or its query in a diagnostic.
func connectionStringAccount(connection string) string {
	var account string
	for field := range strings.SplitSeq(connection, ";") {
		key, value, ok := strings.Cut(strings.TrimSpace(field), "=")
		if !ok {
			continue
		}
		switch {
		case strings.EqualFold(key, "AccountName"):
		case strings.EqualFold(key, "BlobEndpoint"):
			endpoint, err := url.Parse(value)
			if err != nil {
				return ""
			}
			name, suffix, found := strings.Cut(strings.ToLower(endpoint.Hostname()), ".blob.")
			if !found || suffix == "" {
				continue
			}
			value = name
		default:
			continue
		}
		if !storageAccountPattern.MatchString(value) || (account != "" && account != value) {
			return ""
		}
		account = value
	}
	return account
}

// azureListing is one page of List Blobs.
type azureListing struct {
	Blobs []struct {
		Name struct {
			Encoded bool   `xml:"Encoded,attr"`
			Text    string `xml:",chardata"`
		} `xml:"Name"`
		Size int64 `xml:"Properties>Content-Length"`
	} `xml:"Blobs>Blob"`
	NextMarker string `xml:"NextMarker"`
}

func (b *azureBucket) List(ctx context.Context, prefix string, visit func(Object) error) error {
	query := url.Values{"restype": {"container"}, "comp": {"list"}, "prefix": {prefix}}
	for {
		page, err := b.listPage(ctx, query)
		if err != nil {
			return err
		}
		for _, item := range page.Blobs {
			name := item.Name.Text
			if item.Name.Encoded {
				// A name XML cannot hold is sent percent-encoded.
				if name, err = url.PathUnescape(name); err != nil {
					return fmt.Errorf("read the container listing: %w", err)
				}
			}
			if err := visit(Object{Key: name, Size: item.Size}); err != nil {
				return err
			}
		}
		if page.NextMarker == "" {
			return nil
		}
		query.Set("marker", page.NextMarker)
	}
}

func (b *azureBucket) listPage(ctx context.Context, query url.Values) (azureListing, error) {
	client, err := b.listing(query)
	if err != nil {
		return azureListing{}, err
	}
	response, err := client.DownloadStream(ctx, nil)
	if err != nil {
		return azureListing{}, classifyAzure(err)
	}
	defer func() { _ = response.Body.Close() }()
	var page azureListing
	if err := xml.NewDecoder(io.LimitReader(response.Body, maxListingPageBytes)).Decode(&page); err != nil {
		return azureListing{}, fmt.Errorf("read the container listing: %w", err)
	}
	return page, nil
}

func (b *azureBucket) Get(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	client, err := b.blob(key)
	if err != nil {
		return nil, err
	}
	response, err := client.DownloadStream(ctx, nil)
	if err != nil {
		return nil, classifyAzure(err)
	}
	defer func() { _ = response.Body.Close() }()
	return readBounded(ctx, response.Body, maxBytes, key)
}

func (b *azureBucket) Exists(ctx context.Context, key string) (bool, error) {
	client, err := b.blob(key)
	if err != nil {
		return false, err
	}
	_, err = client.GetProperties(ctx, nil)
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
	return b.upload(ctx, key, data, nil)
}

// PutIfAbsent sends If-None-Match: *, which the service evaluates with the
// write.
func (b *azureBucket) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	return b.upload(ctx, key, data, &blockblob.UploadOptions{
		AccessConditions: &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: new(azcore.ETagAny)},
		},
	})
}

func (b *azureBucket) upload(ctx context.Context, key string, data []byte, options *blockblob.UploadOptions) error {
	client, err := b.blob(key)
	if err != nil {
		return err
	}
	_, err = client.Upload(ctx, streaming.NopCloser(bytes.NewReader(data)), options)
	return classifyAzure(err)
}

// classifyAzure maps an Azure Blob Storage answer onto this package's
// sentinels, keeping the SDK error beneath so its message still reaches the
// operator.
func classifyAzure(err error) error {
	if err == nil {
		return nil
	}
	// First, so no branch below returns an error that still prints a
	// shared access signature.
	err = httpguard.RedactError(err)
	switch {
	case bloberror.HasCode(err, bloberror.BlobNotFound):
		return fmt.Errorf("%w: %w", ErrObjectNotFound, err)
	case bloberror.HasCode(err, bloberror.BlobAlreadyExists, bloberror.ConditionNotMet):
		return fmt.Errorf("%w: %w", ErrObjectExists, err)
	}
	if response, ok := errors.AsType[*azcore.ResponseError](err); ok && unavailableStatus(response.StatusCode) {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return err
}
