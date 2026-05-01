# gdrive

A Go library that provides a local file cache backed by Google Drive. Files are stored both locally on disk and uploaded to a Google Drive folder. A background worker evicts the least-recently-used local files when the cache exceeds a configurable size limit, while the originals remain safely in Drive and can be restored on demand.

## Features

- Upload and retrieve files to/from Google Drive
- Transparent local disk cache with LRU eviction
- Bulk upload of an existing local folder to Drive
- OAuth2 flow helpers (login URL + code exchange)
- Pluggable persistence layer (`Dao` interface) with an in-memory implementation included

## Requirements

- Go 1.20+
- A Google Cloud project with the **Google Drive API** enabled
- OAuth2 credentials (Desktop app type) downloaded as a JSON file

## Installation

```bash
go get github.com/apinprastya/gdrive
```

## Getting Started

### 1. Obtain credentials

1. Open the [Google Cloud Console](https://console.cloud.google.com/).
2. Create or select a project and enable the **Google Drive API**.
3. Under **APIs & Services → Credentials**, create an **OAuth 2.0 Client ID** (application type: *Desktop app*).
4. Download the credentials JSON file.

### 2. Authenticate and obtain a token

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "os"

    "github.com/apinprastya/gdrive"
)

func main() {
    credential, _ := os.ReadFile("credentials.json")

    g, err := gdrive.New(context.Background(), json.RawMessage(credential), &gdrive.Config{
        LocalFolderRoot:  "/tmp/gdrive-cache",
        RemoteFolderRoot: "my-app-files",
        TotalMaxSize:     500 * 1024 * 1024, // 500 MB local cache
    }, nil, nil)
    if err != nil {
        panic(err)
    }

    // Print the URL the user must visit
    fmt.Println("Visit:", g.GetLoginURL())

    // After the user grants access, exchange the code
    var code string
    fmt.Scan(&code)
    token, err := g.ExchangeOauthCode(code)
    if err != nil {
        panic(err)
    }

    // Persist the token for future use
    tokenJSON, _ := json.Marshal(token)
    os.WriteFile("token.json", tokenJSON, 0600)
}
```

### 3. Use the library

```go
package main

import (
    "context"
    "encoding/json"
    "os"

    "github.com/apinprastya/gdrive"
    "golang.org/x/oauth2"
)

func main() {
    credential, _ := os.ReadFile("credentials.json")

    tokenData, _ := os.ReadFile("token.json")
    var token oauth2.Token
    json.Unmarshal(tokenData, &token)

    dao := gdrive.NewMemoryDao()

    g, err := gdrive.New(context.Background(), json.RawMessage(credential), &gdrive.Config{
        LocalFolderRoot:  "/tmp/gdrive-cache",
        RemoteFolderRoot: "my-app-files",
        TotalMaxSize:     500 * 1024 * 1024,
    }, dao, &token)
    if err != nil {
        panic(err)
    }

    // Create the remote root folder (call once)
    if err := g.Init(); err != nil {
        panic(err)
    }

    // Start the background eviction worker
    go g.Start()

    ctx := context.Background()

    // Store a file
    err = g.StoreFile(ctx, &gdrive.FileInsertInfo{
        Filepath:  "reports/jan.pdf",
        FileBytes: []byte("..."),
    })

    // Fetch a file back to local cache (downloads from Drive if not cached)
    err = g.TouchFile(ctx, "reports/jan.pdf")

    // Bulk-upload an existing local directory
    err = g.UploadAll(ctx)
}
```

## API Reference

### `New`

```go
func New(ctx context.Context, credential json.RawMessage, config *Config, dao Dao, token *oauth2.Token) (*GDrive, error)
```

Creates a new `GDrive` instance. Pass `nil` for `token` if you have not authenticated yet (useful for running the OAuth flow).

### `Config`

| Field | Type | Description |
|---|---|---|
| `LocalFolderRoot` | `string` | Absolute path to the local cache directory |
| `RemoteFolderRoot` | `string` | Name of the root folder created inside Google Drive |
| `TotalMaxSize` | `int64` | Maximum total size (bytes) of locally cached files before eviction kicks in |

### `Init() error`

Creates the remote root folder in Google Drive if it does not already exist. Must be called before `StoreFile` / `TouchFile`.

### `Start()`

Runs the background LRU eviction loop. Checks every minute; if `TotalMaxSize` is exceeded it removes the oldest local files and retries every second until usage is back within the limit. Exits when the context is cancelled. Run in a goroutine.

### `StoreFile(ctx, *FileInsertInfo) error`

Uploads a file to Google Drive and writes it to the local cache. Returns `ErrFileExist` if the file already exists (locally or in Drive) and `Replace` is `false`.

### `TouchFile(ctx, filepath string) error`

Marks a file as recently used. If the file is not in the local cache it is downloaded from Drive. Returns an error if the file does not exist in Drive.

### `UploadAll(ctx) error`

Walks `LocalFolderRoot` and uploads every file to Google Drive (up to 10 concurrent uploads).

### `GetLoginURL() string`

Returns the Google OAuth2 consent URL to redirect the user to.

### `ExchangeOauthCode(code string) (*oauth2.Token, error)`

Exchanges the OAuth2 authorization code for a token and configures the Drive client.

## `Dao` Interface

Implement this interface to persist file metadata (e.g. to a database). An in-memory implementation is provided for testing or simple use cases.

```go
type Dao interface {
    InsertOrUpdate(ctx context.Context, fileInfo *FileInfo) error
    Touch(ctx context.Context, filepathName string, date time.Time) error
    Delete(ctx context.Context, filepathName string) error
    TotalSize(ctx context.Context) (int64, error)
    QueryOldest(ctx context.Context, limit int) ([]FileInfo, error)
}
```

Use `gdrive.NewMemoryDao()` for the built-in in-memory implementation.

## Running Tests

The tests are integration tests and require real Google credentials:

```bash
export CREDENTIAL_JSON=/path/to/credentials.json
export TOKEN_JSON=/path/to/token.json
go test ./...
```

Without those variables the suite is skipped automatically.

## License

See [LICENSE](LICENSE).
