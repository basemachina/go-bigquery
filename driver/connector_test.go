package driver

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"google.golang.org/api/option"
)

type queryRequest struct {
	Path           string
	Authorization  string
	DefaultDataset string
}

// newQueryServer returns a server that answers every query with one row, and a function that returns the requests it got.
func newQueryServer(t *testing.T) (*httptest.Server, func() []queryRequest) {
	t.Helper()

	var mu sync.Mutex
	var requests []queryRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			DefaultDataset struct {
				DatasetID string `json:"datasetId"`
			} `json:"defaultDataset"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)

		mu.Lock()
		requests = append(requests, queryRequest{
			Path:           r.URL.Path,
			Authorization:  r.Header.Get("Authorization"),
			DefaultDataset: body.DefaultDataset.DatasetID,
		})
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"jobComplete": true,
			"jobReference": {"projectId": "my-project", "jobId": "job", "location": "US"},
			"schema": {"fields": [{"name": "greeting", "type": "STRING"}]},
			"rows": [{"f": [{"v": "hello"}]}],
			"totalRows": "1"
		}`))
	}))
	t.Cleanup(srv.Close)

	return srv, func() []queryRequest {
		mu.Lock()
		defer mu.Unlock()
		return requests
	}
}

func queryGreeting(t *testing.T, db *sql.DB) string {
	t.Helper()

	var greeting string
	require.NoError(t, db.QueryRowContext(context.Background(), "SELECT 'hello' AS greeting").Scan(&greeting))
	return greeting
}

func TestNewConnector(t *testing.T) {
	t.Parallel()

	testCases := map[string]struct {
		dataset string
	}{
		"without default dataset": {dataset: ""},
		"with default dataset":    {dataset: "my_dataset"},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			srv, requests := newQueryServer(t)
			db := sql.OpenDB(NewConnector("my-project", tc.dataset,
				option.WithEndpoint(srv.URL),
				option.WithTokenSource(oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "my-token"})),
			))
			t.Cleanup(func() { _ = db.Close() })

			assert.Equal(t, "hello", queryGreeting(t, db))
			assert.Equal(t, []queryRequest{{
				Path:           "/projects/my-project/queries",
				Authorization:  "Bearer my-token",
				DefaultDataset: tc.dataset,
			}}, requests())
		})
	}
}

func TestOpen_connectionString(t *testing.T) {
	t.Parallel()

	srv, requests := newQueryServer(t)
	db, err := sql.Open("bigquery", "bigquery://my-project/my_dataset?disable_auth=true&endpoint="+url.QueryEscape(srv.URL))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	assert.Equal(t, "hello", queryGreeting(t, db))
	assert.Equal(t, []queryRequest{{
		Path:           "/projects/my-project/queries",
		DefaultDataset: "my_dataset",
	}}, requests())
}

func TestOpen_failureReturnsNilConn(t *testing.T) {
	t.Parallel()

	conn, err := bigQueryDriver{}.Open("bigquery://my-project/my_dataset?credential_file=" + url.QueryEscape("/nonexistent/credentials.json"))
	require.Error(t, err)
	assert.True(t, conn == nil, "conn should be nil on failure, got %#v", conn)
}

func TestNewConnector_ConnectFailureReturnsNilConn(t *testing.T) {
	t.Parallel()

	connector := NewConnector("my-project", "my_dataset", option.WithCredentialsFile("/nonexistent/credentials.json"))
	conn, err := connector.Connect(context.Background())
	require.Error(t, err)
	assert.True(t, conn == nil, "conn should be nil on failure, got %#v", conn)
}
