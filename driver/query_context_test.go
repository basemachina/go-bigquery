package driver

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

const (
	runningQueryResponse = `{
		"jobComplete": false,
		"jobReference": {"projectId": "my-project", "jobId": "job", "location": "US"}
	}`
	firstPageResponse = `{
		"jobComplete": true,
		"jobReference": {"projectId": "my-project", "jobId": "job", "location": "US"},
		"schema": {"fields": [{"name": "greeting", "type": "STRING"}]},
		"rows": [{"f": [{"v": "hello"}]}],
		"totalRows": "2",
		"pageToken": "next"
	}`
	lastPageResponse = `{
		"jobComplete": true,
		"rows": [{"f": [{"v": "world"}]}],
		"totalRows": "2"
	}`
)

// newPagedQueryServer returns a server that answers a submitted query with queryResponse,
// and requests for its results with resultsResponse.
// A request without a response blocks until the client gives up. blocked is closed when that happens.
func newPagedQueryServer(t *testing.T, queryResponse, resultsResponse string) (srv *httptest.Server, blocked <-chan struct{}) {
	t.Helper()

	blockedCh := make(chan struct{})
	closeBlocked := sync.OnceFunc(func() { close(blockedCh) })
	release := make(chan struct{})
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response := resultsResponse
		if r.Method == http.MethodPost {
			response = queryResponse
		}
		if response == "" {
			closeBlocked()
			<-release
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(response))
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	return srv, blockedCh
}

func openTestDB(t *testing.T, srv *httptest.Server) *sql.DB {
	t.Helper()

	db := sql.OpenDB(NewConnector("my-project", "my_dataset", option.WithEndpoint(srv.URL), option.WithoutAuthentication()))
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func queryGreetings(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT greeting FROM greetings")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var greetings []string
	for rows.Next() {
		var greeting string
		if err := rows.Scan(&greeting); err != nil {
			return nil, err
		}
		greetings = append(greetings, greeting)
	}
	return greetings, rows.Err()
}

func TestQueryContext_readsAllPages(t *testing.T) {
	t.Parallel()

	srv, _ := newPagedQueryServer(t, firstPageResponse, lastPageResponse)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	greetings, err := queryGreetings(ctx, openTestDB(t, srv))
	require.NoError(t, err)
	assert.Equal(t, []string{"hello", "world"}, greetings)
}

func TestQueryContext_stopsWhenContextIsDone(t *testing.T) {
	t.Parallel()

	stages := map[string]struct {
		queryResponse string
	}{
		"while submitting the query":         {queryResponse: ""},
		"while waiting for the query to end": {queryResponse: runningQueryResponse},
		"while reading the next page":        {queryResponse: firstPageResponse},
	}
	contexts := map[string]struct {
		timeout time.Duration
		want    error
	}{
		"canceled":          {timeout: time.Minute, want: context.Canceled},
		"deadline exceeded": {timeout: 100 * time.Millisecond, want: context.DeadlineExceeded},
	}

	for stageName, stage := range stages {
		for contextName, tc := range contexts {
			t.Run(contextName+" "+stageName, func(t *testing.T) {
				t.Parallel()

				srv, blocked := newPagedQueryServer(t, stage.queryResponse, "")
				db := openTestDB(t, srv)
				ctx, cancel := context.WithTimeout(context.Background(), tc.timeout)
				defer cancel()

				result := make(chan error, 1)
				go func() {
					_, err := queryGreetings(ctx, db)
					result <- err
				}()

				if tc.want == context.Canceled {
					<-blocked
					cancel()
				}

				select {
				case err := <-result:
					require.ErrorIs(t, err, tc.want)
				case <-time.After(5 * time.Second):
					t.Fatal("the query did not stop after its context was done")
				}
			})
		}
	}
}
