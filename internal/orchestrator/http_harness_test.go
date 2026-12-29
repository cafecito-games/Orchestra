package orchestrator

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// newInMemoryServer serves handler over an in-memory network, so tests using it can run in a synctest bubble.
// Requests must go through server.Client().
func newInMemoryServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewTestServer(t, handler)
	server.Client() // The server starts, and server.URL is set, on the first call.
	return server
}
