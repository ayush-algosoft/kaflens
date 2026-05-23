package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// These tests exercise the wiring of the chi router and CORS / healthz-style
// behavior; they don't hit Postgres. Postgres-backed query handlers are
// exercised indirectly by the integration tests in internal/storage.
func TestCORSAndPreflight(t *testing.T) {
	// Use a Server with a nil store; preflight never reaches handlers.
	s := NewServer("test", nil, nil, nopLogger(t), nil)
	h := s.Routes()

	req := httptest.NewRequest(http.MethodOptions, "/api/v1/clusters/test/brokers", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	require.Equal(t, http.StatusNoContent, rec.Code)
	require.Equal(t, "*", rec.Header().Get("Access-Control-Allow-Origin"))
}

func TestAckIncidentBadID(t *testing.T) {
	s := NewServer("test", nil, nil, nopLogger(t), nil)
	h := s.Routes()

	req := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/test/incidents/not-a-number/ack", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}
