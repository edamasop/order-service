package http

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRoutePatternIsAvailableBeforeAuthorization(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/orders/{id}", func(http.ResponseWriter, *http.Request) {})

	var gotPattern string
	authorize := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPattern = r.Pattern
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	})
	wrapped := withRoutePattern(mux)(authorize)

	request := httptest.NewRequest(http.MethodGet, "/v1/orders/42", nil)
	response := httptest.NewRecorder()
	wrapped.ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusUnauthorized)
	}
	if gotPattern != "GET /v1/orders/{id}" {
		t.Fatalf("route pattern = %q, want %q", gotPattern, "GET /v1/orders/{id}")
	}
}
