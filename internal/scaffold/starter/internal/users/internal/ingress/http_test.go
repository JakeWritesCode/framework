package ingress

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/you/framework/problem"
)

func TestRecoveryWritesOneProblem(t *testing.T) {
	h := &HTTP{}
	handler := trackResponse(h.recoverPanic(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if contentType := rec.Header().Get("Content-Type"); contentType != problem.ContentType {
		t.Fatalf("Content-Type = %q, want %q", contentType, problem.ContentType)
	}
	var p problem.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("decode problem response: %v", err)
	}
	if p.Type != problem.TypeInternal || p.Status != http.StatusInternalServerError {
		t.Fatalf("problem = %+v, want internal 500", p)
	}
	if strings.Contains(rec.Body.String(), "boom") {
		t.Fatal("problem response leaked panic value")
	}
}

func TestRecoverySkipsSecondResponseAfterWrite(t *testing.T) {
	h := &HTTP{}
	handler := trackResponse(h.recoverPanic(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
		_, _ = w.Write([]byte("started"))
		panic("boom")
	})))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/boom", nil))

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if rec.Body.String() != "started" {
		t.Fatalf("body = %q, want original response", rec.Body.String())
	}
}
