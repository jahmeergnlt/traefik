package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRejectMixedReloadAndRecover(t *testing.T) {
	s := NewServer()
	ep := s.GetEntryPoint("web")
	config := func(version string) Configuration {
		return Configuration{
			Routers:     map[string]RouterConfig{"live": {Path: "/live", Middleware: "mark", ResponseText: version}},
			Middlewares: map[string]MiddlewareConfig{"mark": {HeaderName: "X-Version", HeaderValue: version}},
		}
	}
	check := func(want string) {
		t.Helper()
		current := s.GetConfig()
		if len(current.Routers) != 1 || current.Routers["live"].ResponseText != want || current.Middlewares["mark"].HeaderValue != want {
			t.Fatalf("unexpected configuration for %s: %+v", want, current)
		}
		rec := httptest.NewRecorder()
		ep.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/live", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != want || rec.Header().Get("X-Version") != want {
			t.Fatalf("expected %s, got %d %q %q", want, rec.Code, rec.Body.String(), rec.Header().Get("X-Version"))
		}
		extra := httptest.NewRecorder()
		ep.ServeHTTP(extra, httptest.NewRequest(http.MethodGet, "/extra", nil))
		if extra.Code != http.StatusNotFound {
			t.Fatal("route from rejected update was published")
		}
	}
	s.switchConfigs(config("old"))
	check("old")
	mixed := config("rejected")
	mixed.Routers["extra"] = RouterConfig{Path: "/extra"}
	mixed.Routers["duplicate"] = RouterConfig{Path: "/live"}
	s.switchConfigs(mixed)
	check("old")
	s.switchConfigs(config("new"))
	check("new")
}
