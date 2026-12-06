package server

import (
	"testing"
	"time"
)

func TestStateMergingConsistency(t *testing.T) {
	s := NewServer()
	
	cfg1 := Configuration{Routers: map[string]RouterConfig{"r1": {Path: "/1"}}}
	cfg2 := Configuration{Routers: map[string]RouterConfig{"r2": {Path: "/2"}}}
	
	s.switchConfigs(cfg1)
	s.switchConfigs(cfg2)
	
	// Check if both routers exist (merged state)
	if len(s.currentConfig.Routers) != 2 {
		t.Errorf("Expected 2 routers after merge, got %d", len(s.currentConfig.Routers))
	}
}