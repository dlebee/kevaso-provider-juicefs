package main

import (
	"context"
	"testing"

	"kevaso.com/core/sdk/ksi"
	"kevaso.com/core/sdk/provider"
)

// Each side is made from the Provider's config, and refuses a key it doesn't know.
func TestSides(t *testing.T) {
	ctx := context.Background()
	s := sides()
	c, err := s.Controller(ctx, provider.Config{"stateDir": "/var/lib/kevaso-provider-juicefs"})
	if _, ok := c.(ksi.Controller); err != nil || !ok {
		t.Fatalf("controller side: %T %v", c, err)
	}
	n, err := s.Node(ctx, provider.Config{})
	if _, ok := n.(ksi.Node); err != nil || !ok {
		t.Fatalf("node side: %T %v", n, err)
	}
	if _, err := s.Node(ctx, provider.Config{"classes": "[]"}); err == nil {
		t.Fatal("an unknown config key")
	}
}
