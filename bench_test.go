package rmsql

import (
	"context"
	"testing"
)

// BenchmarkHomeOf measures a directory lookup, which every routed
// statement starts with. It is answered from the site's own copy.
func BenchmarkHomeOf(b *testing.B) {
	ctx := context.Background()
	sites, err := startSites(ctx, testConfig("east"), testConfig("west"))
	if err != nil {
		b.Fatal(err)
	}
	for _, s := range sites {
		b.Cleanup(func() { _ = s.Close() })
	}
	if err := sites["east"].Assign(ctx, "acme", "east"); err != nil {
		b.Fatal(err)
	}
	if _, err := sites["east"].HomeOf(ctx, "acme"); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := sites["east"].HomeOf(ctx, "acme"); err != nil {
			b.Fatal(err)
		}
	}
}
