package shard

import (
	"errors"
	"testing"
)

func TestBuildTableValidation(t *testing.T) {
	base := MapConfig{
		NumLogicalShards: 8,
		GlobalShard:      "shard-0",
		PhysicalShards: map[string]PhysicalConfig{
			"shard-0": {Addr: "127.0.0.1:5433"},
			"shard-1": {Addr: "127.0.0.1:5434"},
		},
		Routes: []RangeMapping{
			{Start: 0, End: 3, PhysicalShard: "shard-0"},
			{Start: 4, End: 7, PhysicalShard: "shard-1"},
		},
	}

	tbl, err := BuildTable(base)
	if err != nil {
		t.Fatalf("BuildTable valid config: %v", err)
	}

	// Deterministic hashing.
	b1 := tbl.LogicalShard("customer_colo", "42")
	b2 := tbl.LogicalShard("customer_colo", "42")
	if b1 != b2 || b1 < 0 || b1 >= 8 {
		t.Fatalf("non-deterministic or out-of-range bucket: %d vs %d", b1, b2)
	}

	// Gap in logical buckets must fail.
	gap := base
	gap.Routes = []RangeMapping{{Start: 0, End: 3, PhysicalShard: "shard-0"}}
	if _, err := BuildTable(gap); !errors.Is(err, ErrInvalidShardMap) {
		t.Fatalf("expected ErrInvalidShardMap for gap, got %v", err)
	}

	// Overlap must fail.
	overlap := base
	overlap.Routes = []RangeMapping{
		{Start: 0, End: 4, PhysicalShard: "shard-0"},
		{Start: 4, End: 7, PhysicalShard: "shard-1"},
	}
	if _, err := BuildTable(overlap); !errors.Is(err, ErrInvalidShardMap) {
		t.Fatalf("expected ErrInvalidShardMap for overlap, got %v", err)
	}
}

func TestRouterAtomicSwap(t *testing.T) {
	cfg := MapConfig{
		NumLogicalShards: 4,
		GlobalShard:      "shard-0",
		PhysicalShards: map[string]PhysicalConfig{
			"shard-0": {Addr: "127.0.0.1:5433"},
			"shard-1": {Addr: "127.0.0.1:5434"},
		},
		Routes: []RangeMapping{
			{Start: 0, End: 3, PhysicalShard: "shard-0"},
		},
	}

	r, err := NewRouter(cfg)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	defer r.Close()

	_, phys := r.Resolve("customer_colo", "42")
	if phys != "shard-0" {
		t.Fatalf("expected shard-0 before swap, got %s", phys)
	}

	// Swap all buckets to shard-1.
	cfg.Routes = []RangeMapping{{Start: 0, End: 3, PhysicalShard: "shard-1"}}
	next, err := BuildTable(cfg)
	if err != nil {
		t.Fatalf("BuildTable next: %v", err)
	}
	r.Swap(next)

	_, physAfter := r.Resolve("customer_colo", "42")
	if physAfter != "shard-1" {
		t.Fatalf("expected shard-1 after atomic swap, got %s", physAfter)
	}
}

