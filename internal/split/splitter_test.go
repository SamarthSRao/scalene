package split

import (
	"path/filepath"
	"testing"

	"github.com/scalene/dbproxy/internal/shard"
	"gopkg.in/yaml.v3"
	"os"
)

func TestMoveRangeCompactionAndValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "shards.yaml")

	initial := shard.MapConfig{
		NumLogicalShards: 8,
		GlobalShard:      "shard-0",
		PhysicalShards: map[string]shard.PhysicalConfig{
			"shard-0": {Addr: "127.0.0.1:5433"},
			"shard-1": {Addr: "127.0.0.1:5434"},
		},
		Routes: []shard.RangeMapping{
			{Start: 0, End: 7, PhysicalShard: "shard-0"},
		},
	}
	data, _ := yaml.Marshal(&initial)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write initial shards.yaml: %v", err)
	}

	updated, err := MoveRange(path, 4, 7, "shard-1")
	if err != nil {
		t.Fatalf("MoveRange: %v", err)
	}
	if len(updated.Routes) != 2 {
		t.Fatalf("expected 2 compacted ranges, got %+v", updated.Routes)
	}
	if updated.Routes[0].Start != 0 || updated.Routes[0].End != 3 || updated.Routes[0].PhysicalShard != "shard-0" {
		t.Fatalf("unexpected range 0: %+v", updated.Routes[0])
	}
	if updated.Routes[1].Start != 4 || updated.Routes[1].End != 7 || updated.Routes[1].PhysicalShard != "shard-1" {
		t.Fatalf("unexpected range 1: %+v", updated.Routes[1])
	}
}

