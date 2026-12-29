package split

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5"
	"github.com/scalene/dbproxy/internal/planner"
	"github.com/scalene/dbproxy/internal/shard"
	"gopkg.in/yaml.v3"
)

var ErrChecksumMismatch = errors.New("split: row count mismatch between source and destination")

// MoveRange updates a shards.yaml MapConfig to move logical shards [start..end]
// to destShard, validates the resulting table, and writes it atomically via rename.
func MoveRange(shardsPath string, start, end int, destShard string) (shard.MapConfig, error) {
	cfg, err := shard.LoadMapConfig(shardsPath)
	if err != nil {
		return shard.MapConfig{}, err
	}
	if _, ok := cfg.PhysicalShards[destShard]; !ok {
		return shard.MapConfig{}, fmt.Errorf("%w: %s", shard.ErrUnknownShard, destShard)
	}
	if start < 0 || end >= cfg.NumLogicalShards || start > end {
		return shard.MapConfig{}, fmt.Errorf("%w: invalid range [%d, %d]", shard.ErrInvalidShardMap, start, end)
	}

	// Expand current buckets, overwrite [start..end], and compact back into contiguous ranges.
	buckets := make([]string, cfg.NumLogicalShards)
	for _, r := range cfg.Routes {
		for i := r.Start; i <= r.End; i++ {
			buckets[i] = r.PhysicalShard
		}
	}
	for i := start; i <= end; i++ {
		buckets[i] = destShard
	}

	var compacted []shard.RangeMapping
	curStart := 0
	for i := 1; i <= len(buckets); i++ {
		if i == len(buckets) || buckets[i] != buckets[curStart] {
			compacted = append(compacted, shard.RangeMapping{
				Start:         curStart,
				End:           i - 1,
				PhysicalShard: buckets[curStart],
			})
			curStart = i
		}
	}
	cfg.Routes = compacted

	if _, err := shard.BuildTable(cfg); err != nil {
		return shard.MapConfig{}, err
	}

	out, err := yaml.Marshal(&cfg)
	if err != nil {
		return shard.MapConfig{}, err
	}
	tmp := filepath.Join(filepath.Dir(shardsPath), ".shards.yaml.tmp")
	if err := os.WriteFile(tmp, out, 0o644); err != nil {
		return shard.MapConfig{}, err
	}
	if err := os.Rename(tmp, shardsPath); err != nil {
		return shard.MapConfig{}, err
	}
	return cfg, nil
}

// CopyLogicalRange copies rows belonging to logical shards [start..end] for a Colo's
// tables from srcDSN to dstDSN and verifies per-table migrated row counts.
func CopyLogicalRange(ctx context.Context, srcDSN, dstDSN string, colo planner.ColoConfig, numLogical, start, end int) (map[string]int64, error) {
	src, err := pgx.Connect(ctx, srcDSN)
	if err != nil {
		return nil, err
	}
	defer src.Close(ctx)

	dst, err := pgx.Connect(ctx, dstDSN)
	if err != nil {
		return nil, err
	}
	defer dst.Close(ctx)

	counts := make(map[string]int64, len(colo.Tables))
	for _, tbl := range colo.Tables {
		rows, err := src.Query(ctx, fmt.Sprintf("SELECT * FROM %s", pgx.Identifier{tbl}.Sanitize()))
		if err != nil {
			return nil, err
		}

		descs := rows.FieldDescriptions()
		keyIdx := -1
		colNames := make([]string, len(descs))
		for i, d := range descs {
			colNames[i] = d.Name
			if d.Name == colo.ShardKey {
				keyIdx = i
			}
		}
		if keyIdx < 0 {
			rows.Close()
			return nil, fmt.Errorf("split: shard key %q not found on table %s", colo.ShardKey, tbl)
		}

		var batch [][]any
		for rows.Next() {
			vals, err := rows.Values()
			if err != nil {
				rows.Close()
				return nil, err
			}
			bucket := hashBucket(colo.Name, fmt.Sprint(vals[keyIdx]), numLogical)
			if bucket >= start && bucket <= end {
				batch = append(batch, vals)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()

		copied, err := dst.CopyFrom(ctx, pgx.Identifier{tbl}, colNames, pgx.CopyFromRows(batch))
		if err != nil {
			return nil, err
		}
		if copied != int64(len(batch)) {
			return nil, fmt.Errorf("%w: table %s expected %d copied %d", ErrChecksumMismatch, tbl, len(batch), copied)
		}
		counts[tbl] = copied
	}
	return counts, nil
}

func hashBucket(colo, keyVal string, numLogical int) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(colo))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(keyVal))
	return int(h.Sum64() % uint64(numLogical))
}

