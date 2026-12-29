package shard

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"sort"
	"sync/atomic"

	"github.com/scalene/dbproxy/internal/pool"
	"github.com/scalene/dbproxy/internal/wire"
	"gopkg.in/yaml.v3"
)

var (
	ErrInvalidShardMap = errors.New("shard: invalid shard map")
	ErrUnknownShard    = errors.New("shard: unknown physical shard")
)

type PhysicalConfig struct {
	Addr       string `yaml:"addr"`
	User       string `yaml:"user"`
	Password   string `yaml:"password"`
	Database   string `yaml:"database"`
	MaxConns   int    `yaml:"max_conns"`
	ResetOnPut bool   `yaml:"reset_on_put"`
}

type RangeMapping struct {
	Start         int    `yaml:"start"`
	End           int    `yaml:"end"`
	PhysicalShard string `yaml:"physical_shard"`
}

type MapConfig struct {
	NumLogicalShards int                       `yaml:"num_logical_shards"`
	GlobalShard      string                    `yaml:"global_shard"`
	PhysicalShards   map[string]PhysicalConfig `yaml:"physical_shards"`
	Routes           []RangeMapping            `yaml:"routes"`
}

// Table is an immutable snapshot of logical_bucket -> physical_shard_id.
type Table struct {
	numLogical  uint64
	buckets     []string
	globalShard string
	physicalIDs []string
}

// Router maps (colo, shardKeyVal) to a physical shard Pool via an atomic Table.
type Router struct {
	table atomic.Pointer[Table]
	pools map[string]*pool.Pool
}

func LoadMapConfig(path string) (MapConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return MapConfig{}, err
	}
	var cfg MapConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return MapConfig{}, err
	}
	return cfg, nil
}

func BuildTable(cfg MapConfig) (*Table, error) {
	if cfg.NumLogicalShards <= 0 {
		return nil, fmt.Errorf("%w: num_logical_shards must be > 0", ErrInvalidShardMap)
	}
	if len(cfg.PhysicalShards) == 0 {
		return nil, fmt.Errorf("%w: no physical_shards defined", ErrInvalidShardMap)
	}
	if _, ok := cfg.PhysicalShards[cfg.GlobalShard]; !ok {
		return nil, fmt.Errorf("%w: global_shard %q not in physical_shards", ErrInvalidShardMap, cfg.GlobalShard)
	}

	buckets := make([]string, cfg.NumLogicalShards)
	for _, r := range cfg.Routes {
		if r.Start < 0 || r.End >= cfg.NumLogicalShards || r.Start > r.End {
			return nil, fmt.Errorf("%w: invalid range [%d, %d]", ErrInvalidShardMap, r.Start, r.End)
		}
		if _, ok := cfg.PhysicalShards[r.PhysicalShard]; !ok {
			return nil, fmt.Errorf("%w: route references unknown shard %q", ErrUnknownShard, r.PhysicalShard)
		}
		for i := r.Start; i <= r.End; i++ {
			if buckets[i] != "" {
				return nil, fmt.Errorf("%w: overlapping route for logical shard %d", ErrInvalidShardMap, i)
			}
			buckets[i] = r.PhysicalShard
		}
	}

	for i, b := range buckets {
		if b == "" {
			return nil, fmt.Errorf("%w: logical shard %d has no physical route", ErrInvalidShardMap, i)
		}
	}

	ids := make([]string, 0, len(cfg.PhysicalShards))
	for id := range cfg.PhysicalShards {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	return &Table{
		numLogical:  uint64(cfg.NumLogicalShards),
		buckets:     buckets,
		globalShard: cfg.GlobalShard,
		physicalIDs: ids,
	}, nil
}

func NewRouter(cfg MapConfig) (*Router, error) {
	tbl, err := BuildTable(cfg)
	if err != nil {
		return nil, err
	}

	pools := make(map[string]*pool.Pool, len(cfg.PhysicalShards))
	for id, pc := range cfg.PhysicalShards {
		p, err := pool.New(pool.Config{
			Addr:       pc.Addr,
			User:       pc.User,
			Password:   pc.Password,
			Database:   pc.Database,
			MaxConns:   pc.MaxConns,
			ResetOnPut: pc.ResetOnPut,
		})
		if err != nil {
			for _, created := range pools {
				created.Close()
			}
			return nil, err
		}
		pools[id] = p
	}

	r := &Router{pools: pools}
	r.table.Store(tbl)
	return r, nil
}

// LogicalShard computes a deterministic bucket in [0, numLogical) using FNV-1a.
func (t *Table) LogicalShard(colo, keyVal string) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(colo))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(keyVal))
	return int(h.Sum64() % t.numLogical)
}

func (r *Router) Resolve(colo, keyVal string) (logical int, physicalID string) {
	tbl := r.table.Load()
	logical = tbl.LogicalShard(colo, keyVal)
	return logical, tbl.buckets[logical]
}

func (r *Router) GlobalShard() string {
	return r.table.Load().globalShard
}

func (r *Router) AllShards() []string {
	ids := r.table.Load().physicalIDs
	out := make([]string, len(ids))
	copy(out, ids)
	return out
}

// Swap atomically replaces the active routing Table (used during live shard splits).
func (r *Router) Swap(next *Table) {
	r.table.Store(next)
}

func (r *Router) Acquire(ctx context.Context, physicalID string) (*pool.Conn, error) {
	p, ok := r.pools[physicalID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownShard, physicalID)
	}
	return p.Acquire(ctx)
}

func (r *Router) Release(physicalID string, c *pool.Conn, dirty bool) {
	if p, ok := r.pools[physicalID]; ok {
		p.Release(c, dirty)
	}
}

func (r *Router) StartupParams() []wire.Frame {
	tbl := r.table.Load()
	if p, ok := r.pools[tbl.globalShard]; ok {
		return p.StartupParams()
	}
	return nil
}

func (r *Router) Warm(ctx context.Context) {
	for id, p := range r.pools {
		c, err := p.Acquire(ctx)
		if err == nil {
			p.Release(c, false)
		} else {
			_ = id // caller logs if needed
		}
	}
}

func (r *Router) Close() {
	for _, p := range r.pools {
		p.Close()
	}
}

