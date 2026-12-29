package planner

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

var (
	ErrDuplicateTable = errors.New("planner: table registered in multiple colos or global")
	ErrEmptyShardKey  = errors.New("planner: colo missing shard_key")
)

// Config mirrors colos.yaml.
type Config struct {
	GlobalTables []string     `yaml:"global_tables"`
	Colos        []ColoConfig `yaml:"colos"`
}

type ColoConfig struct {
	Name     string   `yaml:"name"`
	ShardKey string   `yaml:"shard_key"`
	Tables   []string `yaml:"tables"`
}

type Colo struct {
	Name     string
	ShardKey string
}

// Registry maps table names (lowercased) to their Colo or global status.
type Registry struct {
	tableToColo map[string]*Colo
	global      map[string]bool
}

func LoadRegistry(path string) (*Registry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	return NewRegistry(cfg)
}

func NewRegistry(cfg Config) (*Registry, error) {
	r := &Registry{
		tableToColo: make(map[string]*Colo),
		global:      make(map[string]bool),
	}

	for _, tbl := range cfg.GlobalTables {
		name := normalizeIdent(tbl)
		if r.global[name] {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateTable, name)
		}
		r.global[name] = true
	}

	for _, cc := range cfg.Colos {
		if strings.TrimSpace(cc.ShardKey) == "" {
			return nil, fmt.Errorf("%w: %s", ErrEmptyShardKey, cc.Name)
		}
		colo := &Colo{
			Name:     cc.Name,
			ShardKey: normalizeIdent(cc.ShardKey),
		}
		for _, tbl := range cc.Tables {
			name := normalizeIdent(tbl)
			if r.global[name] || r.tableToColo[name] != nil {
				return nil, fmt.Errorf("%w: %s", ErrDuplicateTable, name)
			}
			r.tableToColo[name] = colo
		}
	}

	return r, nil
}

func (r *Registry) Lookup(table string) (colo *Colo, isGlobal bool, ok bool) {
	name := normalizeIdent(table)
	if r.global[name] {
		return nil, true, true
	}
	if c := r.tableToColo[name]; c != nil {
		return c, false, true
	}
	return nil, false, false
}

func normalizeIdent(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

