package planner

import (
	"context"
	"sync"

	"github.com/jackc/pgx/v5"
)

// SchemaCache stores ordered column names per table (loaded from pg_attribute)
// so positional INSERTs without explicit column lists can still extract shard keys.
type SchemaCache struct {
	mu      sync.RWMutex
	columns map[string][]string // table -> ordered column names
}

func NewSchemaCache() *SchemaCache {
	return &SchemaCache{columns: make(map[string][]string)}
}

func (s *SchemaCache) SetTableColumns(table string, cols []string) {
	name := normalizeIdent(table)
	cp := make([]string, len(cols))
	for i, c := range cols {
		cp[i] = normalizeIdent(c)
	}
	s.mu.Lock()
	s.columns[name] = cp
	s.mu.Unlock()
}

func (s *SchemaCache) ColumnIndex(table, col string) int {
	name := normalizeIdent(table)
	target := normalizeIdent(col)

	s.mu.RLock()
	cols := s.columns[name]
	s.mu.RUnlock()

	for i, c := range cols {
		if c == target {
			return i
		}
	}
	return -1
}

// LoadFromPostgres queries pg_attribute for all user tables in the public schema.
func (s *SchemaCache) LoadFromPostgres(ctx context.Context, dsn string) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	rows, err := conn.Query(ctx, `
		SELECT c.relname, a.attname
		FROM pg_attribute a
		JOIN pg_class c ON a.attrelid = c.oid
		JOIN pg_namespace n ON c.relnamespace = n.oid
		WHERE n.nspname = 'public'
		  AND c.relkind IN ('r', 'p')
		  AND a.attnum > 0
		  AND NOT a.attisdropped
		ORDER BY c.relname, a.attnum
	`)
	if err != nil {
		return err
	}
	defer rows.Close()

	next := make(map[string][]string)
	for rows.Next() {
		var tbl, col string
		if err := rows.Scan(&tbl, &col); err != nil {
			return err
		}
		key := normalizeIdent(tbl)
		next[key] = append(next[key], normalizeIdent(col))
	}
	if err := rows.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.columns = next
	s.mu.Unlock()
	return nil
}

