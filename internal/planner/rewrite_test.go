package planner

import (
	"strings"
	"testing"
)

func TestRewriteTableForLogicalShard(t *testing.T) {
	p := testPlanner(t)

	got, err := RewriteTableForLogicalShard("SELECT orders.id, countries.name FROM orders JOIN countries ON orders.country_id = countries.id WHERE orders.user_id = 42", p.reg, 7)
	if err != nil {
		t.Fatalf("RewriteTableForLogicalShard: %v", err)
	}
	if !strings.Contains(got, "orders_shard_7") {
		t.Fatalf("expected orders_shard_7 in rewritten SQL: %s", got)
	}
	if strings.Contains(got, "countries_shard_") {
		t.Fatalf("global table countries must not be rewritten: %s", got)
	}

	ins, err := RewriteTableForLogicalShard("INSERT INTO orders (id, user_id) VALUES (1, 42)", p.reg, 3)
	if err != nil {
		t.Fatalf("Rewrite INSERT: %v", err)
	}
	if !strings.Contains(ins, "orders_shard_3") {
		t.Fatalf("expected orders_shard_3 in INSERT: %s", ins)
	}
}

func TestGenerateLogicalViewsSQL(t *testing.T) {
	ddl := GenerateLogicalViewsSQL(Config{
		Colos: []ColoConfig{
			{Name: "customer_colo", ShardKey: "user_id", Tables: []string{"orders"}},
		},
	}, 2)

	if !strings.Contains(ddl, "CREATE OR REPLACE VIEW orders_shard_0") || !strings.Contains(ddl, "CREATE OR REPLACE VIEW orders_shard_1") {
		t.Fatalf("unexpected DDL:\n%s", ddl)
	}
}

