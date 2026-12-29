package planner

import (
	"errors"
	"testing"
)

func testPlanner(t *testing.T) *Planner {
	t.Helper()
	reg, err := NewRegistry(Config{
		GlobalTables: []string{"countries", "plans"},
		Colos: []ColoConfig{
			{
				Name:     "customer_colo",
				ShardKey: "user_id",
				Tables:   []string{"users", "orders", "order_items"},
			},
			{
				Name:     "catalog_colo",
				ShardKey: "product_id",
				Tables:   []string{"products", "reviews"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return New(reg)
}

func TestPlanSingleShardQueries(t *testing.T) {
	p := testPlanner(t)

	cases := []struct {
		name      string
		sql       string
		wantColo  string
		wantVal   string
		wantParam int32
	}{
		{
			name:     "simple select",
			sql:      "SELECT * FROM orders WHERE user_id = 42",
			wantColo: "customer_colo",
			wantVal:  "42",
		},
		{
			name:     "aliased join within same colo",
			sql:      "SELECT o.id, i.sku FROM orders o JOIN order_items i ON o.id = i.order_id WHERE o.user_id = 99 AND o.status = 'paid'",
			wantColo: "customer_colo",
			wantVal:  "99",
		},
		{
			name:      "parameterized extended query",
			sql:       "SELECT * FROM products WHERE product_id = $1",
			wantColo:  "catalog_colo",
			wantParam: 1,
		},
		{
			name:     "insert with column list",
			sql:      "INSERT INTO orders (id, user_id, total) VALUES (10, 777, 500)",
			wantColo: "customer_colo",
			wantVal:  "777",
		},
		{
			name:     "update with where",
			sql:      "UPDATE users SET name = 'bob' WHERE user_id = 12",
			wantColo: "customer_colo",
			wantVal:  "12",
		},
		{
			name:     "delete with string shard key",
			sql:      "DELETE FROM reviews WHERE product_id = 'B08XYZ'",
			wantColo: "catalog_colo",
			wantVal:  "B08XYZ",
		},
		{
			name:     "cte using colo table",
			sql:      "WITH recent AS (SELECT * FROM orders WHERE user_id = 55) SELECT * FROM recent",
			wantColo: "customer_colo",
			wantVal:  "55",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := p.PlanSQL(tc.sql)
			if err != nil {
				t.Fatalf("PlanSQL error: %v", err)
			}
			if plan.Kind != PlanSingleShard {
				t.Fatalf("got kind %s, want SingleShard", plan.Kind)
			}
			if plan.Colo != tc.wantColo {
				t.Fatalf("got colo %q, want %q", plan.Colo, tc.wantColo)
			}
			if tc.wantParam > 0 {
				if plan.ParamIndex != tc.wantParam {
					t.Fatalf("got param $%d, want $%d", plan.ParamIndex, tc.wantParam)
				}
			} else if len(plan.ShardVals) != 1 || plan.ShardVals[0] != tc.wantVal {
				t.Fatalf("got vals %v, want [%s]", plan.ShardVals, tc.wantVal)
			}
		})
	}
}

func TestPlanRejectionsAndScatterGather(t *testing.T) {
	p := testPlanner(t)

	// Cross-colo JOIN must be rejected.
	if plan, err := p.PlanSQL("SELECT o.id, p.title FROM orders o JOIN products p ON o.product_id = p.id WHERE o.user_id = 1"); !errors.Is(err, ErrCrossColoJoin) || plan.Kind != PlanReject {
		t.Fatalf("expected ErrCrossColoJoin, got plan=%+v err=%v", plan, err)
	}

	// Unknown table must be rejected.
	if plan, err := p.PlanSQL("SELECT * FROM mystery_table WHERE id = 1"); !errors.Is(err, ErrUnknownTable) || plan.Kind != PlanReject {
		t.Fatalf("expected ErrUnknownTable, got plan=%+v err=%v", plan, err)
	}

	// Multi-row INSERT across different shard keys must be rejected.
	if plan, err := p.PlanSQL("INSERT INTO orders (id, user_id) VALUES (1, 10), (2, 20)"); !errors.Is(err, ErrCrossShardWrite) || plan.Kind != PlanReject {
		t.Fatalf("expected ErrCrossShardWrite, got plan=%+v err=%v", plan, err)
	}

	// Missing shard key falls back to ScatterGather and extracts ORDER BY / LIMIT / OFFSET.
	plan, err := p.PlanSQL("SELECT * FROM orders ORDER BY id DESC LIMIT 10 OFFSET 5")
	if err != nil || plan.Kind != PlanScatterGather || plan.Colo != "customer_colo" {
		t.Fatalf("expected ScatterGather(customer_colo), got plan=%+v err=%v", plan, err)
	}
	if plan.OrderByCol != "id" || !plan.OrderDesc || plan.Limit != 10 || plan.Offset != 5 {
		t.Fatalf("unexpected sort/limit: %+v", plan)
	}

	// IN list produces MultiShard.
	plan, err = p.PlanSQL("SELECT * FROM orders WHERE user_id IN (1, 2, 3)")
	if err != nil || plan.Kind != PlanMultiShard || len(plan.ShardVals) != 3 {
		t.Fatalf("expected MultiShard(3), got plan=%+v err=%v", plan, err)
	}

	// Global table.
	plan, err = p.PlanSQL("SELECT * FROM countries")
	if err != nil || plan.Kind != PlanGlobal {
		t.Fatalf("expected PlanGlobal, got plan=%+v err=%v", plan, err)
	}

	// Transaction control.
	plan, err = p.PlanSQL("BEGIN")
	if err != nil || plan.Kind != PlanTxControl || plan.TxOp != "BEGIN" {
		t.Fatalf("expected PlanTxControl(BEGIN), got plan=%+v err=%v", plan, err)
	}
}

