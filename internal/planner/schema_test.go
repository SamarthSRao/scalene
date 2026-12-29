package planner

import "testing"

func TestPositionalInsertWithSchemaCache(t *testing.T) {
	p := testPlanner(t)
	sc := NewSchemaCache()
	sc.SetTableColumns("orders", []string{"id", "user_id", "total"})
	p.SetSchemaCache(sc)

	// No column list: user_id is at index 1 per SchemaCache.
	plan, err := p.PlanSQL("INSERT INTO orders VALUES (10, 888, 500)")
	if err != nil {
		t.Fatalf("PlanSQL error: %v", err)
	}
	if plan.Kind != PlanSingleShard || plan.Colo != "customer_colo" || len(plan.ShardVals) != 1 || plan.ShardVals[0] != "888" {
		t.Fatalf("unexpected plan for positional insert: %+v", plan)
	}

	// DDL detection.
	ddlPlan, err := p.PlanSQL("ALTER TABLE orders ADD COLUMN note text")
	if err != nil || ddlPlan.Kind != PlanDDL {
		t.Fatalf("expected PlanDDL, got %+v err=%v", ddlPlan, err)
	}
}

