package planner

import (
	"errors"
	"fmt"
	"strconv"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

var (
	ErrCrossColoJoin   = errors.New("planner: query joins tables across different colos")
	ErrUnknownTable    = errors.New("planner: table not registered in any colo or global_tables")
	ErrCrossShardWrite = errors.New("planner: multi-row write spans multiple shard keys")
	ErrUnsupportedSQL  = errors.New("planner: unsupported or multi-statement SQL")
)

type PlanKind int

const (
	PlanSingleShard PlanKind = iota
	PlanMultiShard
	PlanScatterGather
	PlanGlobal
	PlanTxControl
	PlanSession
	PlanDDL
	PlanReject
)

func (k PlanKind) String() string {
	switch k {
	case PlanSingleShard:
		return "SingleShard"
	case PlanMultiShard:
		return "MultiShard"
	case PlanScatterGather:
		return "ScatterGather"
	case PlanGlobal:
		return "Global"
	case PlanTxControl:
		return "TxControl"
	case PlanSession:
		return "Session"
	case PlanDDL:
		return "DDL"
	case PlanReject:
		return "Reject"
	default:
		return "Unknown"
	}
}

type Plan struct {
	Kind       PlanKind
	Colo       string
	ShardKey   string
	ShardVals  []string // literal values extracted from SQL
	ParamIndex int32    // >0 if shard key is a $N placeholder (Extended Query)
	OrderByCol string   // optional ORDER BY column for scatter-gather merge
	OrderDesc  bool     // true if ORDER BY ... DESC
	Limit      int64    // -1 if no LIMIT
	Offset     int64    // 0 if no OFFSET
	TxOp       string   // BEGIN, COMMIT, ROLLBACK
	Reason     error
}

type Planner struct {
	reg    *Registry
	schema *SchemaCache
}

func New(reg *Registry) *Planner {
	return &Planner{reg: reg}
}

func (p *Planner) SetSchemaCache(sc *SchemaCache) {
	p.schema = sc
}

// PlanSQL parses SQL into a Postgres AST and produces a routing Plan.
func (p *Planner) PlanSQL(sql string) (Plan, error) {
	tree, err := pg_query.Parse(sql)
	if err != nil {
		return Plan{Kind: PlanReject, Reason: err}, err
	}
	if len(tree.Stmts) != 1 || tree.Stmts[0].Stmt == nil {
		return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
	}

	stmt := tree.Stmts[0].Stmt
	switch s := stmt.Node.(type) {
	case *pg_query.Node_TransactionStmt:
		return Plan{Kind: PlanTxControl, TxOp: txOpName(s.TransactionStmt.Kind)}, nil
	case *pg_query.Node_VariableSetStmt, *pg_query.Node_VariableShowStmt, *pg_query.Node_DiscardStmt:
		return Plan{Kind: PlanSession}, nil
	case *pg_query.Node_SelectStmt:
		return p.planSelect(s.SelectStmt)
	case *pg_query.Node_InsertStmt:
		return p.planInsert(s.InsertStmt)
	case *pg_query.Node_UpdateStmt:
		return p.planUpdate(s.UpdateStmt)
	case *pg_query.Node_DeleteStmt:
		return p.planDelete(s.DeleteStmt)
	case *pg_query.Node_CreateStmt, *pg_query.Node_AlterTableStmt, *pg_query.Node_DropStmt, *pg_query.Node_IndexStmt:
		return Plan{Kind: PlanDDL}, nil
	default:
		return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
	}
}

func txOpName(k pg_query.TransactionStmtKind) string {
	switch k {
	case pg_query.TransactionStmtKind_TRANS_STMT_BEGIN, pg_query.TransactionStmtKind_TRANS_STMT_START:
		return "BEGIN"
	case pg_query.TransactionStmtKind_TRANS_STMT_COMMIT:
		return "COMMIT"
	case pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK:
		return "ROLLBACK"
	default:
		return "OTHER"
	}
}

func (p *Planner) resolveTables(tables []string) (colo *Colo, allGlobal bool, err error) {
	for _, tbl := range tables {
		c, isGlobal, ok := p.reg.Lookup(tbl)
		if !ok {
			return nil, false, fmt.Errorf("%w: %s", ErrUnknownTable, tbl)
		}
		if isGlobal {
			continue
		}
		if colo == nil {
			colo = c
		} else if colo.Name != c.Name {
			return nil, false, fmt.Errorf("%w: %s vs %s", ErrCrossColoJoin, colo.Name, c.Name)
		}
	}
	if colo == nil {
		return nil, true, nil
	}
	return colo, false, nil
}

func (p *Planner) planSelect(sel *pg_query.SelectStmt) (Plan, error) {
	ctes := collectCTENames(sel.WithClause)
	var tables []string
	collectSelectTables(sel, ctes, &tables)

	colo, allGlobal, err := p.resolveTables(tables)
	if err != nil {
		return Plan{Kind: PlanReject, Reason: err}, err
	}
	if allGlobal {
		return Plan{Kind: PlanGlobal}, nil
	}

	vals, paramIdx := extractWhereShardKeys(sel.WhereClause, colo.ShardKey)
	if paramIdx == 0 && len(vals) == 0 && sel.WithClause != nil {
		// Also check CTE bodies for the shard key predicate.
		for _, cteNode := range sel.WithClause.Ctes {
			if cte := cteNode.GetCommonTableExpr(); cte != nil && cte.Ctequery != nil {
				if cteSel := cte.Ctequery.GetSelectStmt(); cteSel != nil {
					vals, paramIdx = extractWhereShardKeys(cteSel.WhereClause, colo.ShardKey)
					if paramIdx > 0 || len(vals) > 0 {
						break
					}
				}
			}
		}
	}

	plan := buildKeyedPlan(colo, vals, paramIdx)
	extractSelectSortLimit(sel, &plan)
	return plan, nil
}

func extractSelectSortLimit(sel *pg_query.SelectStmt, plan *Plan) {
	plan.Limit = -1
	if len(sel.SortClause) > 0 {
		if sb := sel.SortClause[0].GetSortBy(); sb != nil {
			if cr := sb.Node.GetColumnRef(); cr != nil && len(cr.Fields) > 0 {
				if s := cr.Fields[len(cr.Fields)-1].GetString_(); s != nil {
					plan.OrderByCol = normalizeIdent(s.Sval)
				}
			}
			plan.OrderDesc = sb.SortbyDir == pg_query.SortByDir_SORTBY_DESC
		}
	}
	if sel.LimitCount != nil {
		if c := sel.LimitCount.GetAConst(); c != nil && !c.Isnull {
			if iv, ok := c.Val.(*pg_query.A_Const_Ival); ok {
				plan.Limit = int64(iv.Ival.Ival)
			}
		}
	}
	if sel.LimitOffset != nil {
		if c := sel.LimitOffset.GetAConst(); c != nil && !c.Isnull {
			if iv, ok := c.Val.(*pg_query.A_Const_Ival); ok {
				plan.Offset = int64(iv.Ival.Ival)
			}
		}
	}
}

func (p *Planner) planUpdate(upd *pg_query.UpdateStmt) (Plan, error) {
	if upd.Relation == nil {
		return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
	}
	tables := []string{upd.Relation.Relname}
	ctes := collectCTENames(upd.WithClause)
	for _, n := range upd.FromClause {
		collectFromNodeTables(n, ctes, &tables)
	}

	colo, allGlobal, err := p.resolveTables(tables)
	if err != nil {
		return Plan{Kind: PlanReject, Reason: err}, err
	}
	if allGlobal {
		return Plan{Kind: PlanGlobal}, nil
	}

	vals, paramIdx := extractWhereShardKeys(upd.WhereClause, colo.ShardKey)
	return buildKeyedPlan(colo, vals, paramIdx), nil
}

func (p *Planner) planDelete(del *pg_query.DeleteStmt) (Plan, error) {
	if del.Relation == nil {
		return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
	}
	tables := []string{del.Relation.Relname}
	ctes := collectCTENames(del.WithClause)
	for _, n := range del.UsingClause {
		collectFromNodeTables(n, ctes, &tables)
	}

	colo, allGlobal, err := p.resolveTables(tables)
	if err != nil {
		return Plan{Kind: PlanReject, Reason: err}, err
	}
	if allGlobal {
		return Plan{Kind: PlanGlobal}, nil
	}

	vals, paramIdx := extractWhereShardKeys(del.WhereClause, colo.ShardKey)
	return buildKeyedPlan(colo, vals, paramIdx), nil
}

func (p *Planner) planInsert(ins *pg_query.InsertStmt) (Plan, error) {
	if ins.Relation == nil {
		return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
	}
	colo, allGlobal, err := p.resolveTables([]string{ins.Relation.Relname})
	if err != nil {
		return Plan{Kind: PlanReject, Reason: err}, err
	}
	if allGlobal {
		return Plan{Kind: PlanGlobal}, nil
	}

	keyColIdx := -1
	if len(ins.Cols) > 0 {
		for i, colNode := range ins.Cols {
			if rt := colNode.GetResTarget(); rt != nil && normalizeIdent(rt.Name) == colo.ShardKey {
				keyColIdx = i
				break
			}
		}
	} else if p.schema != nil {
		// Positional INSERT without column list: resolve via live pg_attribute SchemaCache.
		keyColIdx = p.schema.ColumnIndex(ins.Relation.Relname, colo.ShardKey)
	}
	if keyColIdx < 0 || ins.SelectStmt == nil {
		return Plan{Kind: PlanScatterGather, Colo: colo.Name, ShardKey: colo.ShardKey}, nil
	}

	sel := ins.SelectStmt.GetSelectStmt()
	if sel == nil || len(sel.ValuesLists) == 0 {
		return Plan{Kind: PlanScatterGather, Colo: colo.Name, ShardKey: colo.ShardKey}, nil
	}

	var firstVal string
	var firstParam int32
	for rowIdx, rowNode := range sel.ValuesLists {
		list := rowNode.GetList()
		if list == nil || keyColIdx >= len(list.Items) {
			return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
		}
		val, param, ok := extractScalarOrParam(list.Items[keyColIdx])
		if !ok {
			return Plan{Kind: PlanReject, Reason: ErrUnsupportedSQL}, ErrUnsupportedSQL
		}
		if rowIdx == 0 {
			firstVal, firstParam = val, param
		} else if param != firstParam || val != firstVal {
			return Plan{Kind: PlanReject, Reason: ErrCrossShardWrite}, ErrCrossShardWrite
		}
	}

	if firstParam > 0 {
		return Plan{Kind: PlanSingleShard, Colo: colo.Name, ShardKey: colo.ShardKey, ParamIndex: firstParam}, nil
	}
	return Plan{Kind: PlanSingleShard, Colo: colo.Name, ShardKey: colo.ShardKey, ShardVals: []string{firstVal}}, nil
}

func buildKeyedPlan(colo *Colo, vals []string, paramIdx int32) Plan {
	if paramIdx > 0 {
		return Plan{Kind: PlanSingleShard, Colo: colo.Name, ShardKey: colo.ShardKey, ParamIndex: paramIdx}
	}
	if len(vals) == 1 {
		return Plan{Kind: PlanSingleShard, Colo: colo.Name, ShardKey: colo.ShardKey, ShardVals: vals}
	}
	if len(vals) > 1 {
		return Plan{Kind: PlanMultiShard, Colo: colo.Name, ShardKey: colo.ShardKey, ShardVals: vals}
	}
	return Plan{Kind: PlanScatterGather, Colo: colo.Name, ShardKey: colo.ShardKey}
}

func collectCTENames(wc *pg_query.WithClause) map[string]bool {
	ctes := make(map[string]bool)
	if wc == nil {
		return ctes
	}
	for _, n := range wc.Ctes {
		if cte := n.GetCommonTableExpr(); cte != nil && cte.Ctename != "" {
			ctes[normalizeIdent(cte.Ctename)] = true
		}
	}
	return ctes
}

func collectSelectTables(sel *pg_query.SelectStmt, ctes map[string]bool, out *[]string) {
	if sel == nil {
		return
	}
	if sel.WithClause != nil {
		for _, n := range sel.WithClause.Ctes {
			if cte := n.GetCommonTableExpr(); cte != nil && cte.Ctequery != nil {
				collectSelectTables(cte.Ctequery.GetSelectStmt(), ctes, out)
			}
		}
	}
	for _, n := range sel.FromClause {
		collectFromNodeTables(n, ctes, out)
	}
	collectSelectTables(sel.Larg, ctes, out)
	collectSelectTables(sel.Rarg, ctes, out)
}

func collectFromNodeTables(n *pg_query.Node, ctes map[string]bool, out *[]string) {
	if n == nil {
		return
	}
	switch v := n.Node.(type) {
	case *pg_query.Node_RangeVar:
		name := normalizeIdent(v.RangeVar.Relname)
		if !ctes[name] {
			*out = append(*out, name)
		}
	case *pg_query.Node_JoinExpr:
		collectFromNodeTables(v.JoinExpr.Larg, ctes, out)
		collectFromNodeTables(v.JoinExpr.Rarg, ctes, out)
	case *pg_query.Node_RangeSubselect:
		if v.RangeSubselect.Subquery != nil {
			collectSelectTables(v.RangeSubselect.Subquery.GetSelectStmt(), ctes, out)
		}
	}
}

func extractWhereShardKeys(where *pg_query.Node, shardKey string) (vals []string, paramIdx int32) {
	if where == nil {
		return nil, 0
	}
	switch v := where.Node.(type) {
	case *pg_query.Node_BoolExpr:
		if v.BoolExpr.Boolop == pg_query.BoolExprType_AND_EXPR {
			for _, arg := range v.BoolExpr.Args {
				vs, p := extractWhereShardKeys(arg, shardKey)
				if p > 0 || len(vs) > 0 {
					return vs, p
				}
			}
		}
	case *pg_query.Node_AExpr:
		op := aExprOp(v.AExpr)
		switch v.AExpr.Kind {
		case pg_query.A_Expr_Kind_AEXPR_OP:
			if op != "=" {
				return nil, 0
			}
			if colMatches(v.AExpr.Lexpr, shardKey) {
				if val, p, ok := extractScalarOrParam(v.AExpr.Rexpr); ok {
					if p > 0 {
						return nil, p
					}
					return []string{val}, 0
				}
			}
			if colMatches(v.AExpr.Rexpr, shardKey) {
				if val, p, ok := extractScalarOrParam(v.AExpr.Lexpr); ok {
					if p > 0 {
						return nil, p
					}
					return []string{val}, 0
				}
			}
		case pg_query.A_Expr_Kind_AEXPR_IN:
			if op != "=" {
				return nil, 0
			}
			if colMatches(v.AExpr.Lexpr, shardKey) {
				if list := v.AExpr.Rexpr.GetList(); list != nil {
					var out []string
					for _, item := range list.Items {
						if val, _, ok := extractScalarOrParam(item); ok && val != "" {
							out = append(out, val)
						}
					}
					return out, 0
				}
			}
		}
	}
	return nil, 0
}

func aExprOp(expr *pg_query.A_Expr) string {
	if len(expr.Name) == 0 {
		return ""
	}
	if s := expr.Name[0].GetString_(); s != nil {
		return s.Sval
	}
	return ""
}

func colMatches(n *pg_query.Node, shardKey string) bool {
	if n == nil {
		return false
	}
	cr := n.GetColumnRef()
	if cr == nil || len(cr.Fields) == 0 {
		return false
	}
	// Last field handles both `org_id` and `o.org_id`.
	last := cr.Fields[len(cr.Fields)-1].GetString_()
	return last != nil && normalizeIdent(last.Sval) == shardKey
}

func extractScalarOrParam(n *pg_query.Node) (val string, paramIdx int32, ok bool) {
	if n == nil {
		return "", 0, false
	}
	if p := n.GetParamRef(); p != nil {
		return "", p.Number, true
	}
	c := n.GetAConst()
	if c == nil || c.Isnull {
		return "", 0, false
	}
	switch v := c.Val.(type) {
	case *pg_query.A_Const_Ival:
		return strconv.FormatInt(int64(v.Ival.Ival), 10), 0, true
	case *pg_query.A_Const_Sval:
		return v.Sval.Sval, 0, true
	}
	return "", 0, false
}

