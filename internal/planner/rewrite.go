package planner

import (
	"fmt"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

// GenerateLogicalViewsSQL emits Postgres CREATE OR REPLACE VIEW statements
// for Figma-style logical sharding on a single database before physical splitting.
func GenerateLogicalViewsSQL(cfg Config, numLogical int) string {
	var b strings.Builder
	for _, cc := range cfg.Colos {
		key := normalizeIdent(cc.ShardKey)
		for _, tbl := range cc.Tables {
			t := normalizeIdent(tbl)
			for i := 0; i < numLogical; i++ {
				fmt.Fprintf(&b,
					"CREATE OR REPLACE VIEW %s_shard_%d AS SELECT * FROM %s WHERE ((hashtext(%s::text) & 2147483647) %% %d) = %d;\n",
					t, i, t, key, numLogical, i,
				)
			}
		}
	}
	return b.String()
}

// RewriteTableForLogicalShard rewrites all sharded table RangeVar nodes in SQL
// to `<table_name>_shard_<logicalShard>` and deparses back to SQL.
func RewriteTableForLogicalShard(sql string, reg *Registry, logicalShard int) (string, error) {
	tree, err := pg_query.Parse(sql)
	if err != nil {
		return "", err
	}
	if len(tree.Stmts) != 1 || tree.Stmts[0].Stmt == nil {
		return "", ErrUnsupportedSQL
	}

	stmt := tree.Stmts[0].Stmt
	switch s := stmt.Node.(type) {
	case *pg_query.Node_SelectStmt:
		ctes := collectCTENames(s.SelectStmt.WithClause)
		rewriteSelect(s.SelectStmt, reg, ctes, logicalShard)
	case *pg_query.Node_InsertStmt:
		rewriteRangeVar(s.InsertStmt.Relation, reg, nil, logicalShard)
	case *pg_query.Node_UpdateStmt:
		ctes := collectCTENames(s.UpdateStmt.WithClause)
		rewriteRangeVar(s.UpdateStmt.Relation, reg, ctes, logicalShard)
		for _, n := range s.UpdateStmt.FromClause {
			rewriteNode(n, reg, ctes, logicalShard)
		}
	case *pg_query.Node_DeleteStmt:
		ctes := collectCTENames(s.DeleteStmt.WithClause)
		rewriteRangeVar(s.DeleteStmt.Relation, reg, ctes, logicalShard)
		for _, n := range s.DeleteStmt.UsingClause {
			rewriteNode(n, reg, ctes, logicalShard)
		}
	default:
		return sql, nil
	}

	return pg_query.Deparse(tree)
}

func rewriteSelect(sel *pg_query.SelectStmt, reg *Registry, ctes map[string]bool, logicalShard int) {
	if sel == nil {
		return
	}
	if sel.WithClause != nil {
		for _, n := range sel.WithClause.Ctes {
			if cte := n.GetCommonTableExpr(); cte != nil && cte.Ctequery != nil {
				rewriteSelect(cte.Ctequery.GetSelectStmt(), reg, ctes, logicalShard)
			}
		}
	}
	for _, n := range sel.FromClause {
		rewriteNode(n, reg, ctes, logicalShard)
	}
	rewriteSelect(sel.Larg, reg, ctes, logicalShard)
	rewriteSelect(sel.Rarg, reg, ctes, logicalShard)
}

func rewriteNode(n *pg_query.Node, reg *Registry, ctes map[string]bool, logicalShard int) {
	if n == nil {
		return
	}
	switch v := n.Node.(type) {
	case *pg_query.Node_RangeVar:
		rewriteRangeVar(v.RangeVar, reg, ctes, logicalShard)
	case *pg_query.Node_JoinExpr:
		rewriteNode(v.JoinExpr.Larg, reg, ctes, logicalShard)
		rewriteNode(v.JoinExpr.Rarg, reg, ctes, logicalShard)
	case *pg_query.Node_RangeSubselect:
		if v.RangeSubselect.Subquery != nil {
			rewriteSelect(v.RangeSubselect.Subquery.GetSelectStmt(), reg, ctes, logicalShard)
		}
	}
}

func rewriteRangeVar(rv *pg_query.RangeVar, reg *Registry, ctes map[string]bool, logicalShard int) {
	if rv == nil {
		return
	}
	name := normalizeIdent(rv.Relname)
	if ctes[name] {
		return
	}
	_, isGlobal, ok := reg.Lookup(name)
	if !ok || isGlobal {
		return
	}
	// Preserve original table name as alias if none was specified so qualified refs (orders.id) still resolve.
	if rv.Alias == nil {
		rv.Alias = &pg_query.Alias{Aliasname: name}
	}
	rv.Relname = fmt.Sprintf("%s_shard_%d", name, logicalShard)
}

