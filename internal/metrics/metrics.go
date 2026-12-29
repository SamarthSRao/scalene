package metrics

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

type Registry struct {
	ActiveClients   atomic.Int64
	SingleShard     atomic.Int64
	MultiShard      atomic.Int64
	ScatterGather   atomic.Int64
	GlobalQueries   atomic.Int64
	RejectedQueries atomic.Int64
	PoolErrors      atomic.Int64
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, "# TYPE scalene_active_clients gauge\nscalene_active_clients %d\n", r.ActiveClients.Load())
		fmt.Fprintf(w, "# TYPE scalene_queries_total counter\n")
		fmt.Fprintf(w, "scalene_queries_total{plan=\"single_shard\"} %d\n", r.SingleShard.Load())
		fmt.Fprintf(w, "scalene_queries_total{plan=\"multi_shard\"} %d\n", r.MultiShard.Load())
		fmt.Fprintf(w, "scalene_queries_total{plan=\"scatter_gather\"} %d\n", r.ScatterGather.Load())
		fmt.Fprintf(w, "scalene_queries_total{plan=\"global\"} %d\n", r.GlobalQueries.Load())
		fmt.Fprintf(w, "# TYPE scalene_rejected_queries_total counter\nscalene_rejected_queries_total %d\n", r.RejectedQueries.Load())
		fmt.Fprintf(w, "# TYPE scalene_pool_errors_total counter\nscalene_pool_errors_total %d\n", r.PoolErrors.Load())
	})
}

