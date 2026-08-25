package partition

import (
	"sort"

	"github.com/dyl-07/queue/internal/policy"
)

// Rebalance 按新分区列表重建路由表与分配。
func (r *Router) Rebalance(partitions []string) {
	if err := policy.ValidateShards(partitions); err != nil {
		return
	}
	assign := make(map[string]string)
	sorted := append([]string(nil), partitions...)
	sort.Strings(sorted)
	for i, partition := range sorted {
		assign[partition] = sorted[(i+1)%len(sorted)]
	}
	r.mu.Lock()
	r.partitions = append([]string(nil), partitions...)
	r.assign = assign
	r.mu.Unlock()
}
