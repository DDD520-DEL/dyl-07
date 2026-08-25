package partition

import (
	"sync"

	"github.com/cespare/xxhash/v2"
)

// Router 负责 topic 到分区的哈希路由。
type Router struct {
	mu      sync.RWMutex
	partitions []string
	assign  map[string]string
}

// New 创建路由表。
func New(partitions []string) *Router {
	return &Router{
		partitions: append([]string(nil), partitions...),
		assign:     make(map[string]string),
	}
}

// Route 返回 topic 当前应写入的分区。
func (r *Router) Route(topic string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.partitions) == 0 {
		return ""
	}
	hash := xxhash.Sum64String(topic)
	return r.partitions[hash%uint64(len(r.partitions))]
}

// Partitions 返回当前分区列表。
func (r *Router) Partitions() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.partitions...)
}

// Assignments 返回当前分配快照。
func (r *Router) Assignments() map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(r.assign))
	for k, v := range r.assign {
		out[k] = v
	}
	return out
}

// SetAssignments 写入分区分配。
func (r *Router) SetAssignments(assign map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.assign = assign
}
