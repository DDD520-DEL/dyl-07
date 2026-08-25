package consumer

import (
	"sync"

	"github.com/dyl-07/queue/internal/partition"
)

// Router 维护消费端分区分配缓存。
type Router struct {
	mu    sync.RWMutex
	assign map[string]string
}

// NewRouter 创建消费端路由。
func NewRouter() *Router {
	return &Router{assign: make(map[string]string)}
}

// Refresh 从协调端分配表刷新缓存。
func (r *Router) Refresh(source *partition.Router) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.assign = source.Assignments()
}

// Owner 返回分区当前所属节点。
func (r *Router) Owner(partition string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.assign[partition]
}

// Assignments 返回分配快照。
func (r *Router) Assignments() map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(r.assign))
	for k, v := range r.assign {
		out[k] = v
	}
	return out
}
