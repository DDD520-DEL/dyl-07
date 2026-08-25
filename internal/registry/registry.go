package registry

import (
	"sort"
	"sync"

	"github.com/dyl-07/queue/internal/model"
)

// Registry 维护 broker 节点注册表。
type Registry struct {
	mu    sync.RWMutex
	nodes map[string]model.BrokerNode
}

// New 创建节点注册表。
func New() *Registry {
	return &Registry{nodes: make(map[string]model.BrokerNode)}
}

// Register 注册或刷新节点。
func (r *Registry) Register(node model.BrokerNode) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nodes[node.ID] = node
}

// List 返回全部节点。
func (r *Registry) List() []model.BrokerNode {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]model.BrokerNode, 0, len(r.nodes))
	for _, node := range r.nodes {
		out = append(out, node)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Count 返回节点数量。
func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodes)
}

// Get 返回指定节点。
func (r *Registry) Get(id string) (model.BrokerNode, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	node, ok := r.nodes[id]
	return node, ok
}

// PruneStale 移除超过 ttl 秒未心跳的节点，返回被移除的 ID。
func (r *Registry) PruneStale(now, ttl int64) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	removed := make([]string, 0)
	for id, node := range r.nodes {
		if now-node.LastSeen > ttl {
			delete(r.nodes, id)
			removed = append(removed, id)
		}
	}
	return removed
}
