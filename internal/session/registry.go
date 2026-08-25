package session

import (
	"sort"
	"sync"

	"github.com/dyl-07/queue/internal/model"
)

// Registry 维护消费者会话。
type Registry struct {
	mu       sync.RWMutex
	sessions map[string]model.Session
	buffers  map[string][]model.Message
}

// NewRegistry 创建会话注册表。
func NewRegistry() *Registry {
	return &Registry{
		sessions: make(map[string]model.Session),
		buffers:  make(map[string][]model.Message),
	}
}

// Register 登记会话。
func (r *Registry) Register(session model.Session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions[session.Client] = session
}

// Heartbeat 刷新会话存活。
func (r *Registry) Heartbeat(client string, now int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if session, ok := r.sessions[client]; ok {
		session.LastSeen = now
		r.sessions[client] = session
	}
}

// List 返回全部会话。
func (r *Registry) List() []model.Session {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]model.Session, 0, len(r.sessions))
	for _, session := range r.sessions {
		out = append(out, session)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Client < out[j].Client })
	return out
}

// Count 返回会话数量。
func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.sessions)
}

// RemoveGroup 移除某消费组全部会话与待投递缓冲。
func (r *Registry) RemoveGroup(group string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	removed := 0
	for client, session := range r.sessions {
		if session.Group == group {
			delete(r.sessions, client)
			delete(r.buffers, client)
			removed++
		}
	}
	return removed
}
