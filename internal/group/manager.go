package group

import (
	"sort"
	"sync"

	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/session"
)

// Manager 管理消费组生命周期。
type Manager struct {
	mu      sync.RWMutex
	groups  map[string]model.ConsumerGroup
	session *session.Registry
	clock   clock.Clock
}

// NewManager 创建消费组管理器。
func NewManager(reg *session.Registry, clk clock.Clock) *Manager {
	return &Manager{groups: make(map[string]model.ConsumerGroup), session: reg, clock: clk}
}

// Create 创建消费组。
func (m *Manager) Create(id string, topics []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groups[id] = model.ConsumerGroup{ID: id, Topics: append([]string(nil), topics...), Created: m.clock.Now()}
}

// Delete 删除消费组并清理其会话。
func (m *Manager) Delete(id string) {
	m.mu.Lock()
	delete(m.groups, id)
	m.mu.Unlock()
	m.session.RemoveGroup(id)
}

// List 返回全部消费组。
func (m *Manager) List() []model.ConsumerGroup {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]model.ConsumerGroup, 0, len(m.groups))
	for _, group := range m.groups {
		out = append(out, group)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Count 返回消费组数量。
func (m *Manager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.groups)
}
