package session

import (
	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
)

// Manager 负责会话重连恢复。
type Manager struct {
	registry *Registry
	store    *store.Store
	metrics  *metrics.Metrics
	clock    clock.Clock
}

// NewManager 创建会话管理器。
func NewManager(registry *Registry, st *store.Store, m *metrics.Metrics, clk clock.Clock) *Manager {
	return &Manager{registry: registry, store: st, metrics: m, clock: clk}
}

// Connect 登记会话。
func (m *Manager) Connect(group, client string) {
	m.registry.Register(model.Session{Group: group, Client: client, LastSeen: m.clock.Now()})
}

// Reconnect 重连：刷新心跳并重放未确认消息。
func (m *Manager) Reconnect(group, client string) []model.Message {
	m.registry.Heartbeat(client, m.clock.Now())
	replayed := m.store.ReplayUnacked(group)
	replayed = append(replayed, m.registry.DrainBuffer(client)...)
	for range replayed {
		m.metrics.Replays.Add(1)
	}
	return replayed
}

// DeleteGroup 清理某消费组全部会话。
func (m *Manager) DeleteGroup(group string) int {
	return m.registry.RemoveGroup(group)
}

// AppendToBuffer 向客户端待投递缓冲追加消息。
func (m *Manager) AppendToBuffer(client string, messages []model.Message) {
	m.registry.AppendBuffer(client, messages)
}

// BufferLen 返回客户端待投递缓冲长度。
func (m *Manager) BufferLen(client string) int {
	return m.registry.BufferLen(client)
}

// PruneStale 清理过期会话。
func (m *Manager) PruneStale(ttl int64) []string {
	return m.registry.PruneStale(m.clock.Now(), ttl)
}
