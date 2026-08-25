package session

import (
	"github.com/dyl-07/queue/internal/model"
)

// PruneStale 移除超过 ttl 秒未心跳的会话，返回被移除的客户端。
func (r *Registry) PruneStale(now, ttl int64) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	removed := make([]string, 0)
	for client, session := range r.sessions {
		if now-session.LastSeen > ttl {
			delete(r.sessions, client)
			delete(r.buffers, client)
			removed = append(removed, client)
		}
	}
	return removed
}

// BufferLen 返回客户端待投递缓冲长度。
func (r *Registry) BufferLen(client string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.buffers[client])
}

// AppendBuffer 向客户端待投递缓冲追加消息。
func (r *Registry) AppendBuffer(client string, messages []model.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buffers[client] = append(r.buffers[client], messages...)
}

// DrainBuffer 清空客户端待投递缓冲。
func (r *Registry) DrainBuffer(client string) []model.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	messages := r.buffers[client]
	delete(r.buffers, client)
	return messages
}
