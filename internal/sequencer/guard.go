package sequencer

import "sync"

// Guard 维护每个分区的最大发布序列号。
type Guard struct {
	mu   sync.Mutex
	last map[string]int64
}

// New 创建 Guard。
func New() *Guard {
	return &Guard{last: make(map[string]int64)}
}

// Accept 只有当新序列号严格大于已存序列号时才接受，并更新该分区的最大序列号。
// 序列号更小或相等的旧重试消息将被直接丢弃；分区的首条消息总是被接受。
func (g *Guard) Accept(partition string, seq int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	last, ok := g.last[partition]
	if ok && seq <= last {
		return false
	}
	g.last[partition] = seq
	return true
}

// Last 返回某分区当前最大序列号。
func (g *Guard) Last(partition string) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.last[partition]
}
