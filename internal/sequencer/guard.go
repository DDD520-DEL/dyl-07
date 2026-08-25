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

// Accept 只有当新序列号大于已存序列号时才接受。
func (g *Guard) Accept(partition string, seq int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if seq <= g.last[partition] {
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
