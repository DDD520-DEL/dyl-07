package metrics

import "sync/atomic"

// Metrics 汇总运行时计数。
type Metrics struct {
	Produced    atomic.Int64
	Delivered   atomic.Int64
	DeadLetters atomic.Int64
	Rejected    atomic.Int64
	Replays     atomic.Int64
}

// New 创建 Metrics。
func New() *Metrics {
	return &Metrics{}
}

// Snapshot 返回全部计数快照。
func (m *Metrics) Snapshot() map[string]int64 {
	return map[string]int64{
		"produced":     m.Produced.Load(),
		"delivered":    m.Delivered.Load(),
		"dead_letters": m.DeadLetters.Load(),
		"rejected":     m.Rejected.Load(),
		"replays":      m.Replays.Load(),
	}
}
