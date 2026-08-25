package dlq

import (
	"sort"
	"sync"

	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/idgen"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
)

// DeadLetterQueue 记录校验失败的消息。
type DeadLetterQueue struct {
	mu      sync.Mutex
	letters []model.DeadLetter
	idgen   *idgen.IDGen
	metrics *metrics.Metrics
	clock   clock.Clock
}

// New 创建死信队列。
func New(gen *idgen.IDGen, m *metrics.Metrics, clk clock.Clock) *DeadLetterQueue {
	return &DeadLetterQueue{idgen: gen, metrics: m, clock: clk}
}

// Enqueue 记录一条死信。
func (q *DeadLetterQueue) Enqueue(topic, reason, raw string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.letters = append(q.letters, model.DeadLetter{
		ID: q.idgen.Next(), Topic: topic, Reason: reason, Raw: raw, Ts: q.clock.Now(),
	})
	q.metrics.DeadLetters.Add(1)
}

// List 返回全部死信记录。
func (q *DeadLetterQueue) List() []model.DeadLetter {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]model.DeadLetter, len(q.letters))
	copy(out, q.letters)
	sort.Slice(out, func(i, j int) bool { return out[i].Ts < out[j].Ts })
	return out
}

// Count 返回死信数量。
func (q *DeadLetterQueue) Count() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.letters)
}
