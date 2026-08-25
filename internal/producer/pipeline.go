package producer

import (
	"github.com/dyl-07/queue/internal/decode"
	"github.com/dyl-07/queue/internal/dlq"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
	"github.com/dyl-07/queue/internal/validation"
)

// Pipeline 处理一条发布：解码、校验、守卫、写入。
type Pipeline struct {
	store   *store.Store
	guard   *sequencer.Guard
	dlq     *dlq.DeadLetterQueue
	metrics *metrics.Metrics
}

// NewPipeline 创建发布管道。
func NewPipeline(st *store.Store, guard *sequencer.Guard, queue *dlq.DeadLetterQueue, m *metrics.Metrics) *Pipeline {
	return &Pipeline{store: st, guard: guard, dlq: queue, metrics: m}
}

// HandleRaw 解析并发布一条消息；解析失败进入死信队列。
func (p *Pipeline) HandleRaw(raw []byte) (model.Message, error) {
	msg, err := decode.Decode(raw)
	if err != nil {
		p.dlq.Enqueue("", "decode-error", string(raw))
		p.metrics.Rejected.Add(1)
		return model.Message{}, err
	}
	if err := validation.ValidateMessage(msg); err != nil {
		p.dlq.Enqueue(msg.Topic, err.Error(), string(raw))
		p.metrics.Rejected.Add(1)
		return model.Message{}, err
	}
	if !p.store.AppendWithGuard(p.guard, msg) {
		p.metrics.Rejected.Add(1)
		return model.Message{}, nil
	}
	p.metrics.Produced.Add(1)
	return msg, nil
}
