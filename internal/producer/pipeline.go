package producer

import (
	"encoding/json"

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

// HandleRaw 解析并发布一条消息；解析或校验失败的消息进入死信队列并记录原因。
func (p *Pipeline) HandleRaw(raw []byte) (model.Message, error) {
	msg, err := decode.Decode(raw)
	if err != nil {
		// 解码失败（例如字段类型不匹配）必须留下痕迹：写入死信队列并返回错误，
		// 不能吞掉错误后用零值消息继续走校验，否则消息会被静默丢弃。
		p.reject(string(raw), "decode failed: "+err.Error())
		return model.Message{}, err
	}
	if err := validation.ValidateMessage(msg); err != nil {
		p.reject(string(raw), "validation failed: "+err.Error())
		return model.Message{}, err
	}
	if !p.store.AppendWithGuard(p.guard, msg) {
		// 序列号被守卫拒收属于幂等去重（重复/重放），不计死信，也不视为错误。
		p.metrics.Rejected.Add(1)
		return model.Message{}, nil
	}
	p.metrics.Produced.Add(1)
	return msg, nil
}

// reject 把一条被拒收的消息记入死信队列，并累加拒收计数。
// topic 取自消息体（若可用），解码失败时无法可靠获取，则记为空。
func (p *Pipeline) reject(raw, reason string) {
	topic := bestEffortTopic(raw)
	p.dlq.Enqueue(topic, reason, raw)
	p.metrics.Rejected.Add(1)
}

// bestEffortTopic 尽力从原始报文中提取 topic，用于死信归类。
// 解码失败时无法信任结构化解析结果，故单独做一次只取 topic 的轻量解析。
func bestEffortTopic(raw string) string {
	var probe struct {
		Topic string `json:"topic"`
	}
	_ = json.Unmarshal([]byte(raw), &probe)
	return probe.Topic
}
