package consumer

import (
	"github.com/dyl-07/queue/internal/broker"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
)

// Poller 拉取分区消息并投递。
type Poller struct {
	store   *store.Store
	metrics *metrics.Metrics
}

// NewPoller 创建拉取器。
func NewPoller(st *store.Store, m *metrics.Metrics) *Poller {
	return &Poller{store: st, metrics: m}
}

// Poll 拉取并投递分区消息。
func (p *Poller) Poll(group, topic, partition string) []model.Message {
	return broker.Deliver(p.store, p.metrics, group, topic, partition)
}
