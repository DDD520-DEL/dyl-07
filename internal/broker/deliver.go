package broker

import (
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
)

// Deliver 向消费组投递分区消息；已归档分区不参与投递。
func Deliver(st *store.Store, m *metrics.Metrics, group, topic, partition string) []model.Message {
	if st.IsArchived(topic, partition) {
		return nil
	}
	committed := st.ReadOffset(group, topic, partition)
	messages := st.MessagesAfter(topic, partition, committed)
	delivered := make([]model.Message, 0, len(messages))
	for _, msg := range messages {
		st.RecordUnacked(group, msg)
		delivered = append(delivered, msg)
		m.Delivered.Add(1)
	}
	return delivered
}
