package api

import (
	"encoding/json"
	"net/http"

	"github.com/dyl-07/queue/internal/dlq"
	"github.com/dyl-07/queue/internal/group"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/registry"
	"github.com/dyl-07/queue/internal/session"
	"github.com/dyl-07/queue/internal/store"
)

// HandleStatus 返回服务运行状态汇总。
func HandleStatus(
	st *store.Store,
	m *metrics.Metrics,
	groups *group.Manager,
	sessions *session.Registry,
	nodes *registry.Registry,
	queue *dlq.DeadLetterQueue,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		stats := st.Stats()
		report := model.StatusReport{
			Nodes:       nodes.Count(),
			Groups:      groups.Count(),
			Sessions:    sessions.Count(),
			Topics:      stats.Topics,
			Messages:    int64(stats.Messages),
			DeadLetters: int64(queue.Count()),
			Deliveries:  m.Delivered.Load(),
			Offsets:     stats.Offsets,
			Archived:    stats.Archived,
		}
		_ = json.NewEncoder(w).Encode(report)
	}
}
