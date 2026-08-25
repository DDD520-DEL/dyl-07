package api

import (
	"encoding/json"
	"net/http"

	"github.com/dyl-07/queue/internal/dlq"
	"github.com/dyl-07/queue/internal/group"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/store"
)

// HandleTopics 返回 topic 与分区列表。
func HandleTopics(st *store.Store, router *partition.Router) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(struct {
			Topics     []string `json:"topics"`
			Partitions []string `json:"partitions"`
		}{Topics: st.Topics(), Partitions: router.Partitions()})
	}
}

// HandleGroups 返回消费组列表。
func HandleGroups(groups *group.Manager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(groups.List())
	}
}

// HandleDeadLetters 返回死信记录。
func HandleDeadLetters(queue *dlq.DeadLetterQueue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(queue.List())
	}
}
