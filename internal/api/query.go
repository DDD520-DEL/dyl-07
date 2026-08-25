package api

import (
	"encoding/json"
	"net/http"

	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
)

// HandleQuery 查询分区消息与水位。
func HandleQuery(reader *store.PartitionReader, st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		topic := r.URL.Query().Get("topic")
		partition := r.URL.Query().Get("partition")
		group := r.URL.Query().Get("group")
		if topic == "" || partition == "" {
			http.Error(w, "topic/partition required", http.StatusBadRequest)
			return
		}
		messages, err := reader.Read(topic, partition)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		offset := int64(0)
		if group != "" {
			offset = st.ReadOffset(group, topic, partition)
		}
		_ = json.NewEncoder(w).Encode(struct {
			Messages []model.Message `json:"messages"`
			Offset   int64           `json:"offset"`
		}{Messages: messages, Offset: offset})
	}
}
