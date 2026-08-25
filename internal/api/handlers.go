package api

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/dyl-07/queue/internal/archive"
	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/consumer"
	"github.com/dyl-07/queue/internal/group"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/producer"
	"github.com/dyl-07/queue/internal/registry"
	"github.com/dyl-07/queue/internal/session"
	"github.com/dyl-07/queue/internal/store"
)

// Server 聚合 HTTP 处理器依赖。
type Server struct {
	store    *store.Store
	router   *partition.Router
	pipeline *producer.Pipeline
	metrics  *metrics.Metrics
	groups   *group.Manager
	session  *session.Manager
	consumer *consumer.Poller
	archive  *archive.Manager
	nodes    *registry.Registry
	clock    clock.Clock
}

// NewServer 创建 API 服务器。
func NewServer(
	st *store.Store,
	router *partition.Router,
	pipeline *producer.Pipeline,
	m *metrics.Metrics,
	groups *group.Manager,
	sess *session.Manager,
	poller *consumer.Poller,
	arch *archive.Manager,
	nodes *registry.Registry,
	clk clock.Clock,
) *Server {
	return &Server{
		store: st, router: router, pipeline: pipeline, metrics: m,
		groups: groups, session: sess, consumer: poller, archive: arch,
		nodes: nodes, clock: clk,
	}
}

// HandleProduce 接收单条发布。
func (s *Server) HandleProduce(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 2*1024*1024))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	msg, err := s.pipeline.HandleRaw(raw)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.store.RegisterTopic(msg.Topic)
	w.WriteHeader(http.StatusAccepted)
}

// HandleBatchProduce 批量发布消息。
func HandleBatchProduce(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []model.Message `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := producer.Batch(st, req.Messages); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, msg := range req.Messages {
			st.RegisterTopic(msg.Topic)
		}
		w.WriteHeader(http.StatusAccepted)
	}
}

// HandleConsume 消费组拉取分区消息。
func (s *Server) HandleConsume(w http.ResponseWriter, r *http.Request) {
	groupID := r.URL.Query().Get("group")
	topic := r.URL.Query().Get("topic")
	partition := r.URL.Query().Get("partition")
	client := r.URL.Query().Get("client")
	if groupID == "" || topic == "" || partition == "" {
		http.Error(w, "group/topic/partition required", http.StatusBadRequest)
		return
	}
	delivered := s.consumer.Poll(groupID, topic, partition)
	if client != "" {
		s.session.AppendToBuffer(client, delivered)
	}
	_ = json.NewEncoder(w).Encode(delivered)
}

// HandleCommitOffset 提交消费进度。
func (s *Server) HandleCommitOffset(committer *consumer.Committer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req model.OffsetWatermark
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		committer.Commit(req.Group, req.Topic, req.Partition, req.Offset)
		w.WriteHeader(http.StatusOK)
	}
}

// HandleGroup 创建消费组。
func (s *Server) HandleGroup(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID     string   `json:"id"`
		Topics []string `json:"topics"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.groups.Create(req.ID, req.Topics)
	w.WriteHeader(http.StatusOK)
}

// HandleGroupDelete 删除消费组。
func (s *Server) HandleGroupDelete(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.groups.Delete(req.ID)
	w.WriteHeader(http.StatusOK)
}

// RebalanceConsumer 执行分区重平衡并刷新消费端路由。
func RebalanceConsumer(router *partition.Router, consumerRouter *consumer.Router, partitions []string) error {
	router.Rebalance(partitions)
	consumerRouter.Refresh(router)
	return nil
}

// HandleRebalance 触发分区重平衡。
func (s *Server) HandleRebalance(consumerRouter *consumer.Router) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Partitions []string `json:"partitions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := RebalanceConsumer(s.router, consumerRouter, req.Partitions); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// HandleArchive 归档分区。
func (s *Server) HandleArchive(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic     string `json:"topic"`
		Partition string `json:"partition"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.archive.Archive(req.Topic, req.Partition)
	w.WriteHeader(http.StatusOK)
}

// HandleHeartbeat 接收 broker 节点心跳。
func (s *Server) HandleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req model.BrokerNode
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.nodes.Register(model.BrokerNode{ID: req.ID, Addr: req.Addr, LastSeen: s.clock.Now()})
	w.WriteHeader(http.StatusOK)
}

// HandleSnapshot 导出存储快照。
func HandleSnapshot(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := st.Snapshot()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	}
}

// HandlePartitions 返回分区归属统计。
func HandlePartitions(router *partition.Router) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(router.Stats())
	}
}

// HandlePurgeTopic 删除 topic 全部数据。
func HandlePurgeTopic(st *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Topic string `json:"topic"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		removed := st.PurgeTopic(req.Topic)
		_ = json.NewEncoder(w).Encode(map[string]int{"removed": removed})
	}
}
