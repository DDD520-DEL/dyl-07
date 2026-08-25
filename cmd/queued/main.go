package main

import (
	"log"
	"net/http"
	"os"
	"time"

	"github.com/dyl-07/queue/internal/api"
	"github.com/dyl-07/queue/internal/archive"
	"github.com/dyl-07/queue/internal/audit"
	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/config"
	"github.com/dyl-07/queue/internal/consumer"
	"github.com/dyl-07/queue/internal/dlq"
	"github.com/dyl-07/queue/internal/group"
	"github.com/dyl-07/queue/internal/idgen"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/producer"
	"github.com/dyl-07/queue/internal/registry"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/session"
	"github.com/dyl-07/queue/internal/store"
)

func main() {
	cfg := config.Load()
	clk := clock.SystemClock{}
	m := metrics.New()
	auditLog := audit.New(1000)
	gen := idgen.New()
	router := partition.New([]string{"p0", "p1", "p2"})
	guard := sequencer.New()
	st := store.New(router, guard)
	queue := dlq.New(gen, m, clk)
	pipeline := producer.NewPipeline(st, guard, queue, m)
	committer := consumer.NewCommitter(st)
	poller := consumer.NewPoller(st, m)
	consumerRouter := consumer.NewRouter()
	consumerRouter.Refresh(router)
	sessions := session.NewRegistry()
	sessionManager := session.NewManager(sessions, st, m, clk)
	groups := group.NewManager(sessions, clk)
	archiver := archive.New(st)
	nodes := registry.New()
	for i := 0; i < cfg.Nodes; i++ {
		nodes.Register(registryNode("node-" + string(rune('a'+i)), clk))
	}

	go func() {
		for {
			now := clk.Now()
			nodes.PruneStale(now, cfg.PruneTTL)
			sessionManager.PruneStale(cfg.PruneTTL)
			archiver.ArchiveExpired(now - cfg.RetentionHours*3600)
			time.Sleep(30 * time.Second)
		}
	}()

	server := api.NewServer(st, router, pipeline, m, groups, sessionManager, poller, archiver, nodes, clk)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /produce", server.HandleProduce)
	mux.HandleFunc("POST /produce/batch", api.HandleBatchProduce(st))
	mux.HandleFunc("GET /consume", server.HandleConsume)
	mux.HandleFunc("POST /offset", server.HandleCommitOffset(committer))
	mux.HandleFunc("POST /group", server.HandleGroup)
	mux.HandleFunc("DELETE /group", server.HandleGroupDelete)
	mux.HandleFunc("POST /rebalance", server.HandleRebalance(consumerRouter))
	mux.HandleFunc("POST /archive", server.HandleArchive)
	mux.HandleFunc("POST /heartbeat", server.HandleHeartbeat)
	mux.HandleFunc("GET /query", api.HandleQuery(store.NewPartitionReader(st), st))
	mux.HandleFunc("GET /status", api.HandleStatus(st, m, groups, sessions, nodes, queue))
	mux.HandleFunc("GET /audit", api.HandleAudit(auditLog))
	mux.HandleFunc("GET /snapshot", api.HandleSnapshot(st))
	mux.HandleFunc("GET /partitions", api.HandlePartitions(router))
	mux.HandleFunc("DELETE /topic", api.HandlePurgeTopic(st))
	mux.HandleFunc("GET /topics", api.HandleTopics(st, router))
	mux.HandleFunc("GET /groups", api.HandleGroups(groups))
	mux.HandleFunc("GET /deadletters", api.HandleDeadLetters(queue))
	mux.HandleFunc("POST /produce/ndjson", api.HandleProduceNDJSON(pipeline))
	handler := api.LogRequests(auditLog, mux)

	if snapshotPath := os.Getenv("QUEUE_SNAPSHOT"); snapshotPath != "" {
		if data, err := os.ReadFile(snapshotPath); err == nil {
			if err := st.Restore(data); err != nil {
				log.Printf("snapshot restore failed: %v", err)
			}
		}
	}
	log.Printf("queue listening on %s", cfg.Addr)
	if err := http.ListenAndServe(cfg.Addr, handler); err != nil {
		log.Fatal(err)
	}
}

func registryNode(id string, clk clock.Clock) model.BrokerNode {
	return model.BrokerNode{ID: id, Addr: "127.0.0.1:9090", LastSeen: clk.Now()}
}
