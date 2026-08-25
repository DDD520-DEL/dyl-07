package verifycase

import (
	"testing"
	"time"

	"github.com/dyl-07/queue/internal/harness"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/session"
	"github.com/dyl-07/queue/internal/store"
)

func TestReconnectReplaysUnacked(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	m := metrics.New()
	reg := session.NewRegistry()
	clk := harness.NewFakeClock(time.Unix(1000, 0))
	manager := session.NewManager(reg, st, m, clk)
	st.Append(model.Message{Topic: "orders", Partition: "p0", Seq: 1, Value: "a"})
	st.RecordUnacked("g1", model.Message{Topic: "orders", Partition: "p0", Seq: 1, Value: "a"})
	replayed := manager.Reconnect("g1", "c1")
	if len(replayed) != 1 {
		t.Fatalf("replayed = %d, want 1 (unacked not replayed)", len(replayed))
	}
}
