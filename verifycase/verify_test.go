package verifycase

import (
	"testing"
	"time"

	"github.com/dyl-07/queue/internal/dlq"
	"github.com/dyl-07/queue/internal/harness"
	"github.com/dyl-07/queue/internal/idgen"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/producer"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func TestMalformedMessageNotSilentlyDropped(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	m := metrics.New()
	queue := dlq.New(idgen.New(), m, harness.NewFakeClock(time.Unix(1000, 0)))
	pipeline := producer.NewPipeline(st, sequencer.New(), queue, m)
	raw := []byte(`{"topic":"orders","partition":"p0","seq":1,"value":123}`)
	if _, err := pipeline.HandleRaw(raw); err == nil {
		t.Fatal("expected decode error for malformed message")
	}
	if got := queue.Count(); got != 1 {
		t.Fatalf("dead letters = %d, want 1 (message silently dropped)", got)
	}
}
