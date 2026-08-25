package verifycase

import (
	"testing"

	"github.com/dyl-07/queue/internal/archive"
	"github.com/dyl-07/queue/internal/broker"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func TestArchivedPartitionNotRedelivered(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	m := metrics.New()
	st.Append(model.Message{Topic: "orders", Partition: "p0", Seq: 1, Value: "a"})
	archiver := archive.New(st)
	archiver.Archive("orders", "p0")
	delivered := broker.Deliver(st, m, "g1", "orders", "p0")
	if len(delivered) != 0 {
		t.Fatalf("archived partition delivered %d messages (redelivery)", len(delivered))
	}
}
