package verifycase

import (
	"testing"

	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func TestPartitionSeqMonotonic(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	guard := sequencer.New()
	st.AppendWithGuard(guard, model.Message{Topic: "orders", Partition: "p0", Seq: 5, Value: "five"})
	st.AppendWithGuard(guard, model.Message{Topic: "orders", Partition: "p0", Seq: 3, Value: "three"})
	messages := st.ReadPartition("orders", "p0")
	if len(messages) != 1 || messages[0].Value != "five" {
		t.Fatalf("late message overwrote newer: %v", messages)
	}
}
