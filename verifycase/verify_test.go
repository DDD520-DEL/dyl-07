package verifycase

import (
	"testing"

	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/producer"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func TestBatchProduceAllOrNothing(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	messages := []model.Message{
		{Topic: "orders", Partition: "p0", Seq: 1, Value: "a"},
		{Topic: "", Partition: "p0", Seq: 2, Value: "b"},
	}
	if err := producer.Batch(st, messages); err == nil {
		t.Fatal("expected batch validation error")
	}
	if got := st.MessageCount(); got != 0 {
		t.Fatalf("partial batch write detected: %d messages stored", got)
	}
}
