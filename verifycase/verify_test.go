package verifycase

import (
	"testing"

	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func TestMissingPartitionNoPanic(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	reader := store.NewPartitionReader(st)
	if _, err := reader.Read("orders", "ghost"); err == nil {
		t.Fatal("expected error for missing partition")
	}
}
