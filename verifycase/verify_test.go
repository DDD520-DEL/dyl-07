package verifycase

import (
	"sync"
	"testing"

	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func TestGroupOffsetCommitNoRegression(t *testing.T) {
	router := partition.New([]string{"p0"})
	st := store.New(router, sequencer.New())
	const writers = 8
	const perWriter = 50
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(n int64) {
			defer wg.Done()
			for j := int64(0); j < perWriter; j++ {
				st.CommitOffset("g1", "t1", "p0", n*perWriter+j)
			}
		}(int64(i))
	}
	wg.Wait()
	if got := st.ReadOffset("g1", "t1", "p0"); got != writers*perWriter-1 {
		t.Fatalf("offset = %d, want %d (progress regressed)", got, writers*perWriter-1)
	}
}
