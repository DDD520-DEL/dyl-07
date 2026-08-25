package verifycase

import (
	"fmt"
	"sync"
	"testing"

	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/registry"
)

func TestBrokerRegistryConcurrentSafe(t *testing.T) {
	reg := registry.New()
	const writers = 8
	const perWriter = 50
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				id := fmt.Sprintf("node-%d", j%5)
				reg.Register(model.BrokerNode{ID: id, Addr: "a", LastSeen: int64(n)})
				reg.PruneStale(1000000, 100)
			}
		}(i)
	}
	wg.Wait()
	if got := reg.Count(); got != 5 {
		t.Fatalf("nodes = %d, want 5 (lost registrations)", got)
	}
}
