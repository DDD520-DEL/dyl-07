package verifycase

import (
	"testing"

	"github.com/dyl-07/queue/internal/api"
	"github.com/dyl-07/queue/internal/consumer"
	"github.com/dyl-07/queue/internal/partition"
)

func TestRebalanceRoutesConsumer(t *testing.T) {
	router := partition.New([]string{"p0", "p1"})
	consumerRouter := consumer.NewRouter()
	consumerRouter.Refresh(router)
	if err := api.RebalanceConsumer(router, consumerRouter, []string{"p0", "p1", "p2"}); err != nil {
		t.Fatal(err)
	}
	assign := consumerRouter.Assignments()
	if _, ok := assign["p2"]; !ok {
		t.Fatalf("consumer route missing p2 after rebalance: %v", assign)
	}
}
