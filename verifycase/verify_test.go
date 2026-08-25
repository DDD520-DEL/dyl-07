package verifycase

import (
	"testing"
	"time"

	"github.com/dyl-07/queue/internal/group"
	"github.com/dyl-07/queue/internal/harness"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/session"
)

func TestGroupDeleteDrainsSession(t *testing.T) {
	reg := session.NewRegistry()
	clk := harness.NewFakeClock(time.Unix(1000, 0))
	manager := group.NewManager(reg, clk)
	manager.Create("g1", []string{"orders"})
	reg.Register(model.Session{Group: "g1", Client: "c1", LastSeen: 1000})
	manager.Delete("g1")
	if got := reg.Count(); got != 0 {
		t.Fatalf("sessions after group delete = %d, want 0 (leak)", got)
	}
}
