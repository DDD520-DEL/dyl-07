package broker

import (
	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/registry"
)

// Heartbeat 刷新 broker 节点心跳。
func Heartbeat(reg *registry.Registry, id, addr string, clk clock.Clock) {
	reg.Register(model.BrokerNode{ID: id, Addr: addr, LastSeen: clk.Now()})
}
