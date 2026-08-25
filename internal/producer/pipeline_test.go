package producer

import (
	"strings"
	"testing"

	"github.com/dyl-07/queue/internal/clock"
	"github.com/dyl-07/queue/internal/dlq"
	"github.com/dyl-07/queue/internal/idgen"
	"github.com/dyl-07/queue/internal/metrics"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
	"github.com/dyl-07/queue/internal/store"
)

func newTestPipeline() (*Pipeline, *metrics.Metrics, *dlq.DeadLetterQueue) {
	clk := clock.SystemClock{}
	m := metrics.New()
	gen := idgen.New()
	router := partition.New([]string{"p0"})
	guard := sequencer.New()
	st := store.New(router, guard)
	queue := dlq.New(gen, m, clk)
	return NewPipeline(st, guard, queue, m), m, queue
}

func TestHandleRaw_BadFieldTypeGoesToDLQ(t *testing.T) {
	p, m, queue := newTestPipeline()

	// seq 字段类型错误：字符串而非数字。这就是事故现场。
	bad := []byte(`{"topic":"orders","partition":"p0","seq":"abc","key":"k","value":"v"}`)
	_, err := p.HandleRaw(bad)

	if err == nil {
		t.Fatal("字段类型错误应返回 error，实际为 nil（消息会被静默丢弃）")
	}
	if got := queue.Count(); got != 1 {
		t.Fatalf("死信队列应有 1 条记录，实际 %d", got)
	}
	if got := m.Produced.Load(); got != 0 {
		t.Fatalf("不应计入 Produced，实际 %d", got)
	}
	if got := m.Rejected.Load(); got != 1 {
		t.Fatalf("应计入 Rejected，实际 %d", got)
	}
	dl := queue.List()[0]
	if dl.Topic != "orders" {
		t.Errorf("死信 topic 应尽力取为 orders，实际 %q", dl.Topic)
	}
	if !strings.Contains(dl.Reason, "decode") {
		t.Errorf("死信原因应说明解码失败，实际 %q", dl.Reason)
	}
	if dl.Raw != string(bad) {
		t.Errorf("死信应保留原始报文")
	}
}

func TestHandleRaw_ValidationFailureGoesToDLQ(t *testing.T) {
	p, _, queue := newTestPipeline()

	// 能解码但 topic 含非法字符（不匹配 nameRE），校验失败，也应进死信而非消失。
	bad := []byte(`{"topic":"orders!","partition":"p0","seq":1,"key":"k","value":"v"}`)
	_, err := p.HandleRaw(bad)

	if err == nil {
		t.Fatal("校验失败应返回 error，实际为 nil")
	}
	if got := queue.Count(); got != 1 {
		t.Fatalf("死信队列应有 1 条记录，实际 %d", got)
	}
	if !strings.Contains(queue.List()[0].Reason, "validation") {
		t.Errorf("死信原因应说明校验失败，实际 %q", queue.List()[0].Reason)
	}
}

func TestHandleRaw_ValidMessageProduced(t *testing.T) {
	p, m, queue := newTestPipeline()

	good := []byte(`{"topic":"orders","partition":"p0","seq":1,"key":"k","value":"v"}`)
	msg, err := p.HandleRaw(good)
	if err != nil {
		t.Fatalf("合法消息不应返回错误：%v", err)
	}
	if msg.Topic != "orders" {
		t.Errorf("返回消息 topic 不正确：%q", msg.Topic)
	}
	if got := m.Produced.Load(); got != 1 {
		t.Fatalf("应计入 Produced=1，实际 %d", got)
	}
	if got := queue.Count(); got != 0 {
		t.Fatalf("合法消息不应进死信，实际 %d", got)
	}
}

func TestHandleRaw_DuplicateSeqIsIdempotentNotDead(t *testing.T) {
	p, m, queue := newTestPipeline()

	good := []byte(`{"topic":"orders","partition":"p0","seq":1,"key":"k","value":"v"}`)
	if _, err := p.HandleRaw(good); err != nil {
		t.Fatalf("首次发布失败：%v", err)
	}
	// 重复序列号：守卫去重，不应进死信，也不应视为错误。
	if _, err := p.HandleRaw(good); err != nil {
		t.Fatalf("重复序列号应幂等成功（返回 nil），实际错误：%v", err)
	}
	if got := queue.Count(); got != 0 {
		t.Fatalf("重复去重不应进死信，实际 %d", got)
	}
	if got := m.Produced.Load(); got != 1 {
		t.Fatalf("只应计入一次 Produced=1，实际 %d", got)
	}
}
