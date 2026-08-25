package store

import (
	"sort"
	"sync"

	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/partition"
	"github.com/dyl-07/queue/internal/sequencer"
)

// Store 持有分区消息、offset 水位、投递状态与归档标记。
type Store struct {
	router   *partition.Router
	seq      *sequencer.Guard
	mu       sync.RWMutex
	entries  map[model.PartitionRef]*partitionEntry
	offsets  map[string]model.OffsetWatermark
	unacked  map[string][]model.Message
	archived map[model.PartitionRef]bool
	groups   map[string]model.ConsumerGroup
	topics   map[string]bool
}

// New 创建 Store。
func New(router *partition.Router, seq *sequencer.Guard) *Store {
	return &Store{
		router:   router,
		seq:      seq,
		entries:  make(map[model.PartitionRef]*partitionEntry),
		offsets:  make(map[string]model.OffsetWatermark),
		unacked:  make(map[string][]model.Message),
		archived: make(map[model.PartitionRef]bool),
		groups:   make(map[string]model.ConsumerGroup),
		topics:   make(map[string]bool),
	}
}

// RegisterTopic 登记 topic。
func (s *Store) RegisterTopic(topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics[topic] = true
}

// Topics 返回全部 topic。
func (s *Store) Topics() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.topics))
	for topic := range s.topics {
		out = append(out, topic)
	}
	sort.Strings(out)
	return out
}

// MessageCount 返回消息总数。
func (s *Store) MessageCount() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var total int64
	for _, entry := range s.entries {
		total += int64(len(entry.Messages))
	}
	return total
}

// OffsetCount 返回水位记录数。
func (s *Store) OffsetCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.offsets)
}

// ArchivedCount 返回归档分区数。
func (s *Store) ArchivedCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.archived)
}

// Partitions 返回当前分区列表。
func (s *Store) Partitions() []string {
	return s.router.Partitions()
}
