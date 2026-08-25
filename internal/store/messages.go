package store

import (
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/sequencer"
)

type partitionEntry struct {
	Messages []model.Message
}

// Append 追加消息到分区，不做序列号守卫。
func (s *Store) Append(msg model.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ref := model.PartitionRef{Topic: msg.Topic, Partition: msg.Partition}
	entry := s.entries[ref]
	if entry == nil {
		entry = &partitionEntry{}
		s.entries[ref] = entry
	}
	entry.Messages = append(entry.Messages, msg)
}

// AppendWithGuard 追加前先做分区序列号守卫。
func (s *Store) AppendWithGuard(guard *sequencer.Guard, msg model.Message) bool {
	if !guard.Accept(msg.Partition, msg.Seq) {
		return false
	}
	s.Append(msg)
	return true
}

// ReadPartition 返回分区消息列表。
func (s *Store) ReadPartition(topic, partition string) []model.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry := s.entries[model.PartitionRef{Topic: topic, Partition: partition}]
	if entry == nil {
		return nil
	}
	out := make([]model.Message, len(entry.Messages))
	copy(out, entry.Messages)
	return out
}

// MessagesAfter 返回分区中序列号大于 fromSeq 的消息。
func (s *Store) MessagesAfter(topic, partition string, fromSeq int64) []model.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry := s.entries[model.PartitionRef{Topic: topic, Partition: partition}]
	if entry == nil {
		return nil
	}
	out := make([]model.Message, 0, len(entry.Messages))
	for _, msg := range entry.Messages {
		if msg.Seq > fromSeq {
			out = append(out, msg)
		}
	}
	return out
}
