package store

import (
	"sort"

	"github.com/dyl-07/queue/internal/model"
)

func offsetKey(group, topic, partition string) string {
	return group + "/" + topic + "/" + partition
}

// CommitOffset 提交消费进度，只允许单调前进。
func (s *Store) CommitOffset(group, topic, partition string, offset int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := offsetKey(group, topic, partition)
	cur := s.offsets[key].Offset
	if offset <= cur {
		return
	}
	s.offsets[key] = model.OffsetWatermark{Group: group, Topic: topic, Partition: partition, Offset: offset}
}

// ReadOffset 返回消费组某分区水位。
func (s *Store) ReadOffset(group, topic, partition string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.offsets[offsetKey(group, topic, partition)].Offset
}

// Unacked 返回消费者未确认消息。
func (s *Store) Unacked(group string) []model.Message {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]model.Message(nil), s.unacked[group]...)
}

// RecordUnacked 记录投递但未确认的消息。
func (s *Store) RecordUnacked(group string, msg model.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unacked[group] = append(s.unacked[group], msg)
}

// ReplayUnacked 重放未确认消息并清空。
func (s *Store) ReplayUnacked(group string) []model.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	messages := s.unacked[group]
	delete(s.unacked, group)
	return messages
}

// Watermarks 返回全部水位。
func (s *Store) Watermarks() []model.OffsetWatermark {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]model.OffsetWatermark, 0, len(s.offsets))
	for _, w := range s.offsets {
		out = append(out, w)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Offset < out[j].Offset })
	return out
}
