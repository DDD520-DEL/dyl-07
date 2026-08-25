package store

// Stats 汇总存储规模。
type Stats struct {
	Topics  int `json:"topics"`
	Messages int `json:"messages"`
	Offsets int `json:"offsets"`
	Archived int `json:"archived"`
}

// Stats 返回存储规模统计。
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	messageCount := 0
	for _, entry := range s.entries {
		messageCount += len(entry.Messages)
	}
	return Stats{
		Topics:   len(s.topics),
		Messages: messageCount,
		Offsets:  len(s.offsets),
		Archived: len(s.archived),
	}
}

// PurgeTopic 删除 topic 全部消息与水位。
func (s *Store) PurgeTopic(topic string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for ref, entry := range s.entries {
		if ref.Topic == topic {
			removed += len(entry.Messages)
			delete(s.entries, ref)
			delete(s.archived, ref)
		}
	}
	delete(s.topics, topic)
	return removed
}
