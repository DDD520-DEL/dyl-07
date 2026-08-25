package store

import (
	"encoding/json"

	"github.com/dyl-07/queue/internal/model"
)

type snapshot struct {
	Topics   map[string]bool                  `json:"topics"`
	Messages map[string][]model.Message       `json:"messages"`
	Offsets  map[string]model.OffsetWatermark `json:"offsets"`
	Archived []model.PartitionRef             `json:"archived"`
}

// Snapshot 导出存储状态。
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := snapshot{
		Topics:   make(map[string]bool, len(s.topics)),
		Messages: make(map[string][]model.Message, len(s.entries)),
		Offsets:  make(map[string]model.OffsetWatermark, len(s.offsets)),
	}
	for topic := range s.topics {
		snap.Topics[topic] = true
	}
	for ref, entry := range s.entries {
		snap.Messages[ref.Topic+"/"+ref.Partition] = entry.Messages
	}
	for key, watermark := range s.offsets {
		snap.Offsets[key] = watermark
	}
	for ref := range s.archived {
		snap.Archived = append(snap.Archived, ref)
	}
	return json.Marshal(snap)
}

// Restore 恢复存储状态。
func (s *Store) Restore(data []byte) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.topics = snap.Topics
	s.entries = make(map[model.PartitionRef]*partitionEntry, len(snap.Messages))
	for key, messages := range snap.Messages {
		parts := splitKey(key)
		s.entries[model.PartitionRef{Topic: parts[0], Partition: parts[1]}] = &partitionEntry{Messages: messages}
	}
	s.offsets = snap.Offsets
	for _, ref := range snap.Archived {
		s.archived[ref] = true
	}
	return nil
}

func splitKey(key string) [2]string {
	for i := 0; i < len(key); i++ {
		if key[i] == '/' {
			return [2]string{key[:i], key[i+1:]}
		}
	}
	return [2]string{key, ""}
}
