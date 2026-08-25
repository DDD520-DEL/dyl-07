package store

import "github.com/dyl-07/queue/internal/model"

// ArchivePartition 标记分区已归档。
func (s *Store) ArchivePartition(topic, partition string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.archived[model.PartitionRef{Topic: topic, Partition: partition}] = true
}

// IsArchived 判断分区是否已归档。
func (s *Store) IsArchived(topic, partition string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.archived[model.PartitionRef{Topic: topic, Partition: partition}]
}
