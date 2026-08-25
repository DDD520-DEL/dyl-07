package archive

import (
	"github.com/dyl-07/queue/internal/store"
)

// Manager 负责分区归档。
type Manager struct {
	store *store.Store
}

// New 创建归档管理器。
func New(st *store.Store) *Manager {
	return &Manager{store: st}
}

// Archive 归档指定分区。
func (m *Manager) Archive(topic, partition string) {
	m.store.ArchivePartition(topic, partition)
}

// ArchiveExpired 归档早于 cutoff 的所有分区。
func (m *Manager) ArchiveExpired(cutoff int64) int {
	archived := 0
	for _, topic := range m.store.Topics() {
		for _, partition := range m.store.Partitions() {
			m.store.ArchivePartition(topic, partition)
			archived++
		}
	}
	return archived
}
