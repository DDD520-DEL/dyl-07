package store

import (
	"errors"

	"github.com/dyl-07/queue/internal/model"
)

// PartitionReader 读取分区元数据与消息。
type PartitionReader struct {
	store *Store
}

// NewPartitionReader 创建分区读取器。
func NewPartitionReader(st *Store) *PartitionReader {
	return &PartitionReader{store: st}
}

// Read 返回分区消息；分区不存在时返回错误。
func (r *PartitionReader) Read(topic, partition string) ([]model.Message, error) {
	ref := model.PartitionRef{Topic: topic, Partition: partition}
	r.store.mu.RLock()
	entry := r.store.entries[ref]
	r.store.mu.RUnlock()
	if entry == nil {
		return nil, errors.New("partition not found")
	}
	out := make([]model.Message, len(entry.Messages))
	copy(out, entry.Messages)
	return out, nil
}

// Exists 判断分区是否存在。
func (r *PartitionReader) Exists(topic, partition string) bool {
	r.store.mu.RLock()
	defer r.store.mu.RUnlock()
	_, exists := r.store.entries[model.PartitionRef{Topic: topic, Partition: partition}]
	return exists
}
