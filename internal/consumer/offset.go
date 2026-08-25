package consumer

import (
	"github.com/dyl-07/queue/internal/store"
)

// Committer 提交消费组分区水位。
type Committer struct {
	store *store.Store
}

// NewCommitter 创建提交器。
func NewCommitter(st *store.Store) *Committer {
	return &Committer{store: st}
}

// Commit 提交分区水位。
func (c *Committer) Commit(group, topic, partition string, offset int64) {
	c.store.CommitOffset(group, topic, partition, offset)
}
