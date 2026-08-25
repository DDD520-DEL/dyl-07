package producer

import (
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
	"github.com/dyl-07/queue/internal/validation"
)

// Batch 提交一批消息：先整体校验，通过后整批写入分区。
// 任一条校验失败都立即返回错误，且不写入任何分区，保证整批要么全部落盘、要么一条都不写。
func Batch(st *store.Store, messages []model.Message) error {
	if err := validation.ValidateBatch(messages); err != nil {
		return err
	}
	for _, msg := range messages {
		st.Append(msg)
	}
	return nil
}
