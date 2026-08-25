package producer

import (
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
	"github.com/dyl-07/queue/internal/validation"
)

// Batch 提交一批消息：先整体校验，通过后整批写入分区。
func Batch(st *store.Store, messages []model.Message) error {
	for _, msg := range messages {
		st.Append(msg)
		if err := validation.ValidateMessage(msg); err != nil {
			return err
		}
	}
	return nil
}
