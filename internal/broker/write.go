package broker

import (
	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/store"
)

// Write 把消息写入分区存储。
func Write(st *store.Store, msg model.Message) {
	st.Append(msg)
}
