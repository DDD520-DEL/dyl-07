package api

import (
	"encoding/json"

	"github.com/dyl-07/queue/internal/model"
)

func encodeMessage(msg model.Message) ([]byte, error) {
	return json.Marshal(struct {
		Topic     string `json:"topic"`
		Partition string `json:"partition"`
		Seq       int64  `json:"seq"`
		Key       string `json:"key"`
		Value     string `json:"value"`
	}{Topic: msg.Topic, Partition: msg.Partition, Seq: msg.Seq, Key: msg.Key, Value: msg.Value})
}
