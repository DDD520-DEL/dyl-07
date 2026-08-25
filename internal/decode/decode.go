package decode

import (
	"encoding/json"
	"errors"

	"github.com/dyl-07/queue/internal/model"
)

type wireMessage struct {
	Topic     string `json:"topic"`
	Partition string `json:"partition"`
	Seq       int64  `json:"seq"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

// Decode 解析一条消息；字段类型异常时返回错误。
func Decode(raw []byte) (model.Message, error) {
	var wm wireMessage
	if err := json.Unmarshal(raw, &wm); err != nil {
		return model.Message{}, err
	}
	if wm.Topic == "" || wm.Partition == "" {
		return model.Message{}, errors.New("topic and partition required")
	}
	return model.Message{
		Topic:     wm.Topic,
		Partition: wm.Partition,
		Seq:       wm.Seq,
		Key:       wm.Key,
		Value:     wm.Value,
	}, nil
}

// DecodeLines 解析 NDJSON 格式的多条消息。
func DecodeLines(data []byte) ([]model.Message, error) {
	lines := splitLines(data)
	messages := make([]model.Message, 0, len(lines))
	for _, line := range lines {
		trimmed := trimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		msg, err := Decode(trimmed)
		if err != nil {
			return nil, err
		}
		messages = append(messages, msg)
	}
	return messages, nil
}

func splitLines(data []byte) [][]byte {
	out := make([][]byte, 0)
	start := 0
	for i, b := range data {
		if b == '\n' {
			out = append(out, data[start:i])
			start = i + 1
		}
	}
	if start < len(data) {
		out = append(out, data[start:])
	}
	return out
}

func trimSpace(line []byte) []byte {
	start, end := 0, len(line)
	for start < end && (line[start] == ' ' || line[start] == '\t' || line[start] == '\r') {
		start++
	}
	for end > start && (line[end-1] == ' ' || line[end-1] == '\t' || line[end-1] == '\r') {
		end--
	}
	return line[start:end]
}
