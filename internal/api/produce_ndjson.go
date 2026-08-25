package api

import (
	"io"
	"net/http"

	"github.com/dyl-07/queue/internal/decode"
	"github.com/dyl-07/queue/internal/producer"
)

// HandleProduceNDJSON 按 NDJSON 批量发布消息。
func HandleProduceNDJSON(pipeline *producer.Pipeline) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 8*1024*1024))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		messages, err := decode.DecodeLines(raw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, msg := range messages {
			encoded, _ := encodeMessage(msg)
			if _, err := pipeline.HandleRaw(encoded); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		w.WriteHeader(http.StatusAccepted)
	}
}
