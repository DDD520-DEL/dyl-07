package api

import (
	"encoding/json"
	"net/http"

	"github.com/dyl-07/queue/internal/audit"
)

// HandleAudit 返回审计记录，支持 ?q= 过滤。
func HandleAudit(a *audit.Audit) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(a.Search(r.URL.Query().Get("q")))
	}
}
