package audit

import "sync"

// Audit 保存最近操作记录。
type Audit struct {
	mu      sync.Mutex
	entries []string
	limit   int
}

// New 创建容量为 limit 的审计记录。
func New(limit int) *Audit {
	return &Audit{limit: limit}
}

// Record 追加一条记录。
func (a *Audit) Record(entry string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.entries = append(a.entries, entry)
	if len(a.entries) > a.limit {
		a.entries = a.entries[len(a.entries)-a.limit:]
	}
}

// Recent 返回最近的记录。
func (a *Audit) Recent() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]string, len(a.entries))
	copy(out, a.entries)
	return out
}

// Search 按关键字过滤最近记录。
func (a *Audit) Search(keyword string) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]string, 0)
	for _, entry := range a.entries {
		if keyword == "" || contains(entry, keyword) {
			out = append(out, entry)
		}
	}
	return out
}

func contains(text, sub string) bool {
	return len(sub) == 0 || indexOf(text, sub) >= 0
}

func indexOf(text, sub string) int {
	for i := 0; i+len(sub) <= len(text); i++ {
		if text[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
