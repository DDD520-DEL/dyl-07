package partition

import "sort"

// Stat 是单个分区的统计。
type Stat struct {
	Name   string `json:"name"`
	Owner  string `json:"owner"`
}

// Stats 返回分区与归属统计。
func (r *Router) Stats() []Stat {
	assign := r.Assignments()
	names := make([]string, 0, len(assign))
	for name := range assign {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]Stat, 0, len(names))
	for _, name := range names {
		out = append(out, Stat{Name: name, Owner: assign[name]})
	}
	return out
}
