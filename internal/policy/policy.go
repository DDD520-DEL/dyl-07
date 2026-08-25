package policy

import (
	"errors"
	"regexp"
)

var nameRE = regexp.MustCompile(`^[a-zA-Z0-9_.\-]{1,128}$`)

// MaxBatchSize 单批最大消息数量。
const MaxBatchSize = 5000

// ValidateName 校验 topic/分组等名称。
func ValidateName(name string) error {
	if !nameRE.MatchString(name) {
		return errors.New("invalid name")
	}
	return nil
}

// ValidateShards 校验分区名列表合法。
func ValidateShards(shards []string) error {
	if len(shards) == 0 {
		return errors.New("at least one partition required")
	}
	seen := make(map[string]bool, len(shards))
	for _, shard := range shards {
		if shard == "" {
			return errors.New("partition name must not be empty")
		}
		if seen[shard] {
			return errors.New("duplicate partition name")
		}
		seen[shard] = true
	}
	return nil
}
