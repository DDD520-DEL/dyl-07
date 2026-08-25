package validation

import (
	"errors"

	"github.com/dyl-07/queue/internal/model"
	"github.com/dyl-07/queue/internal/policy"
)

// ValidateMessage 校验单条消息。
func ValidateMessage(msg model.Message) error {
	if err := policy.ValidateName(msg.Topic); err != nil {
		return err
	}
	if err := policy.ValidateName(msg.Partition); err != nil {
		return err
	}
	if msg.Seq < 0 {
		return errors.New("sequence must be non-negative")
	}
	if len(msg.Value) > 1024*1024 {
		return errors.New("message too large")
	}
	return nil
}

// ValidateBatch 校验整批消息。
func ValidateBatch(messages []model.Message) error {
	if len(messages) == 0 {
		return errors.New("empty batch")
	}
	if len(messages) > policy.MaxBatchSize {
		return errors.New("batch too large")
	}
	for _, msg := range messages {
		if err := ValidateMessage(msg); err != nil {
			return err
		}
	}
	return nil
}
