package config

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type ConsumerConfig struct {
	CommandsTopic     string
	DLQTopic          string
	Group             string
	Workers           int
	BatchSize         int
	ProcessingTimeout time.Duration
	CommitTimeout     time.Duration
	LagInterval       time.Duration
}

func (c ConsumerConfig) Validate() error {
	var errs []error
	if !validTopic(c.CommandsTopic) {
		errs = append(errs, fmt.Errorf("TRIP_COMMANDS_TOPIC must be a valid topic"))
	}
	if !validTopic(c.DLQTopic) || c.DLQTopic == c.CommandsTopic {
		errs = append(errs, fmt.Errorf("TRIP_COMMANDS_DLQ_TOPIC must be valid and different from the commands topic"))
	}
	if strings.TrimSpace(c.Group) == "" {
		errs = append(errs, fmt.Errorf("CONSUMER_GROUP is required"))
	}
	if c.Workers < 1 || c.BatchSize < 1 {
		errs = append(errs, fmt.Errorf("CONSUMER_WORKERS and CONSUMER_BATCH_SIZE must be positive"))
	}
	if c.ProcessingTimeout <= 0 || c.CommitTimeout <= 0 || c.LagInterval <= 0 {
		errs = append(errs, fmt.Errorf("CONSUMER_PROCESSING_TIMEOUT, CONSUMER_COMMIT_TIMEOUT and CONSUMER_LAG_INTERVAL must be positive"))
	}
	return errors.Join(errs...)
}
