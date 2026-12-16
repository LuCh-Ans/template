package config

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

const DefaultTripEventsTopic = "trip.events.v1"

type KafkaConfig struct {
	Brokers        []string
	EventsTopic    string
	PublishTimeout time.Duration
	LoopbackHost   string
}

func (c KafkaConfig) Validate() error {
	var l loader
	if len(c.Brokers) == 0 {
		l.fail(fmt.Errorf("BROKER_BROKERS is required"))
	}
	for _, broker := range c.Brokers {
		if broker == "" {
			l.fail(fmt.Errorf("BROKER_BROKERS contains an empty address"))
			continue
		}
		l.validateGRPCAddress("BROKER_BROKERS", broker)
	}
	if c.LoopbackHost != "" && net.ParseIP(c.LoopbackHost) == nil && strings.ContainsAny(c.LoopbackHost, " /:\t\r\n[]?#@") {
		l.fail(fmt.Errorf("KAFKA_LOOPBACK_HOST must be a hostname or IP without a port"))
	}
	if !validTopic(c.EventsTopic) {
		l.fail(fmt.Errorf("TRIP_EVENTS_TOPIC must be a valid Kafka topic name"))
	}
	if c.PublishTimeout <= 0 {
		l.fail(fmt.Errorf("KAFKA_PUBLISH_TIMEOUT must be positive"))
	}
	return errors.Join(l.errs...)
}

func validTopic(topic string) bool {
	if topic == "" || len(topic) > 249 || topic == "." || topic == ".." {
		return false
	}
	for _, char := range topic {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '.' || char == '_' || char == '-' {
			continue
		}
		return false
	}
	return true
}
