package kafka

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/LuCh-Ans/template/internal/config"
)

type Producer struct {
	client    producerClient
	timeout   time.Duration
	closeOnce sync.Once
	closeErr  error
}

func NewProducer(cfg config.KafkaConfig) (*Producer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid Kafka config: %w", err)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("trip-service"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Bound ambiguous in-flight deliveries too; Lab 4 accepts the loss window.
		kgo.AllowIdempotentProduceCancellation(),
		kgo.Dialer(func(ctx context.Context, network, address string) (net.Conn, error) {
			dialer := net.Dialer{Timeout: cfg.PublishTimeout}
			return dialer.DialContext(ctx, network, brokerAddress(address, cfg.LoopbackHost))
		}),
		kgo.RecordDeliveryTimeout(max(time.Second, cfg.PublishTimeout)),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client, timeout: cfg.PublishTimeout}, nil
}

func (p *Producer) Publish(ctx context.Context, message Message) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	record := &kgo.Record{Topic: message.Topic, Key: message.Key, Value: message.Value}
	for _, header := range message.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: header.Key, Value: header.Value})
	}
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish Kafka record: %w", err)
	}
	return nil
}

func (p *Producer) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		if err := p.client.Flush(ctx); err != nil {
			p.closeErr = fmt.Errorf("flush Kafka producer: %w", err)
		}
		p.client.Close()
	})
	return p.closeErr
}

// Metadata may advertise localhost even when bootstrap uses host.docker.internal.
func brokerAddress(address, loopbackHost string) string {
	if loopbackHost == "" {
		return address
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return address
	}
	ip := net.ParseIP(host)
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") || ip != nil && ip.IsLoopback() {
		return net.JoinHostPort(loopbackHost, port)
	}
	return address
}
