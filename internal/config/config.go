package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Главный крнтейнер конфигурации приложения
type Config struct {
	WatchPositions  WatchPositionsConfig
	Consumer        ConsumerConfig
	HTTP            HTTPConfig
	GRPC            GRPCConfig
	DB              DBConfig
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
	IdempotencyTTL  time.Duration
	Telemetry       TelemetryConfig
	Positions       PositionsConfig
	Push            PushConfig
	Kafka           KafkaConfig
}

// Группирует все параметры HTTP сервера
type HTTPConfig struct {
	Addr              string
	ReadTimeout       time.Duration
	ReadHeaderTimeout time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

type GRPCConfig struct {
	Addr string
}

// Группирует параметрв пула соединений с бд
type DBConfig struct {
	URL             string
	MaxConns        int32
	MinConns        int32
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
	MaxConnLifetime time.Duration
}

type PositionsConfig struct {
	CheckInterval time.Duration
	StaleAfter    time.Duration
	Workers       int
	QueueSize     int
	ScanBatchSize int
}

type PushConfig struct {
	Transport      string
	HTTPURL        string
	GRPCAddr       string
	RequestTimeout time.Duration
}

const (
	PushTransportGRPC = "grpc"
	PushTransportHTTP = "http"
)

type TelemetryConfig struct {
	ServiceName    string
	ServiceVersion string
	Endpoint       string
	Protocol       string
	ExportTimeout  time.Duration
	BatchTimeout   time.Duration
}

// Главная точка входа, читает все переменные окружения
// Возвращает либо готовую конфигурацию, либо одну объединенную ошибку
func Load() (Config, error) {
	var l loader

	cfg := Config{
		WatchPositions: WatchPositionsConfig{BufferSize: int(l.positiveInteger("WATCH_POSITION_BUFFER_SIZE", "16")), SendTimeout: l.duration("WATCH_POSITION_SEND_TIMEOUT", "5s")},
		HTTP: HTTPConfig{
			Addr:              l.required("HTTP_ADDR"),
			ReadTimeout:       l.duration("HTTP_READ_TIMEOUT", "10s"),
			ReadHeaderTimeout: l.duration("HTTP_READ_HEADER_TIMEOUT", "5s"),
			WriteTimeout:      l.duration("HTTP_WRITE_TIMEOUT", "10s"),
			IdleTimeout:       l.duration("HTTP_IDLE_TIMEOUT", "60s"),
		},
		GRPC: GRPCConfig{
			Addr: l.required("GRPC_ADDR"),
		},
		DB: DBConfig{
			URL:             l.required("DATABASE_URL"),
			MaxConns:        l.integer("DATABASE_MAX_CONNS", "10"),
			MinConns:        l.integer("DATABASE_MIN_CONNS", "2"),
			ConnectTimeout:  l.duration("DATABASE_CONNECT_TIMEOUT", "5s"),
			QueryTimeout:    l.duration("DATABASE_QUERY_TIMEOUT", "3s"),
			MaxConnLifetime: l.duration("DATABASE_MAX_CONN_LIFETIME", "30m"),
		},
		Telemetry: TelemetryConfig{
			ServiceName:    l.optional("OTEL_SERVICE_NAME", "trip-service"),
			ServiceVersion: l.optional("SERVICE_VERSION", "dev"),
			Endpoint:       l.required("OTEL_EXPORTER_OTLP_ENDPOINT"),
			Protocol:       l.optional("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
			ExportTimeout:  l.milliseconds("OTEL_EXPORTER_OTLP_TIMEOUT", "2000"),
			BatchTimeout:   l.milliseconds("OTEL_BSP_SCHEDULE_DELAY", "1000"),
		},
		Positions: PositionsConfig{
			CheckInterval: l.duration("POSITION_CHECK_INTERVAL", "30s"),
			StaleAfter:    l.duration("POSITION_STALE_AFTER", "60s"),
			Workers:       int(l.positiveInteger("POSITION_WORKERS", "4")),
			QueueSize:     int(l.positiveInteger("POSITION_QUEUE_SIZE", "100")),
			ScanBatchSize: int(l.positiveInteger("POSITION_SCAN_BATCH_SIZE", "100")),
		},
		Push: PushConfig{
			Transport:      l.optional("PUSH_TRANSPORT", PushTransportGRPC),
			HTTPURL:        l.optional("PUSH_HTTP_URL", ""),
			GRPCAddr:       l.optional("PUSH_GRPC_ADDR", ""),
			RequestTimeout: l.duration("PUSH_REQUEST_TIMEOUT", "1s"),
		},
		ShutdownTimeout: l.duration("SHUTDOWN_TIMEOUT", "10s"),
		IdempotencyTTL:  l.duration("IDEMPOTENCY_KEY_TTL", "24h"),
		Consumer: ConsumerConfig{
			CommandsTopic:     l.optional("TRIP_COMMANDS_TOPIC", "trip.commands.v1"),
			DLQTopic:          l.optional("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq"),
			Group:             l.optional("CONSUMER_GROUP", "trip-service"),
			Workers:           int(l.positiveInteger("CONSUMER_WORKERS", "4")),
			BatchSize:         int(l.positiveInteger("CONSUMER_BATCH_SIZE", "128")),
			ProcessingTimeout: l.duration("CONSUMER_PROCESSING_TIMEOUT", "5s"),
			CommitTimeout:     l.duration("CONSUMER_COMMIT_TIMEOUT", "2s"),
			LagInterval:       l.duration("CONSUMER_LAG_INTERVAL", "1s"),
		},
		Kafka: KafkaConfig{
			EventsTopic:    l.optional("TRIP_EVENTS_TOPIC", DefaultTripEventsTopic),
			LoopbackHost:   l.optional("KAFKA_LOOPBACK_HOST", ""),
			PublishTimeout: l.duration("KAFKA_PUBLISH_TIMEOUT", "2s"),
		},
	}
	if brokers := l.optional("BROKER_BROKERS", ""); brokers != "" {
		for _, broker := range strings.Split(brokers, ",") {
			cfg.Kafka.Brokers = append(cfg.Kafka.Brokers, strings.TrimSpace(broker))
		}
	}
	if err := cfg.Consumer.Validate(); err != nil {
		l.fail(err)
	}
	if err := cfg.Kafka.Validate(); err != nil {
		l.fail(err)
	}

	if err := cfg.LogLevel.UnmarshalText([]byte(l.optional("LOG_LEVEL", "info"))); err != nil {
		l.fail(fmt.Errorf("LOG_LEVEL: %w", err))
	}

	if cfg.DB.MaxConns <= 0 {
		l.fail(fmt.Errorf("DATABASE_MAX_CONNS must be > 0, got %d", cfg.DB.MaxConns))
	}
	if cfg.DB.MinConns < 0 || cfg.DB.MinConns > cfg.DB.MaxConns {
		l.fail(fmt.Errorf("DATABASE_MIN_CONNS must be in [0, DATABASE_MAX_CONNS], got %d", cfg.DB.MinConns))
	}

	if cfg.Telemetry.Protocol != "http/protobuf" {
		l.fail(fmt.Errorf("OTEL_EXPORTER_OTLP_PROTOCOL must be http/protobuf, got %q", cfg.Telemetry.Protocol))
	}
	l.validateHTTPURL("OTEL_EXPORTER_OTLP_ENDPOINT", cfg.Telemetry.Endpoint)
	switch cfg.Push.Transport {
	case PushTransportHTTP:
		cfg.Push.HTTPURL = l.required("PUSH_HTTP_URL")
		l.validateHTTPURL("PUSH_HTTP_URL", cfg.Push.HTTPURL)
	case PushTransportGRPC:
		cfg.Push.GRPCAddr = l.required("PUSH_GRPC_ADDR")
		l.validateGRPCAddress("PUSH_GRPC_ADDR", cfg.Push.GRPCAddr)
	default:
		l.fail(fmt.Errorf("PUSH_TRANSPORT must be grpc or http, got %q", cfg.Push.Transport))
	}

	if len(l.errs) > 0 {
		return Config{}, fmt.Errorf("invalid config: %w", errors.Join(l.errs...))
	}
	return cfg, nil
}

func (l *loader) validateGRPCAddress(key, address string) {
	if address == "" {
		return
	}
	host, port, err := net.SplitHostPort(address)
	number, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || host == "" || strings.ContainsAny(host, " \t\r\n") || number < 1 || number > 65535 {
		l.fail(fmt.Errorf("%s must be host:port with a port in [1, 65535]", key))
	}
}

// Хранит все ошибки, которые произошли при чтении переменных окружения
type loader struct{ errs []error }

// Добавляет ошибку в список
func (l *loader) fail(err error) { l.errs = append(l.errs, err) }

// Читает обязательную переменную окружения
func (l *loader) required(key string) string {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		l.fail(fmt.Errorf("%s is required", key))
	}
	return v
}

// Читает необязательную переменную окружения
func (l *loader) optional(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

// Читает строку с временем и проверяет значение
func (l *loader) duration(key, def string) time.Duration {
	raw := l.optional(key, def)
	d, err := time.ParseDuration(raw)
	if err != nil {
		l.fail(fmt.Errorf("%s: invalid duration %q: %w", key, raw, err))
		return 0
	}
	if d <= 0 {
		l.fail(fmt.Errorf("%s must be positive, got %s", key, d))
	}
	return d
}

// Читает строку как число
func (l *loader) integer(key, def string) int32 {
	raw := l.optional(key, def)
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		l.fail(fmt.Errorf("%s: invalid integer %q: %w", key, raw, err))
		return 0
	}
	return int32(n)
}

// Стандартные переменные OpenTelemetry задают время в миллисекундах.
func (l *loader) milliseconds(key, def string) time.Duration {
	return time.Duration(l.positiveInteger(key, def)) * time.Millisecond
}

func (l *loader) positiveInteger(key, def string) int32 {
	n := l.integer(key, def)
	if n <= 0 {
		l.fail(fmt.Errorf("%s must be positive, got %d", key, n))
	}
	return n
}

func (l *loader) validateHTTPURL(key, raw string) {
	if raw == "" {
		return // required already reported the missing value.
	}
	endpoint, err := url.Parse(raw)
	if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		l.fail(fmt.Errorf("%s must be an absolute HTTP or HTTPS URL", key))
	}
}

type WatchPositionsConfig struct {
	BufferSize  int
	SendTimeout time.Duration
}
