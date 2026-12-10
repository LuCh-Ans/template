package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	domain "github.com/LuCh-Ans/template/internal/domain/trip"
	"github.com/LuCh-Ans/template/internal/infra/kafka"
	"github.com/LuCh-Ans/template/internal/usecase/trip/create"
)

const (
	testDLQ        = "trip.commands.v1.dlq"
	unavailableDLQ = "dlq_unavailable"
)

const (
	caseOk              = "ok"
	caseDuplicate       = "duplicate"
	caseInvalidJson     = "invalid_json"
	caseInvalidKey      = "invalid_key"
	caseProcessingError = "processing_error"
	casePanic           = "panic"
	caseTimeout         = "timeout"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func validCommand(t *testing.T) kafka.Record {
	t.Helper()
	driver := uuid.NewString()
	body, err := json.Marshal(map[string]any{"command_id": uuid.NewString(), "user_id": uuid.NewString(), "driver_id": driver, "start_point": map[string]any{"latitude": 0, "longitude": 0}, "end_point": map[string]any{"latitude": 59.9, "longitude": 30.3}, "price": 0, "issued_at": "2026-12-10T12:00:00Z", "future_field": "ignored"})
	if err != nil {
		t.Fatal(err)
	}
	return kafka.Record{Message: kafka.Message{Topic: "trip.commands.v1", Key: []byte(driver), Value: body, Headers: []kafka.Header{{Key: "content-type", Value: []byte("application/json")}, {Key: "custom", Value: []byte("preserved")}}}, Partition: 2, Offset: 42}
}

func TestHandlerOutcomes(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	failure := errors.New("database failure")
	for _, name := range []string{caseOk, caseDuplicate, caseInvalidJson, caseInvalidKey, caseProcessingError, casePanic, caseTimeout, unavailableDLQ} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				creator := NewMocktripCreator(ctrl)
				writer := NewMockmessageWriter(ctrl)
				var logs bytes.Buffer
				handler, err := New(creator, writer, testDLQ, slog.New(slog.NewJSONHandler(&logs, nil)), time.Second)
				if err != nil {
					t.Fatal(err)
				}
				record := validCommand(t)
				switch name {
				case caseInvalidJson:
					record.Value = []byte("{broken")
				case caseInvalidKey:
					record.Key = []byte(uuid.NewString())
				}
				if name != caseInvalidJson && name != caseInvalidKey {
					creator.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, input create.CreateTripInput) (domain.Trip, bool, error) {
						expected, err := decode(record.Value)
						if err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(input, expected) || input.IdempotencyKey != nil {
							t.Errorf("input=%+v", input)
						}
						switch name {
						case caseProcessingError, unavailableDLQ:
							return domain.Trip{}, false, failure
						case casePanic:
							panic("broken dependency")
						case caseTimeout:
							<-ctx.Done()
							return domain.Trip{}, false, ctx.Err()
						}
						return domain.Trip{}, name != caseDuplicate, nil
					})
				}
				wantDLQ := name != caseOk && name != caseDuplicate
				if wantDLQ {
					writer.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, message kafka.Message) error {
						if ctx.Err() != nil {
							t.Fatal("DLQ inherited expired processing context", ctx.Err())
						}
						assertDLQ(t, record, message)
						if name == unavailableDLQ {
							return failure
						}
						return nil
					})
				}
				err = handler.Handle(t.Context(), record)
				if (err != nil) != (name == unavailableDLQ) {
					t.Fatalf("error=%v", err)
				}
				if name == unavailableDLQ && !errors.Is(err, failure) {
					t.Fatal("lost cause", err)
				}
				if wantDLQ {
					var entry map[string]any
					if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &entry); err != nil {
						t.Fatal("expected exactly one log", logs.String(), err)
					}
					if entry["level"] != "ERROR" {
						t.Fatal("log level", entry)
					}
					if name == casePanic && entry["stack"] == nil {
						t.Fatal("missing panic stack")
					}
				} else if logs.Len() != 0 {
					t.Fatal("unexpected log", logs.String())
				}
			})
		})
	}
	assertCommandMetrics(t, reader, map[string]int64{caseOk: 1, caseDuplicate: 1, "dlq": 5})
}

func assertDLQ(t *testing.T, record kafka.Record, message kafka.Message) {
	t.Helper()
	if message.Topic != testDLQ || !bytes.Equal(message.Key, record.Key) || !bytes.Equal(message.Value, record.Value) {
		t.Fatalf("DLQ modified original record: %+v", message)
	}
	headers := map[string]string{}
	for _, header := range message.Headers {
		if _, exists := headers[header.Key]; exists {
			t.Fatal("duplicate header", header.Key)
		}
		headers[header.Key] = string(header.Value)
	}
	if headers["custom"] != "preserved" || headers["dlq.reason"] == "" || headers["dlq.error"] == "" || headers["dlq.original_topic"] != record.Topic || headers["dlq.original_partition"] != "2" || headers["dlq.original_offset"] != "42" {
		t.Fatal("headers", headers)
	}
	if at, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil || at.Location() != time.UTC {
		t.Fatal("invalid DLQ time", headers)
	}
}

func assertCommandMetrics(t *testing.T, reader *sdkmetric.ManualReader, want map[string]int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "tripgo.commands.consumed" {
				continue
			}
			for _, point := range instrument.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value("result")
				if point.Attributes.Len() != 1 {
					t.Error("high-cardinality labels", point.Attributes)
				}
				got[result.AsString()] += point.Value
			}
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("counts=%v,want %v", got, want)
	}
}

func TestDecodeValidation(t *testing.T) {
	original := validCommand(t)
	for _, field := range []string{"command_id", "user_id", "driver_id", "start_point", "end_point", "price", "issued_at"} {
		t.Run("missing "+field, func(t *testing.T) {
			var payload map[string]json.RawMessage
			if err := json.Unmarshal(original.Value, &payload); err != nil {
				t.Fatal(err)
			}
			delete(payload, field)
			body, err := json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decode(body); err == nil {
				t.Fatal("accepted missing field", field)
			}
		})
	}
	for _, body := range []string{"null", "[]", "{}", `{"command_id":"invalid"}`, `{} {}`} {
		if _, err := decode([]byte(body)); err == nil {
			t.Fatal("accepted invalid command", body)
		}
	}
	if _, err := decode(original.Value); err != nil {
		t.Fatal("unknown fields must be accepted", err)
	}
}

func TestDriverKeyUUIDComparison(t *testing.T) {
	for _, upperBody := range []bool{false, true} {
		for _, upperKey := range []bool{false, true} {
			t.Run(fmt.Sprintf("body_upper=%v/key_upper=%v", upperBody, upperKey), func(t *testing.T) {
				record := validCommand(t)
				var payload map[string]any
				if err := json.Unmarshal(record.Value, &payload); err != nil {
					t.Fatal(err)
				}
				driver := payload["driver_id"].(string)
				if upperBody {
					payload["driver_id"] = strings.ToUpper(driver)
				}
				if upperKey {
					record.Key = []byte(strings.ToUpper(driver))
				}
				var err error
				record.Value, err = json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				ctrl := gomock.NewController(t)
				creator := NewMocktripCreator(ctrl)
				writer := NewMockmessageWriter(ctrl)
				creator.EXPECT().CreateTrip(gomock.Any(), gomock.Any()).Return(domain.Trip{}, true, nil)
				handler, err := New(creator, writer, testDLQ, slog.New(slog.NewJSONHandler(io.Discard, nil)), time.Second)
				if err != nil {
					t.Fatal(err)
				}
				if err := handler.Handle(t.Context(), record); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
