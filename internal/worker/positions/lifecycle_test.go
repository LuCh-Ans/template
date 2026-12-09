package positions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/mock/gomock"
)

func assertLifecycleLogs(t *testing.T, data []byte, component string) []map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	records := make([]map[string]any, 0, 2)
	for _, event := range []string{"started", "stopped"} {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["level"] != "INFO" || record["msg"] != component+" "+event {
			t.Fatalf("unexpected lifecycle event: %v", record)
		}
		records = append(records, record)
	}
	var extra map[string]any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected additional event: %v, %v", extra, err)
	}
	return records
}

func TestScannerLifecycleLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newScannerHarness(t, 1)
		h.cancel()
		<-h.done
		assertLifecycleLogs(t, h.logs.Bytes(), "position scanner")
	})
}

func TestPoolLifecycleLogs(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "drain", true: "cancel"}[cancel], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				queue := newTestQueue(t, 1)
				defer queue.Close()
				push := NewMockpositionRequester(gomock.NewController(t))
				var logs bytes.Buffer
				pool := newTestPool(t, queue, push, 3, time.Second, slog.New(slog.NewJSONHandler(&logs, nil)))
				if cancel {
					run := startTestPool(t, pool)
					synctest.Wait()
					run.cancel()
					<-run.done
					if !errors.Is(run.err, context.Canceled) {
						t.Fatal(run.err)
					}
				} else {
					queue.Close()
					if err := pool.Run(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				if err := pool.Run(t.Context()); err == nil {
					t.Fatal("pool started twice")
				}
				for _, record := range assertLifecycleLogs(t, logs.Bytes(), "position worker pool") {
					if record["workers"] != float64(3) {
						t.Fatalf("worker count missing from log: %v", record)
					}
				}
			})
		})
	}
}
