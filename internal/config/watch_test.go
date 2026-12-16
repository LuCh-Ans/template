package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/LuCh-Ans/template/internal/config"
)

func TestWatchPositionsConfig(t *testing.T) {
	setRequiredEnv(t)
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WatchPositions.BufferSize != 16 || cfg.WatchPositions.SendTimeout != 5*time.Second {
		t.Fatal(cfg.WatchPositions)
	}
	for _, tc := range []struct{ key, value string }{{"WATCH_POSITION_BUFFER_SIZE", "0"}, {"WATCH_POSITION_SEND_TIMEOUT", "0s"}} {
		t.Run(tc.key, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := config.Load()
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatal(err)
			}
		})
	}
}
