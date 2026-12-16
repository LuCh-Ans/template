package config_test

import (
	"strings"
	"testing"

	"github.com/LuCh-Ans/template/internal/config"
)

const (
	testPushAddress    = "localhost:24905"
	pushGRPCAddressKey = "PUSH_GRPC_ADDR"
)

func TestPushTransportConfig(t *testing.T) {
	for _, tc := range []struct {
		name, transport, address, httpURL, badKey string
	}{
		{"default grpc", "", testPushAddress, "", ""},
		{"explicit grpc", config.PushTransportGRPC, "push-service:9090", "", ""},
		{"ipv6", config.PushTransportGRPC, "[::1]:24905", "", ""},
		{"missing grpc address", config.PushTransportGRPC, "", "", pushGRPCAddressKey},
		{"url instead of address", config.PushTransportGRPC, "http://localhost:24905", "", pushGRPCAddressKey},
		{"missing host", config.PushTransportGRPC, ":24905", "", pushGRPCAddressKey},
		{"bad port", config.PushTransportGRPC, "localhost:bad", "", pushGRPCAddressKey},
		{"zero port", config.PushTransportGRPC, "localhost:0", "", pushGRPCAddressKey},
		{"large port", config.PushTransportGRPC, "localhost:65536", "", pushGRPCAddressKey},
		{"whitespace", config.PushTransportGRPC, " localhost:24905", "", pushGRPCAddressKey},
		{"explicit http", config.PushTransportHTTP, "", "http://localhost:8090", ""},
		{"missing http address", config.PushTransportHTTP, testPushAddress, "", "PUSH_HTTP_URL"},
		{"unknown transport", "udp", testPushAddress, "", "PUSH_TRANSPORT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("PUSH_TRANSPORT", tc.transport)
			t.Setenv(pushGRPCAddressKey, tc.address)
			t.Setenv("PUSH_HTTP_URL", tc.httpURL)
			cfg, err := config.Load()
			if tc.badKey != "" {
				if err == nil || !strings.Contains(err.Error(), tc.badKey) {
					t.Fatalf("error=%v, want %s", err, tc.badKey)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := tc.transport
			if want == "" {
				want = config.PushTransportGRPC
			}
			if cfg.Push.Transport != want || cfg.Push.GRPCAddr != tc.address || cfg.Push.HTTPURL != tc.httpURL {
				t.Fatalf("push=%+v", cfg.Push)
			}
		})
	}
}
