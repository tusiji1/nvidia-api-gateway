package gateway

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("GATEWAY_DATA_DIR") == "" {
		if dir, err := os.MkdirTemp("", "nvidia-api-gateway-test-data-*"); err == nil {
			_ = os.Setenv("GATEWAY_DATA_DIR", dir)
			defer os.RemoveAll(dir)
		}
	}
	os.Exit(m.Run())
}
