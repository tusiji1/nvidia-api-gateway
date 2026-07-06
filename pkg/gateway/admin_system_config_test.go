package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"nvidia-api-gateway/pkg/db"
	"nvidia-api-gateway/pkg/models"
	"nvidia-api-gateway/pkg/scheduler"

	"github.com/gofiber/fiber/v2"
)

func TestUpdateSystemConfigPrefersProxyIDOverEmptyURL(t *testing.T) {
	prepareGatewayTestState(t, "https://integrate.api.nvidia.com/v1", []testAPIKey{{Name: "NVIDIA-01", Plaintext: "good-key", Weight: 1, Status: APIKeyStatusActive}})
	if err := db.UpdateStore(func(store *db.Store) error {
		store.Proxies = []models.UpstreamProxy{{
			ID:        2050,
			Name:      "[XRAY] fast",
			ManagedBy: models.CoreManagedByXray,
			Type:      "socks5h",
			Status:    models.ProxyStatusEnabled,
			Host:      "127.0.0.1",
			Port:      21036,
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}}
		store.NextProxyID = 2051
		return nil
	}); err != nil {
		t.Fatalf("seed proxies: %v", err)
	}
	app := fiber.New()
	app.Put("/admin/system", UpdateSystemConfig(scheduler.NewScheduler(nil)))
	req := httptest.NewRequest(http.MethodPut, "/admin/system", strings.NewReader(`{"upstreamProxyId":2050,"upstreamProxyURL":""}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("system config request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var payload map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		t.Fatalf("expected 200, got %d payload=%v", resp.StatusCode, payload)
	}
	store, err := db.ReadStore()
	if err != nil {
		t.Fatalf("read store: %v", err)
	}
	if store.SystemConfig.UpstreamProxyID != 2050 {
		t.Fatalf("upstream proxy id = %d, want 2050", store.SystemConfig.UpstreamProxyID)
	}
	if strings.TrimSpace(store.SystemConfig.UpstreamProxyURL) != "" {
		t.Fatalf("upstream proxy url = %q, want empty", store.SystemConfig.UpstreamProxyURL)
	}
}

func TestUpdateSystemConfigLatencyAwarePoolRoundTrip(t *testing.T) {
	prepareGatewayTestState(t, "https://integrate.api.nvidia.com/v1", []testAPIKey{{Name: "NVIDIA-01", Plaintext: "good-key", Weight: 1, Status: APIKeyStatusActive}})

	app := fiber.New()
	app.Put("/admin/system", UpdateSystemConfig(scheduler.NewScheduler(nil)))
	body := strings.NewReader(`{
		"latencyAwarePoolEnabled": false,
		"latencyAwareHotSelectionPercent": 40,
		"latencyAwareWarmSelectionPercent": 40,
		"latencyAwareExploreSelectionPercent": 20,
		"latencyAwareHotPoolPercent": 25,
		"latencyAwareWarmPoolPercent": 75
	}`)
	req := httptest.NewRequest(http.MethodPut, "/admin/system", body)
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("system config request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var payload map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		t.Fatalf("expected 200, got %d payload=%v", resp.StatusCode, payload)
	}

	var payload struct {
		Config systemConfigResponse `json:"config"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Config.LatencyAwarePoolEnabled {
		t.Fatal("expected response latencyAwarePoolEnabled=false")
	}
	if payload.Config.LatencyAwareHotSelectionPercent != 40 || payload.Config.LatencyAwareWarmSelectionPercent != 40 || payload.Config.LatencyAwareExploreSelectionPercent != 20 {
		t.Fatalf("unexpected response selection weights: hot=%d warm=%d explore=%d", payload.Config.LatencyAwareHotSelectionPercent, payload.Config.LatencyAwareWarmSelectionPercent, payload.Config.LatencyAwareExploreSelectionPercent)
	}
	if payload.Config.LatencyAwareHotPoolPercent != 25 || payload.Config.LatencyAwareWarmPoolPercent != 75 {
		t.Fatalf("unexpected response pool split: hot=%d warm=%d", payload.Config.LatencyAwareHotPoolPercent, payload.Config.LatencyAwareWarmPoolPercent)
	}

	store, err := db.ReadStore()
	if err != nil {
		t.Fatalf("read store: %v", err)
	}
	if store.SystemConfig.LatencyAwarePoolEnabled {
		t.Fatal("expected store latencyAwarePoolEnabled=false")
	}
	if store.SystemConfig.LatencyAwareHotSelectionPercent != 40 || store.SystemConfig.LatencyAwareWarmSelectionPercent != 40 || store.SystemConfig.LatencyAwareExploreSelectionPercent != 20 {
		t.Fatalf("unexpected store selection weights: hot=%d warm=%d explore=%d", store.SystemConfig.LatencyAwareHotSelectionPercent, store.SystemConfig.LatencyAwareWarmSelectionPercent, store.SystemConfig.LatencyAwareExploreSelectionPercent)
	}
	if store.SystemConfig.LatencyAwareHotPoolPercent != 25 || store.SystemConfig.LatencyAwareWarmPoolPercent != 75 {
		t.Fatalf("unexpected store pool split: hot=%d warm=%d", store.SystemConfig.LatencyAwareHotPoolPercent, store.SystemConfig.LatencyAwareWarmPoolPercent)
	}
}

func TestUpdateSystemConfigLatencyAwarePoolExplicitFalseOnLegacyConfig(t *testing.T) {
	prepareGatewayTestState(t, "https://integrate.api.nvidia.com/v1", []testAPIKey{{Name: "NVIDIA-01", Plaintext: "good-key", Weight: 1, Status: APIKeyStatusActive}})
	if err := db.UpdateStore(func(store *db.Store) error {
		store.SystemConfig = models.SystemConfig{LatencyAwareSelectionEnabled: true}
		return nil
	}); err != nil {
		t.Fatalf("seed legacy config: %v", err)
	}

	app := fiber.New()
	app.Put("/admin/system", UpdateSystemConfig(scheduler.NewScheduler(nil)))
	req := httptest.NewRequest(http.MethodPut, "/admin/system", strings.NewReader(`{"latencyAwarePoolEnabled":false}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("system config request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var payload map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		t.Fatalf("expected 200, got %d payload=%v", resp.StatusCode, payload)
	}

	store, err := db.ReadStore()
	if err != nil {
		t.Fatalf("read store: %v", err)
	}
	if store.SystemConfig.LatencyAwarePoolEnabled {
		t.Fatal("expected explicit false to remain disabled on legacy config")
	}
	if store.SystemConfig.LatencyAwareHotSelectionPercent != models.DefaultLatencyAwareHotSelectionPercent || store.SystemConfig.LatencyAwareWarmSelectionPercent != models.DefaultLatencyAwareWarmSelectionPercent || store.SystemConfig.LatencyAwareExploreSelectionPercent != models.DefaultLatencyAwareExploreSelectionPercent {
		t.Fatalf("expected default selection weights to be seeded, got hot=%d warm=%d explore=%d", store.SystemConfig.LatencyAwareHotSelectionPercent, store.SystemConfig.LatencyAwareWarmSelectionPercent, store.SystemConfig.LatencyAwareExploreSelectionPercent)
	}
	if store.SystemConfig.LatencyAwareHotPoolPercent != models.DefaultLatencyAwareHotPoolPercent || store.SystemConfig.LatencyAwareWarmPoolPercent != models.DefaultLatencyAwareWarmPoolPercent {
		t.Fatalf("expected default pool split to be seeded, got hot=%d warm=%d", store.SystemConfig.LatencyAwareHotPoolPercent, store.SystemConfig.LatencyAwareWarmPoolPercent)
	}
}
