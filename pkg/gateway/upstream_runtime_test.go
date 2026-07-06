package gateway

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"nvidia-api-gateway/pkg/db"
	"nvidia-api-gateway/pkg/models"
	"nvidia-api-gateway/pkg/utils"
)

func TestSafeProxyURLPreview(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"empty", "", ""},
		{"http with credentials", "http://user:pass@10.0.0.2:7890", "http://10.0.0.2:7890"},
		{"socks5h no auth", "socks5h://127.0.0.1:21084", "socks5h://127.0.0.1:21084"},
		{"https with user only", "https://alice@proxy.example.com:443", "https://proxy.example.com:443"},
		{"socks5 with password", "socks5://bob:secret@192.168.1.1:1080", "socks5://192.168.1.1:1080"},
		{"query stripped", "http://user:pass@10.0.0.2:7890?token=secret", "http://10.0.0.2:7890"},
		{"no scheme", "127.0.0.1:8080", ""},
		{"malformed", "://no-scheme", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := safeProxyURLPreview(tt.input)
			if got != tt.want {
				t.Errorf("safeProxyURLPreview(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestResolveUpstreamRuntimeEgressEmptyKey(t *testing.T) {
	egress := resolveUpstreamRuntimeEgress("")
	if egress.Source != "" || egress.Mode != "" || egress.Label != "" {
		t.Errorf("expected zero egress for empty key, got %+v", egress)
	}
}

func TestAppendUpstreamRuntimeEventLogWritesJSONLine(t *testing.T) {
	prepareRuntimeLogTest(t, 200<<20)

	event := upstreamRuntimeEvent{
		At:                      time.Unix(1710000000, 0).UTC(),
		Operation:               "chat.stream",
		Stage:                   "upstream_ok",
		UpstreamKeyName:         "NVIDIA-01",
		Success:                 true,
		HTTPStatus:              200,
		UpstreamProxyURLPreview: "http://10.0.0.3:7890",
		EgressLabel:             "http://10.0.0.3:7890",
	}
	if err := appendUpstreamRuntimeEventLog(event); err != nil {
		t.Fatalf("append runtime log: %v", err)
	}

	data, err := os.ReadFile(utils.ResolveUpstreamRuntimeLogPath())
	if err != nil {
		t.Fatalf("read runtime log: %v", err)
	}
	text := string(data)
	for _, want := range []string{`"operation":"chat.stream"`, `"stage":"upstream_ok"`, `"upstreamKeyName":"NVIDIA-01"`, `"egressLabel":"http://10.0.0.3:7890"`} {
		if !strings.Contains(text, want) {
			t.Fatalf("runtime log missing %s in %s", want, text)
		}
	}
	if strings.Count(text, "\n") != 1 {
		t.Fatalf("expected exactly one JSONL line, got %q", text)
	}
}

func TestAppendUpstreamRuntimeEventLogCleansWhenOverLimit(t *testing.T) {
	prepareRuntimeLogTest(t, 128)
	path := utils.ResolveUpstreamRuntimeLogPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir runtime log dir: %v", err)
	}
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 256)), 0o644); err != nil {
		t.Fatalf("seed runtime log: %v", err)
	}

	event := upstreamRuntimeEvent{At: time.Unix(1710000001, 0).UTC(), Operation: "chat.stream", Stage: "key_selected", UpstreamKeyName: "NVIDIA-02", Success: true}
	if err := appendUpstreamRuntimeEventLog(event); err != nil {
		t.Fatalf("append runtime log: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read runtime log: %v", err)
	}
	text := string(data)
	if strings.Contains(text, "xxx") {
		t.Fatalf("expected old oversized log content to be cleaned, got %q", text)
	}
	if !strings.Contains(text, `"operation":"chat.stream"`) || !strings.Contains(text, `"stage":"key_selected"`) {
		t.Fatalf("expected current event after cleanup, got %q", text)
	}
}

func TestResolveUpstreamRuntimeEgressKeyBoundProxy(t *testing.T) {
	resetUpstreamRuntimeStateForTest()
	defer resetUpstreamRuntimeStateForTest()
	old := os.Getenv("ENCRYPTION_KEY")
	_ = os.Setenv("ENCRYPTION_KEY", "12345678901234567890123456789012")
	defer func() { _ = os.Setenv("ENCRYPTION_KEY", old) }()

	encryptedKey, err := utils.Encrypt("nvapi-egress-test", os.Getenv("ENCRYPTION_KEY"))
	if err != nil {
		t.Fatalf("encrypt api key: %v", err)
	}
	store := &db.Store{
		APIKeys: []models.APIKey{{
			ID: 1, Name: "NVIDIA-EG", Key: encryptedKey, Status: APIKeyStatusActive, ProxyID: 42,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}},
		Proxies: []models.UpstreamProxy{{
			ID: 42, Name: "TestProxy", ManagedBy: models.CoreManagedByXray, Type: "socks5h",
			Host: "127.0.0.1", Port: 21042, Status: models.ProxyStatusEnabled,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}},
	}
	if err := rebuildUpstreamRuntime(store); err != nil {
		t.Fatalf("rebuild runtime: %v", err)
	}

	egress := resolveUpstreamRuntimeEgress("nvapi-egress-test")
	if egress.Mode != "proxy" {
		t.Errorf("mode = %q, want proxy", egress.Mode)
	}
	if egress.Source != "key" {
		t.Errorf("source = %q, want key", egress.Source)
	}
	if egress.SourceLabel != "Key 绑定代理" {
		t.Errorf("sourceLabel = %q, want Key 绑定代理", egress.SourceLabel)
	}
	if egress.ProxyID != 42 {
		t.Errorf("proxyID = %d, want 42", egress.ProxyID)
	}
	if egress.ProxyName != "TestProxy" {
		t.Errorf("proxyName = %q, want TestProxy", egress.ProxyName)
	}
	if egress.ProxyType != "socks5h" {
		t.Errorf("proxyType = %q, want socks5h", egress.ProxyType)
	}
	if egress.HostPort != "127.0.0.1:21042" {
		t.Errorf("hostPort = %q, want 127.0.0.1:21042", egress.HostPort)
	}
	if egress.Label != "TestProxy" {
		t.Errorf("label = %q, want TestProxy", egress.Label)
	}
}

func TestResolveUpstreamRuntimeEgressDirect(t *testing.T) {
	resetUpstreamRuntimeStateForTest()
	defer resetUpstreamRuntimeStateForTest()
	prepareRuntimeEgressStore(t, models.DefaultSystemConfig(), nil)
	old := os.Getenv("ENCRYPTION_KEY")
	_ = os.Setenv("ENCRYPTION_KEY", "12345678901234567890123456789012")
	defer func() { _ = os.Setenv("ENCRYPTION_KEY", old) }()

	encryptedKey, err := utils.Encrypt("nvapi-direct", os.Getenv("ENCRYPTION_KEY"))
	if err != nil {
		t.Fatalf("encrypt api key: %v", err)
	}
	store := &db.Store{
		APIKeys: []models.APIKey{{
			ID: 1, Name: "NVIDIA-DIRECT", Key: encryptedKey, Status: APIKeyStatusActive, ProxyID: 0,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}},
		Proxies: nil,
	}
	if err := rebuildUpstreamRuntime(store); err != nil {
		t.Fatalf("rebuild runtime: %v", err)
	}

	egress := resolveUpstreamRuntimeEgress("nvapi-direct")
	if egress.Mode != "direct" {
		t.Errorf("mode = %q, want direct", egress.Mode)
	}
	if egress.Source != "direct" {
		t.Errorf("source = %q, want direct", egress.Source)
	}
	if egress.Label != "直连" {
		t.Errorf("label = %q, want 直连", egress.Label)
	}
}

func TestResolveUpstreamRuntimeEgressSystemProxy(t *testing.T) {
	resetUpstreamRuntimeStateForTest()
	defer resetUpstreamRuntimeStateForTest()
	prepareRuntimeEgressStore(t, models.SystemConfig{UpstreamProxyURL: "http://user:secret@10.0.0.3:7890"}, nil)

	egress := resolveUpstreamRuntimeEgress("nvapi-system-proxy")
	if egress.Mode != "proxy" {
		t.Errorf("mode = %q, want proxy", egress.Mode)
	}
	if egress.Source != "system" {
		t.Errorf("source = %q, want system", egress.Source)
	}
	if egress.URLPreview != "http://10.0.0.3:7890" {
		t.Errorf("urlPreview = %q, want http://10.0.0.3:7890", egress.URLPreview)
	}
	if egress.Label != "http://10.0.0.3:7890" {
		t.Errorf("label = %q, want safe preview", egress.Label)
	}
	if strings.Contains(egress.URLPreview, "secret") || strings.Contains(egress.Label, "secret") {
		t.Fatalf("egress leaked proxy secret: %+v", egress)
	}
}

func TestResolveUpstreamRuntimeEgressUsesFailoverProxy(t *testing.T) {
	resetUpstreamRuntimeStateForTest()
	defer resetUpstreamRuntimeStateForTest()
	old := os.Getenv("ENCRYPTION_KEY")
	_ = os.Setenv("ENCRYPTION_KEY", "12345678901234567890123456789012")
	defer func() { _ = os.Setenv("ENCRYPTION_KEY", old) }()

	encryptedKey, err := utils.Encrypt("nvapi-failover", os.Getenv("ENCRYPTION_KEY"))
	if err != nil {
		t.Fatalf("encrypt api key: %v", err)
	}
	store := &db.Store{
		APIKeys: []models.APIKey{{
			ID: 1, Name: "NVIDIA-FO", Key: encryptedKey, Status: APIKeyStatusActive, ProxyID: 51,
			CreatedAt: time.Now(), UpdatedAt: time.Now(),
		}},
		Proxies: []models.UpstreamProxy{
			{ID: 51, Name: "origin", ManagedBy: models.CoreManagedByXray, Type: "socks5h", Host: "127.0.0.1", Port: 21051, Status: models.ProxyStatusEnabled, CreatedAt: time.Now(), UpdatedAt: time.Now()},
			{ID: 56, Name: "replacement", ManagedBy: models.CoreManagedByXray, Type: "http", Host: "10.0.0.5", Port: 8080, Status: models.ProxyStatusEnabled, CreatedAt: time.Now(), UpdatedAt: time.Now()},
		},
	}
	if err := rebuildUpstreamRuntime(store); err != nil {
		t.Fatalf("rebuild runtime: %v", err)
	}

	origin, ok := lookupProxyRuntimeInfo(51)
	if !ok {
		t.Fatal("expected origin proxy")
	}
	replacement, ok := lookupProxyRuntimeInfo(56)
	if !ok {
		t.Fatal("expected replacement proxy")
	}
	setProxyRuntimeFailover(origin, replacement)

	egress := resolveUpstreamRuntimeEgress("nvapi-failover")
	if egress.ProxyID != 56 {
		t.Errorf("proxyID = %d, want 56 (failover replacement)", egress.ProxyID)
	}
	if egress.ProxyName != "replacement" {
		t.Errorf("proxyName = %q, want replacement", egress.ProxyName)
	}
	if egress.Source != "key" {
		t.Errorf("source = %q, want key", egress.Source)
	}
}

func TestEgressLabelFromNameOrPreview(t *testing.T) {
	if got := egressLabelFromNameOrPreview("MyProxy", "socks5h://127.0.0.1:1080"); got != "MyProxy" {
		t.Errorf("got %q", got)
	}
	if got := egressLabelFromNameOrPreview("", "socks5h://127.0.0.1:1080"); got != "socks5h://127.0.0.1:1080" {
		t.Errorf("got %q", got)
	}
	if got := egressLabelFromNameOrPreview("", ""); got != "直连" {
		t.Errorf("got %q", got)
	}
}

func TestSafeProxyURLPreviewNoCredentialLeak(t *testing.T) {
	tests := []string{
		"http://admin:SuperSecret@proxy.example.com:8080",
		"socks5://hacker:P@ssw0rd@10.0.0.1:1080",
		"https://user:token123@corp.proxy.io:443",
	}
	for _, raw := range tests {
		preview := safeProxyURLPreview(raw)
		if preview == "" {
			continue
		}
		lower := preview
		// Must not contain credentials
		if containsCredentialHints(lower) {
			t.Errorf("preview %q may contain credentials for input %q", preview, raw)
		}
	}
}

func containsCredentialHints(s string) bool {
	lower := s
	// Check for common credential patterns
	for _, hint := range []string{"secret", "password", "pass", "token", "admin@", "hacker@", "user:"} {
		if len(lower) > 0 && len(hint) > 0 {
			found := false
			for i := 0; i <= len(lower)-len(hint); i++ {
				if lower[i:i+len(hint)] == hint {
					found = true
					break
				}
			}
			if found {
				return true
			}
		}
	}
	// Check for '@' before host (should only appear if username was kept)
	atIdx := -1
	for i, c := range lower {
		if c == '@' {
			atIdx = i
			break
		}
	}
	if atIdx > 0 {
		// If there's an @, check it's not preceded by credentials
		schemeIdx := -1
		for i, c := range lower {
			if c == ':' && i+2 < len(lower) && lower[i+1:i+3] == "//" {
				schemeIdx = i
				break
			}
		}
		if schemeIdx >= 0 && atIdx > schemeIdx+3 {
			return true
		}
	}
	return false
}

func prepareRuntimeEgressStore(t *testing.T, cfg models.SystemConfig, proxies []models.UpstreamProxy) {
	t.Helper()
	db.InitDB(t.TempDir())
	if err := db.UpdateStore(func(store *db.Store) error {
		store.SystemConfig = models.NormalizeSystemConfig(cfg)
		store.Proxies = proxies
		return nil
	}); err != nil {
		t.Fatalf("prepare runtime egress store: %v", err)
	}
}

func prepareRuntimeLogTest(t *testing.T, maxBytes int64) {
	t.Helper()
	t.Setenv("GATEWAY_DATA_DIR", t.TempDir())
	oldMax := upstreamRuntimeLogMaxBytes
	upstreamRuntimeLogMaxBytes = maxBytes
	t.Cleanup(func() { upstreamRuntimeLogMaxBytes = oldMax })
}
