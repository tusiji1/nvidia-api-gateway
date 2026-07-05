package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"nvidia-api-gateway/pkg/models"
	"nvidia-api-gateway/pkg/scheduler"
)

func TestConversationAffinitySoftExpiryReturnsStaleKeyWithinWindow(t *testing.T) {
	store := &conversationAffinityStore{items: map[string]conversationAffinityRecord{
		"cid:test": {PreferredKey: "key-a", ExpiresAt: time.Now().Add(-time.Minute)},
	}}

	key, state := store.getWithSoftExpiry("cid:test", true, 10*time.Minute)
	if key != "key-a" {
		t.Fatalf("expected stale key-a, got %q", key)
	}
	if state != conversationAffinityStale {
		t.Fatalf("expected stale state, got %v", state)
	}
}

func TestConversationAffinitySoftExpiryDeletesOutsideWindow(t *testing.T) {
	store := &conversationAffinityStore{items: map[string]conversationAffinityRecord{
		"cid:test": {PreferredKey: "key-a", ExpiresAt: time.Now().Add(-time.Hour)},
	}}

	key, state := store.getWithSoftExpiry("cid:test", true, time.Minute)
	if key != "" || state != conversationAffinityMissing {
		t.Fatalf("expected missing outside soft window, got key=%q state=%v", key, state)
	}
	if _, ok := store.items["cid:test"]; ok {
		t.Fatal("expected expired record to be deleted")
	}
}

func TestLatencyAwareRankedKeysRequiresMinimumSamples(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2
	recordUpstreamLatencySample("slow", 3*time.Second, cfg)
	recordUpstreamLatencySample("fast", 200*time.Millisecond, cfg)
	recordUpstreamLatencySample("fast", 300*time.Millisecond, cfg)

	ranked := latencyAwareRankedKeys([]string{"slow", "fast", "unknown"}, cfg)
	if len(ranked) != 1 || ranked[0] != "fast" {
		t.Fatalf("expected only fast to have enough samples, got %#v", ranked)
	}
}

func TestLatencyAwareRankedKeysSortsByEWMA(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 1
	recordUpstreamLatencySample("slow", 2*time.Second, cfg)
	recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)

	ranked := latencyAwareRankedKeys([]string{"slow", "fast"}, cfg)
	if len(ranked) != 2 || ranked[0] != "fast" || ranked[1] != "slow" {
		t.Fatalf("expected fast before slow, got %#v", ranked)
	}
}

func TestNormalizeSystemConfigSpeedOptimizationDefaults(t *testing.T) {
	cfg := models.NormalizeSystemConfig(models.DefaultSystemConfig())
	if !cfg.AffinitySoftExpiryEnabled {
		t.Fatal("expected affinity soft expiry enabled by default")
	}
	if cfg.AffinitySoftExpirySec != models.DefaultAffinitySoftExpirySec {
		t.Fatalf("unexpected soft expiry default: %d", cfg.AffinitySoftExpirySec)
	}
	if cfg.HedgedRequestsEnabled {
		t.Fatal("expected hedged requests disabled by default")
	}
	if cfg.HedgedRequestDelayMs != models.DefaultHedgedRequestDelayMs {
		t.Fatalf("unexpected hedge delay default: %d", cfg.HedgedRequestDelayMs)
	}
	if !cfg.LatencyAwareSelectionEnabled {
		t.Fatal("expected latency-aware selection enabled by default")
	}
	if cfg.LatencyAwareMinSamples != models.DefaultLatencyAwareMinSamples {
		t.Fatalf("unexpected min samples default: %d", cfg.LatencyAwareMinSamples)
	}
	if cfg.LatencyAwareEwmaAlpha != models.DefaultLatencyAwareEwmaAlpha {
		t.Fatalf("unexpected ewma alpha default: %d", cfg.LatencyAwareEwmaAlpha)
	}
}

func TestOpenUpstreamStreamMaybeHedgedUsesFasterAlternateKey(t *testing.T) {
	var slowHits int32
	var fastHits int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.Header.Get("Authorization") {
		case "Bearer slow-key":
			atomic.AddInt32(&slowHits, 1)
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(500 * time.Millisecond):
				_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"slow\"}}]}\n\n")
				_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			}
		case "Bearer fast-key":
			atomic.AddInt32(&fastHits, 1)
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"fast\"}}]}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer upstream.Close()

	cfg := models.DefaultSystemConfig()
	cfg.UpstreamBaseURL = upstream.URL + "/v1"
	cfg.MaxConcurrency = 2
	cfg.FirstByteTimeoutMs = 1000
	cfg.HedgedRequestsEnabled = true
	cfg.HedgedRequestDelayMs = 10
	cfg.LatencyAwareSelectionEnabled = false
	sched := scheduler.NewScheduler(nil)
	ctx := context.Background()
	if err := sched.AddKey(ctx, "slow-key", 1); err != nil {
		t.Fatalf("AddKey slow-key failed: %v", err)
	}
	if err := sched.AddKey(ctx, "fast-key", 1); err != nil {
		t.Fatalf("AddKey fast-key failed: %v", err)
	}
	acquired, err := sched.TryAcquireSpecificKey(ctx, "slow-key", cfg.MaxConcurrency)
	if err != nil || !acquired {
		t.Fatalf("failed to acquire primary slow key: acquired=%v err=%v", acquired, err)
	}

	gw := NewGateway(sched, nil, nil)
	res := gw.openUpstreamStreamMaybeHedged(ctx, cfg, "slow-key", []byte(`{"model":"meta/llama","messages":[{"role":"user","content":"hello"}],"stream":true}`), "chat.stream", "")
	if res.Err != nil || res.Retry {
		t.Fatalf("expected hedged stream success, retry=%v err=%v", res.Retry, res.Err)
	}
	defer func() {
		if res.Cancel != nil {
			res.Cancel()
		}
		if res.Resp != nil && res.Resp.Body != nil {
			_ = res.Resp.Body.Close()
		}
		_ = sched.ReleaseKey(context.Background(), res.Key)
	}()
	if res.Key != "fast-key" {
		t.Fatalf("expected fast hedge key to win, got %q", res.Key)
	}
	body, err := io.ReadAll(res.Reader)
	if err != nil {
		t.Fatalf("read hedged stream: %v", err)
	}
	if !strings.Contains(string(body), "fast") || strings.Contains(string(body), "slow") {
		t.Fatalf("expected fast-only stream body, got %s", string(body))
	}
	if atomic.LoadInt32(&slowHits) != 1 || atomic.LoadInt32(&fastHits) != 1 {
		t.Fatalf("expected one hit per attempted key, slow=%d fast=%d", slowHits, fastHits)
	}
}
