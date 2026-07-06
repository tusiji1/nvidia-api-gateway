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
	if cfg.HedgedRequestMode != models.HedgedRequestModeDelay {
		t.Fatalf("unexpected hedge mode default: %s", cfg.HedgedRequestMode)
	}
	if cfg.HedgedRequestMaxParallel != models.DefaultHedgedRequestMaxParallel {
		t.Fatalf("unexpected hedge max parallel default: %d", cfg.HedgedRequestMaxParallel)
	}
	if cfg.HedgedRequestWindowSec != models.DefaultHedgedRequestWindowSec {
		t.Fatalf("unexpected hedge window default: %d", cfg.HedgedRequestWindowSec)
	}
	if cfg.HedgedRequestSlowThresholdMs != models.DefaultHedgedRequestSlowThresholdMs {
		t.Fatalf("unexpected hedge slow threshold default: %d", cfg.HedgedRequestSlowThresholdMs)
	}
	if cfg.HedgedRequestWindowMinSamples != models.DefaultHedgedRequestWindowMinSamples {
		t.Fatalf("unexpected hedge window min samples default: %d", cfg.HedgedRequestWindowMinSamples)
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
	if !cfg.LatencyAwarePoolEnabled {
		t.Fatal("expected latency-aware pool enabled by default")
	}
	if cfg.LatencyAwareHotSelectionPercent != models.DefaultLatencyAwareHotSelectionPercent || cfg.LatencyAwareWarmSelectionPercent != models.DefaultLatencyAwareWarmSelectionPercent || cfg.LatencyAwareExploreSelectionPercent != models.DefaultLatencyAwareExploreSelectionPercent {
		t.Fatalf("unexpected pool selection defaults: hot=%d warm=%d explore=%d", cfg.LatencyAwareHotSelectionPercent, cfg.LatencyAwareWarmSelectionPercent, cfg.LatencyAwareExploreSelectionPercent)
	}
	if cfg.LatencyAwareHotPoolPercent != models.DefaultLatencyAwareHotPoolPercent || cfg.LatencyAwareWarmPoolPercent != models.DefaultLatencyAwareWarmPoolPercent {
		t.Fatalf("unexpected pool split defaults: hot=%d warm=%d", cfg.LatencyAwareHotPoolPercent, cfg.LatencyAwareWarmPoolPercent)
	}
}

func TestNormalizeSystemConfigLatencyAwarePoolBounds(t *testing.T) {
	legacy := models.NormalizeSystemConfig(models.SystemConfig{LatencyAwareSelectionEnabled: true})
	if !legacy.LatencyAwarePoolEnabled {
		t.Fatal("expected old zero-value latency-aware config to enable pool defaults")
	}
	if legacy.LatencyAwareHotSelectionPercent != models.DefaultLatencyAwareHotSelectionPercent || legacy.LatencyAwareWarmSelectionPercent != models.DefaultLatencyAwareWarmSelectionPercent || legacy.LatencyAwareExploreSelectionPercent != models.DefaultLatencyAwareExploreSelectionPercent {
		t.Fatalf("unexpected legacy selection defaults: hot=%d warm=%d explore=%d", legacy.LatencyAwareHotSelectionPercent, legacy.LatencyAwareWarmSelectionPercent, legacy.LatencyAwareExploreSelectionPercent)
	}
	if legacy.LatencyAwareHotPoolPercent != models.DefaultLatencyAwareHotPoolPercent || legacy.LatencyAwareWarmPoolPercent != models.DefaultLatencyAwareWarmPoolPercent {
		t.Fatalf("unexpected legacy pool defaults: hot=%d warm=%d", legacy.LatencyAwareHotPoolPercent, legacy.LatencyAwareWarmPoolPercent)
	}

	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareHotSelectionPercent = -5
	cfg.LatencyAwareWarmSelectionPercent = 0
	cfg.LatencyAwareExploreSelectionPercent = 0
	cfg.LatencyAwareHotPoolPercent = 120
	cfg.LatencyAwareWarmPoolPercent = 20
	normalized := models.NormalizeSystemConfig(cfg)
	if normalized.LatencyAwareHotSelectionPercent != models.DefaultLatencyAwareHotSelectionPercent || normalized.LatencyAwareWarmSelectionPercent != models.DefaultLatencyAwareWarmSelectionPercent || normalized.LatencyAwareExploreSelectionPercent != models.DefaultLatencyAwareExploreSelectionPercent {
		t.Fatalf("expected invalid selection weights to reset to defaults, got hot=%d warm=%d explore=%d", normalized.LatencyAwareHotSelectionPercent, normalized.LatencyAwareWarmSelectionPercent, normalized.LatencyAwareExploreSelectionPercent)
	}
	if normalized.LatencyAwareHotPoolPercent != 100 || normalized.LatencyAwareWarmPoolPercent != 100 {
		t.Fatalf("expected pool percentages clamped to 100/100, got hot=%d warm=%d", normalized.LatencyAwareHotPoolPercent, normalized.LatencyAwareWarmPoolPercent)
	}

	zeroWeight := models.DefaultSystemConfig()
	zeroWeight.LatencyAwareHotSelectionPercent = 0
	zeroWeight.LatencyAwareWarmSelectionPercent = 1
	zeroWeight.LatencyAwareExploreSelectionPercent = 0
	zeroWeight = models.NormalizeSystemConfig(zeroWeight)
	if zeroWeight.LatencyAwareHotSelectionPercent != 0 || zeroWeight.LatencyAwareWarmSelectionPercent != 1 || zeroWeight.LatencyAwareExploreSelectionPercent != 0 {
		t.Fatalf("expected explicit zero weights to be preserved when total is positive, got hot=%d warm=%d explore=%d", zeroWeight.LatencyAwareHotSelectionPercent, zeroWeight.LatencyAwareWarmSelectionPercent, zeroWeight.LatencyAwareExploreSelectionPercent)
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

func TestOpenUpstreamStreamMaybeHedgedDynamicWindowSkipsWhenWindowFast(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	var slowHits int32
	var fastHits int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.Header.Get("Authorization") {
		case "Bearer slow-key":
			atomic.AddInt32(&slowHits, 1)
			w.WriteHeader(http.StatusOK)
			time.Sleep(40 * time.Millisecond)
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"slow\"}}]}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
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
	cfg.HedgedRequestsEnabled = true
	cfg.HedgedRequestMode = models.HedgedRequestModeDynamicWindow
	cfg.HedgedRequestMaxParallel = 3
	cfg.HedgedRequestWindowSec = 60
	cfg.HedgedRequestSlowThresholdMs = 10000
	cfg.HedgedRequestWindowMinSamples = 2
	cfg.LatencyAwareSelectionEnabled = false
	recordUpstreamLatencySample("sample-a", 100*time.Millisecond, cfg)
	recordUpstreamLatencySample("sample-b", 200*time.Millisecond, cfg)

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
	res := gw.openUpstreamStreamMaybeHedged(ctx, cfg, "slow-key", []byte(`{"stream":true}`), "chat.stream", "")
	if res.Err != nil || res.Retry {
		t.Fatalf("expected stream success, retry=%v err=%v", res.Retry, res.Err)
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
	if res.Key != "slow-key" {
		t.Fatalf("expected dynamic fast window to keep primary slow-key only, got %q", res.Key)
	}
	body, err := io.ReadAll(res.Reader)
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if !strings.Contains(string(body), "slow") || strings.Contains(string(body), "fast") {
		t.Fatalf("expected slow-only stream body, got %s", string(body))
	}
	if atomic.LoadInt32(&slowHits) != 1 || atomic.LoadInt32(&fastHits) != 0 {
		t.Fatalf("expected only primary hit, slow=%d fast=%d", slowHits, fastHits)
	}
}

func TestOpenUpstreamStreamMaybeHedgedDynamicWindowStartsImmediateHedgeOnSlowWindow(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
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
			case <-time.After(300 * time.Millisecond):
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
	cfg.HedgedRequestsEnabled = true
	cfg.HedgedRequestDelayMs = 15000
	cfg.HedgedRequestMode = models.HedgedRequestModeDynamicWindow
	cfg.HedgedRequestMaxParallel = 3
	cfg.HedgedRequestWindowSec = 60
	cfg.HedgedRequestSlowThresholdMs = 10000
	cfg.HedgedRequestWindowMinSamples = 2
	cfg.LatencyAwareSelectionEnabled = false
	recordUpstreamLatencySample("sample-a", 5*time.Second, cfg)
	recordUpstreamLatencySample("sample-b", 12*time.Second, cfg)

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
	startedAt := time.Now()
	res := gw.openUpstreamStreamMaybeHedged(ctx, cfg, "slow-key", []byte(`{"stream":true}`), "chat.stream", "")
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
	if elapsed := time.Since(startedAt); elapsed >= 200*time.Millisecond {
		t.Fatalf("expected immediate hedge to win quickly, elapsed=%s", elapsed)
	}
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

func TestResolveConversationAffinityIDNoMasterKeyFallback(t *testing.T) {
	masterKey := &models.MasterKey{ID: 42}
	// 无 header、无 previous_response_id、无 user、无 body → 应返回空字符串，不再返回 mk:42
	result := resolveConversationAffinityID("", nil, masterKey)
	if result != "" {
		t.Fatalf("expected empty string for no-header no-body request, got %q", result)
	}
}

func TestResolveConversationAffinityIDDifferentBodyDifferentAffinity(t *testing.T) {
	masterKey := &models.MasterKey{ID: 42}
	bodyA := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}`)
	bodyB := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"different"}]}`)
	a := resolveConversationAffinityID("", bodyA, masterKey)
	b := resolveConversationAffinityID("", bodyB, masterKey)
	if a == "" || b == "" {
		t.Fatalf("expected non-empty affinity for non-empty bodies, a=%q b=%q", a, b)
	}
	if a == b {
		t.Fatalf("expected different affinity for different bodies, both got %q", a)
	}
	if !strings.HasPrefix(a, "body:") || !strings.HasPrefix(b, "body:") {
		t.Fatalf("expected body: prefix, got a=%q b=%q", a, b)
	}
}

func TestResolveConversationAffinityIDPreviousResponseIDStillWorks(t *testing.T) {
	masterKey := &models.MasterKey{ID: 42}
	body := []byte(`{"previous_response_id":"resp_abc123","input":"continue"}`)
	result := resolveConversationAffinityID("", body, masterKey)
	if result != "resp:resp_abc123" {
		t.Fatalf("expected resp:resp_abc123, got %q", result)
	}
}

func TestResolveConversationAffinityIDHeaderStillTakesPriority(t *testing.T) {
	masterKey := &models.MasterKey{ID: 42}
	body := []byte(`{"previous_response_id":"resp_abc123"}`)
	result := resolveConversationAffinityID("my-conversation", body, masterKey)
	if result != "cid:my-conversation" {
		t.Fatalf("expected cid:my-conversation, got %q", result)
	}
}

func TestLatencyAwarePooledKeysHotWarmExploreRhythm(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	// Record samples: fast EWMA lowest, medium mid, slow highest; unknown has no samples.
	for i := 0; i < 5; i++ {
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("medium", 500*time.Millisecond, cfg)
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
	}

	candidates := []string{"fast", "medium", "slow", "unknown"}

	// With 3 known keys: hot=top 1 (fast), warm=next 1 (medium), cold=bottom 1 (slow).
	// Explore pool = unknown + cold(slow).

	// Phase 1-7: Hot priority → fast should be first
	for i := 1; i <= 7; i++ {
		result := latencyAwarePooledKeys(candidates, cfg)
		if len(result) == 0 {
			t.Fatalf("iteration %d: expected non-empty result", i)
		}
		assertNoDuplicateLatencyAwareKeys(t, result, len(candidates))
		if result[0] != "fast" {
			t.Fatalf("iteration %d (hot phase): expected fast first, got %v", i, result)
		}
	}

	// Phase 8-9: Warm priority → medium should be first
	for i := 8; i <= 9; i++ {
		result := latencyAwarePooledKeys(candidates, cfg)
		if len(result) == 0 {
			t.Fatalf("iteration %d: expected non-empty result", i)
		}
		assertNoDuplicateLatencyAwareKeys(t, result, len(candidates))
		if result[0] != "medium" {
			t.Fatalf("iteration %d (warm phase): expected medium first, got %v", i, result)
		}
	}

	// Phase 10 (counter=10, 10%10=0): Explore priority → unknown should be first
	result := latencyAwarePooledKeys(candidates, cfg)
	if len(result) == 0 {
		t.Fatal("iteration 10: expected non-empty result")
	}
	assertNoDuplicateLatencyAwareKeys(t, result, len(candidates))
	if result[0] != "unknown" {
		t.Fatalf("iteration 10 (explore phase): expected unknown first, got %v", result)
	}
}

func TestLatencyAwarePooledKeysCustomHotWarmExploreWeights(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2
	cfg.LatencyAwareHotSelectionPercent = 1
	cfg.LatencyAwareWarmSelectionPercent = 1
	cfg.LatencyAwareExploreSelectionPercent = 1

	for i := 0; i < 3; i++ {
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("medium", 500*time.Millisecond, cfg)
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
	}

	candidates := []string{"fast", "medium", "slow"}
	expectedFirst := []string{"fast", "medium", "slow"}
	for i, expected := range expectedFirst {
		result := latencyAwarePooledKeys(candidates, cfg)
		if len(result) == 0 {
			t.Fatalf("iteration %d: expected non-empty result", i+1)
		}
		assertNoDuplicateLatencyAwareKeys(t, result, len(candidates))
		if result[0] != expected {
			t.Fatalf("iteration %d: expected %s first, got %v", i+1, expected, result)
		}
	}
}

func TestLatencyAwarePooledKeysDisabledPoolUsesRankedKeys(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2
	cfg.LatencyAwarePoolEnabled = false

	for i := 0; i < 3; i++ {
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("medium", 500*time.Millisecond, cfg)
	}

	result := latencyAwarePooledKeys([]string{"slow", "unknown", "fast", "medium"}, cfg)
	want := []string{"fast", "medium", "slow"}
	if len(result) != len(want) {
		t.Fatalf("expected %d ranked keys, got %d: %v", len(want), len(result), result)
	}
	for i := range want {
		if result[i] != want[i] {
			t.Fatalf("expected ranked keys %v, got %v", want, result)
		}
	}
}

func assertNoDuplicateLatencyAwareKeys(t *testing.T, keys []string, expectedLen int) {
	t.Helper()
	if len(keys) != expectedLen {
		t.Fatalf("expected %d keys, got %d: %v", expectedLen, len(keys), keys)
	}
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; ok {
			t.Fatalf("expected no duplicate keys, got %v", keys)
		}
		seen[key] = struct{}{}
	}
}

func TestLatencyAwarePooledKeysReturnsNilWhenNoKnownKeys(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	// No samples recorded → all keys are unknown → should return nil
	result := latencyAwarePooledKeys([]string{"a", "b", "c"}, cfg)
	if result != nil {
		t.Fatalf("expected nil when no known keys, got %v", result)
	}
}

func TestLatencyAwarePooledKeysSingleKnownKey(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	recordUpstreamLatencySample("only", 100*time.Millisecond, cfg)
	recordUpstreamLatencySample("only", 150*time.Millisecond, cfg)

	result := latencyAwarePooledKeys([]string{"only", "unknown"}, cfg)
	if len(result) == 0 {
		t.Fatal("expected non-empty result with 1 known key")
	}
	// The known key should always appear in the result
	found := false
	for _, k := range result {
		if k == "only" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected 'only' in result, got %v", result)
	}
}

func TestLatencyAwarePooledKeysEmptyCandidates(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	result := latencyAwarePooledKeys(nil, cfg)
	if result != nil {
		t.Fatalf("expected nil for empty candidates, got %v", result)
	}
}

func TestLatencyAwarePooledKeySelectionIncludesPoolMetadata(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	for i := 0; i < 5; i++ {
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("medium", 500*time.Millisecond, cfg)
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
	}

	candidates := []string{"fast", "medium", "slow", "unknown"}
	sel := latencyAwarePooledKeySelection(candidates, cfg)

	if sel.Mode != "pool" {
		t.Fatalf("expected mode=pool, got %q", sel.Mode)
	}
	if sel.PreferredPool != "hot" {
		t.Fatalf("expected preferred pool=hot on first call, got %q", sel.PreferredPool)
	}
	if sel.ActualPool != "hot" {
		t.Fatalf("expected actual pool=hot, got %q", sel.ActualPool)
	}
	if sel.Fallback {
		t.Fatal("expected no fallback on first call")
	}
	if sel.KnownCount != 3 {
		t.Fatalf("expected known=3, got %d", sel.KnownCount)
	}
	if sel.UnknownCount != 1 {
		t.Fatalf("expected unknown=1, got %d", sel.UnknownCount)
	}
	if sel.CandidateCount != 4 {
		t.Fatalf("expected candidate=4, got %d", sel.CandidateCount)
	}
	if sel.HotCount < 1 {
		t.Fatalf("expected hot pool >= 1, got %d", sel.HotCount)
	}
	if sel.HotWeight != 7 || sel.WarmWeight != 2 || sel.ExploreWeight != 1 {
		t.Fatalf("expected reduced weights 7/2/1, got %d/%d/%d", sel.HotWeight, sel.WarmWeight, sel.ExploreWeight)
	}
	if sel.Cycle != 10 {
		t.Fatalf("expected cycle=10, got %d", sel.Cycle)
	}
	if sel.Phase != 0 {
		t.Fatalf("expected phase=0 on first call, got %d", sel.Phase)
	}
	if len(sel.Keys) == 0 {
		t.Fatal("expected non-empty keys")
	}
	if sel.Keys[0] != "fast" {
		t.Fatalf("expected first key=fast in hot phase, got %q", sel.Keys[0])
	}
	if sel.HotPoolPercent != 30 || sel.WarmPoolPercent != 80 {
		t.Fatalf("expected pool split 30/80, got %d/%d", sel.HotPoolPercent, sel.WarmPoolPercent)
	}
}

func TestLatencyAwarePooledKeySelectionDisabledPoolUsesEWMAReason(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2
	cfg.LatencyAwarePoolEnabled = false

	for i := 0; i < 3; i++ {
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("medium", 500*time.Millisecond, cfg)
	}

	sel := latencyAwarePooledKeySelection([]string{"slow", "unknown", "fast", "medium"}, cfg)
	if sel.Mode != "ewma" {
		t.Fatalf("expected mode=ewma, got %q", sel.Mode)
	}
	if sel.PreferredPool != "ewma" {
		t.Fatalf("expected preferred pool=ewma, got %q", sel.PreferredPool)
	}
	if sel.Reason != "pool_disabled" {
		t.Fatalf("expected reason=pool_disabled, got %q", sel.Reason)
	}
	if len(sel.Keys) != 3 {
		t.Fatalf("expected 3 ranked keys, got %d: %v", len(sel.Keys), sel.Keys)
	}
	if sel.Keys[0] != "fast" || sel.Keys[1] != "medium" || sel.Keys[2] != "slow" {
		t.Fatalf("expected EWMA order fast/medium/slow, got %v", sel.Keys)
	}
	if sel.KnownCount != 3 || sel.UnknownCount != 1 {
		t.Fatalf("expected known=3 unknown=1, got known=%d unknown=%d", sel.KnownCount, sel.UnknownCount)
	}
}

func TestLatencyAwarePooledKeySelectionFallbackWhenPreferredPoolEmpty(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2
	cfg.LatencyAwareHotSelectionPercent = 0
	cfg.LatencyAwareWarmSelectionPercent = 1
	cfg.LatencyAwareExploreSelectionPercent = 0

	recordUpstreamLatencySample("only", 100*time.Millisecond, cfg)
	recordUpstreamLatencySample("only", 150*time.Millisecond, cfg)

	sel := latencyAwarePooledKeySelection([]string{"only", "unknown"}, cfg)
	if sel.Mode != "pool" {
		t.Fatalf("expected mode=pool, got %q", sel.Mode)
	}
	if sel.PreferredPool != "warm" {
		t.Fatalf("expected preferred pool=warm, got %q", sel.PreferredPool)
	}
	if !sel.Fallback {
		t.Fatal("expected fallback when preferred warm pool is empty")
	}
	if sel.ActualPool != "hot" {
		t.Fatalf("expected actual pool=hot, got %q", sel.ActualPool)
	}
	if len(sel.Keys) == 0 || sel.Keys[0] != "only" {
		t.Fatalf("expected only key first after fallback, got %v", sel.Keys)
	}
}

func TestLatencyAwarePooledKeySelectionNoKnownKeys(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	sel := latencyAwarePooledKeySelection([]string{"a", "b", "c"}, cfg)
	if sel.Mode != "none" {
		t.Fatalf("expected mode=none, got %q", sel.Mode)
	}
	if sel.Reason != "no_known_keys" {
		t.Fatalf("expected reason=no_known_keys, got %q", sel.Reason)
	}
	if sel.KnownCount != 0 {
		t.Fatalf("expected known=0, got %d", sel.KnownCount)
	}
	if sel.Keys != nil {
		t.Fatalf("expected nil keys, got %v", sel.Keys)
	}
}

func TestAcquireLatencyAwareKeyRecordsPoolSelectionDetail(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	systemUpstreamRuntimeStore = &upstreamRuntimeStore{}

	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	for i := 0; i < 5; i++ {
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("medium", 500*time.Millisecond, cfg)
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
	}

	sched := scheduler.NewScheduler(nil)
	ctx := context.Background()
	if err := sched.AddKey(ctx, "fast", 1); err != nil {
		t.Fatalf("AddKey fast: %v", err)
	}
	if err := sched.AddKey(ctx, "medium", 1); err != nil {
		t.Fatalf("AddKey medium: %v", err)
	}
	if err := sched.AddKey(ctx, "slow", 1); err != nil {
		t.Fatalf("AddKey slow: %v", err)
	}

	gw := NewGateway(sched, nil, nil)
	key, ok, err := gw.acquireLatencyAwareKey(ctx, cfg, 3, "test.pool", nil)
	if err != nil {
		t.Fatalf("acquireLatencyAwareKey: %v", err)
	}
	if !ok || key == "" {
		t.Fatal("expected to acquire a key")
	}

	snap := systemUpstreamRuntimeStore.snapshot(nil)
	if len(snap.RecentEvents) == 0 {
		t.Fatal("expected runtime events")
	}
	last := snap.RecentEvents[len(snap.RecentEvents)-1]
	if last.Stage != "key_selected" {
		t.Fatalf("expected stage=key_selected, got %q", last.Stage)
	}
	if !strings.Contains(last.Detail, "Hot/Warm/Explore") {
		t.Fatalf("expected detail to contain Hot/Warm/Explore, got %q", last.Detail)
	}
	if !strings.Contains(last.Detail, "preferred=") {
		t.Fatalf("expected detail to contain preferred=, got %q", last.Detail)
	}
	if !strings.Contains(last.Detail, "phase=") {
		t.Fatalf("expected detail to contain phase=, got %q", last.Detail)
	}
	if !strings.Contains(last.RawDetail, "preferred_pool=") {
		t.Fatalf("expected rawDetail to contain preferred_pool=, got %q", last.RawDetail)
	}
	if !strings.Contains(last.RawDetail, "pools hot=") {
		t.Fatalf("expected rawDetail to contain pools hot=, got %q", last.RawDetail)
	}
	if !strings.Contains(last.RawDetail, "mode=pool") {
		t.Fatalf("expected rawDetail to contain mode=pool, got %q", last.RawDetail)
	}
}

func TestAcquireLatencyAwareKeyRecordsNoKnownSkip(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	systemUpstreamRuntimeStore = &upstreamRuntimeStore{}

	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	sched := scheduler.NewScheduler(nil)
	ctx := context.Background()
	if err := sched.AddKey(ctx, "a", 1); err != nil {
		t.Fatalf("AddKey a: %v", err)
	}
	if err := sched.AddKey(ctx, "b", 1); err != nil {
		t.Fatalf("AddKey b: %v", err)
	}

	gw := NewGateway(sched, nil, nil)
	key, ok, err := gw.acquireLatencyAwareKey(ctx, cfg, 3, "test.skip", nil)
	if err != nil {
		t.Fatalf("acquireLatencyAwareKey: %v", err)
	}
	if ok || key != "" {
		t.Fatalf("expected no key acquired, got ok=%v key=%q", ok, key)
	}

	snap := systemUpstreamRuntimeStore.snapshot(nil)
	if len(snap.RecentEvents) == 0 {
		t.Fatal("expected runtime events")
	}
	last := snap.RecentEvents[len(snap.RecentEvents)-1]
	if last.Stage != "latency_pool_skipped" {
		t.Fatalf("expected stage=latency_pool_skipped, got %q", last.Stage)
	}
	if !strings.Contains(last.Detail, "no_known_keys") {
		t.Fatalf("expected detail to contain no_known_keys, got %q", last.Detail)
	}
	if !strings.Contains(last.RawDetail, "reason=no_known_keys") {
		t.Fatalf("expected rawDetail to contain reason=no_known_keys, got %q", last.RawDetail)
	}
	if last.Success {
		t.Fatal("expected success=false for skipped event")
	}
}

func TestAcquireLatencyAwareKeyRecordsEWMASelectionDetail(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	systemUpstreamRuntimeStore = &upstreamRuntimeStore{}

	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2
	cfg.LatencyAwarePoolEnabled = false

	for i := 0; i < 3; i++ {
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
	}

	sched := scheduler.NewScheduler(nil)
	ctx := context.Background()
	if err := sched.AddKey(ctx, "slow", 1); err != nil {
		t.Fatalf("AddKey slow: %v", err)
	}
	if err := sched.AddKey(ctx, "fast", 1); err != nil {
		t.Fatalf("AddKey fast: %v", err)
	}

	gw := NewGateway(sched, nil, nil)
	key, ok, err := gw.acquireLatencyAwareKey(ctx, cfg, 3, "test.ewma", nil)
	if err != nil {
		t.Fatalf("acquireLatencyAwareKey: %v", err)
	}
	if !ok || key != "fast" {
		t.Fatalf("expected fast acquired through EWMA, got ok=%v key=%q", ok, key)
	}

	snap := systemUpstreamRuntimeStore.snapshot(nil)
	if len(snap.RecentEvents) == 0 {
		t.Fatal("expected runtime events")
	}
	last := snap.RecentEvents[len(snap.RecentEvents)-1]
	if last.Stage != "key_selected" {
		t.Fatalf("expected stage=key_selected, got %q", last.Stage)
	}
	if !strings.Contains(last.Detail, "pool=ewma") || !strings.Contains(last.Detail, "reason=pool_disabled") {
		t.Fatalf("expected EWMA detail with pool_disabled, got %q", last.Detail)
	}
	if !strings.Contains(last.RawDetail, "mode=ewma") || !strings.Contains(last.RawDetail, "reason=pool_disabled") {
		t.Fatalf("expected EWMA rawDetail, got %q", last.RawDetail)
	}
	if strings.Contains(last.RawDetail, "phase=1/0") {
		t.Fatalf("unexpected invalid EWMA phase in rawDetail: %q", last.RawDetail)
	}
}

func TestAcquireLatencyAwareKeyRecordsPoolExhausted(t *testing.T) {
	resetUpstreamLatencySamplesForTest()
	systemUpstreamRuntimeStore = &upstreamRuntimeStore{}

	cfg := models.DefaultSystemConfig()
	cfg.LatencyAwareMinSamples = 2

	for i := 0; i < 3; i++ {
		recordUpstreamLatencySample("fast", 100*time.Millisecond, cfg)
		recordUpstreamLatencySample("slow", 2*time.Second, cfg)
	}

	sched := scheduler.NewScheduler(nil)
	ctx := context.Background()
	if err := sched.AddKey(ctx, "fast", 1); err != nil {
		t.Fatalf("AddKey fast: %v", err)
	}
	if err := sched.AddKey(ctx, "slow", 1); err != nil {
		t.Fatalf("AddKey slow: %v", err)
	}

	gw := NewGateway(sched, nil, nil)
	exclude := map[string]struct{}{"fast": {}, "slow": {}}
	key, ok, err := gw.acquireLatencyAwareKey(ctx, cfg, 3, "test.exhausted", exclude)
	if err != nil {
		t.Fatalf("acquireLatencyAwareKey: %v", err)
	}
	if ok || key != "" {
		t.Fatalf("expected no key acquired, got ok=%v key=%q", ok, key)
	}

	snap := systemUpstreamRuntimeStore.snapshot(nil)
	if len(snap.RecentEvents) == 0 {
		t.Fatal("expected runtime events")
	}
	last := snap.RecentEvents[len(snap.RecentEvents)-1]
	if last.Stage != "latency_pool_exhausted" {
		t.Fatalf("expected stage=latency_pool_exhausted, got %q", last.Stage)
	}
	if last.Success {
		t.Fatal("expected success=false for exhausted event")
	}
	if !strings.Contains(last.Detail, "候选全部不可用") {
		t.Fatalf("expected exhausted detail, got %q", last.Detail)
	}
	if !strings.Contains(last.RawDetail, "mode=pool") || !strings.Contains(last.RawDetail, "pools hot=") {
		t.Fatalf("expected pool rawDetail, got %q", last.RawDetail)
	}
}
