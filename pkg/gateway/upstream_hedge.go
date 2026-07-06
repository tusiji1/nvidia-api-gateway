package gateway

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"nvidia-api-gateway/pkg/models"
)

type upstreamStreamOpenResult struct {
	Key    string
	Resp   *http.Response
	Reader io.Reader
	Cancel context.CancelFunc
	Retry  bool
	Err    error
}

func (g *Gateway) openUpstreamStreamMaybeHedged(ctx context.Context, cfg models.SystemConfig, key string, body []byte, operation, affinityID string) upstreamStreamOpenResult {
	cfg = models.NormalizeSystemConfig(cfg)
	if !cfg.HedgedRequestsEnabled || g == nil || g.scheduler == nil {
		resp, reader, cancel, retry, err := g.openUpstreamStream(ctx, cfg, key, body, operation, affinityID)
		return upstreamStreamOpenResult{Key: key, Resp: resp, Reader: reader, Cancel: cancel, Retry: retry, Err: err}
	}

	type attempt struct {
		key    string
		cancel context.CancelFunc
	}

	maxParallel := cfg.HedgedRequestMaxParallel
	if maxParallel < 2 {
		maxParallel = models.DefaultHedgedRequestMaxParallel
	}
	if maxParallel > 5 {
		maxParallel = 5
	}
	resultCh := make(chan upstreamStreamOpenResult, maxParallel)
	attempts := map[string]attempt{}
	startAttempt := func(attemptKey string) {
		attemptCtx, cancel := context.WithCancel(ctx)
		attempts[attemptKey] = attempt{key: attemptKey, cancel: cancel}
		go func() {
			resp, reader, upstreamCancel, retry, err := g.openUpstreamStream(attemptCtx, cfg, attemptKey, body, operation, affinityID)
			resultCh <- upstreamStreamOpenResult{Key: attemptKey, Resp: resp, Reader: reader, Cancel: upstreamCancel, Retry: retry, Err: err}
		}()
	}
	startAlternate := func(exclude map[string]struct{}, detail string) bool {
		hedgeKey, err := g.acquireAlternateKey(ctx, cfg, cfg.MaxConcurrency, operation, exclude)
		if err != nil || hedgeKey == "" {
			return false
		}
		exclude[hedgeKey] = struct{}{}
		recordUpstreamRuntimeEvent(operation, "hedge_started", hedgeKey, true, 0, detail)
		startAttempt(hedgeKey)
		return true
	}

	startAttempt(key)
	pending := 1
	exclude := map[string]struct{}{key: {}}
	dynamicWindow := cfg.HedgedRequestMode == models.HedgedRequestModeDynamicWindow
	var timer *time.Timer
	if dynamicWindow {
		snapshot := dynamicHedgeLatencyWindowSnapshot(cfg)
		if snapshot.ShouldHedge {
			detail := "动态窗口检测到慢首段，已立即并发启动备用 NVIDIA 官方 Key；samples=" + strconv.Itoa(snapshot.SampleCount) + " slow=" + strconv.Itoa(snapshot.SlowCount) + " maxMs=" + strconv.FormatInt(snapshot.MaxMs, 10) + " thresholdMs=" + strconv.Itoa(snapshot.ThresholdMs) + " windowSec=" + strconv.Itoa(snapshot.WindowSec)
			for pending < maxParallel && startAlternate(exclude, detail) {
				pending++
			}
		}
	} else if cfg.HedgedRequestDelayMs > 0 {
		timer = time.NewTimer(time.Duration(cfg.HedgedRequestDelayMs) * time.Millisecond)
		defer timer.Stop()
	}

	startedHedge := false
	var firstFailure *upstreamStreamOpenResult
	completedFailures := make([]upstreamStreamOpenResult, 0, maxParallel)
	releaseNonReturned := func(results []upstreamStreamOpenResult, returnedKey string) {
		for _, res := range results {
			if res.Key == "" || res.Key == returnedKey {
				continue
			}
			if res.Resp != nil && res.Resp.Body != nil {
				_ = res.Resp.Body.Close()
			}
			if res.Cancel != nil {
				res.Cancel()
			}
			_ = g.scheduler.ReleaseKey(context.Background(), res.Key)
		}
	}

	cleanupLosers := func(winner string) {
		releaseNonReturned(completedFailures, winner)
		for attemptKey, item := range attempts {
			if attemptKey == winner {
				continue
			}
			item.cancel()
		}
		remaining := pending - 1
		if remaining <= 0 {
			return
		}
		go func() {
			for i := 0; i < remaining; i++ {
				res := <-resultCh
				if res.Resp != nil && res.Resp.Body != nil {
					_ = res.Resp.Body.Close()
				}
				if res.Cancel != nil {
					res.Cancel()
				}
				if res.Key != "" && res.Key != winner {
					_ = g.scheduler.ReleaseKey(context.Background(), res.Key)
				}
			}
		}()
	}

	for pending > 0 {
		select {
		case res := <-resultCh:
			pending--
			if res.Err == nil && !res.Retry && res.Resp != nil {
				cleanupLosers(res.Key)
				return res
			}
			completedFailures = append(completedFailures, res)
			if firstFailure == nil {
				copyResult := res
				firstFailure = &copyResult
			}
			if pending == 0 {
				if firstFailure != nil {
					releaseNonReturned(completedFailures, firstFailure.Key)
					return *firstFailure
				}
				return res
			}
		case <-timerChan(timer):
			if startedHedge {
				continue
			}
			startedHedge = true
			if startAlternate(exclude, "主请求等待首段超出延迟阈值，已并发启动备用 NVIDIA 官方 Key") {
				pending++
			}
		case <-ctx.Done():
			for _, item := range attempts {
				item.cancel()
			}
			return upstreamStreamOpenResult{Key: key, Err: ctx.Err()}
		}
	}
	if firstFailure != nil {
		return *firstFailure
	}
	return upstreamStreamOpenResult{Key: key}
}

func timerChan(timer *time.Timer) <-chan time.Time {
	if timer == nil {
		return nil
	}
	return timer.C
}
