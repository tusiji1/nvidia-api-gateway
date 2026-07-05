package gateway

import (
	"context"
	"io"
	"net/http"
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
	if !cfg.HedgedRequestsEnabled || cfg.HedgedRequestDelayMs <= 0 || g == nil || g.scheduler == nil {
		resp, reader, cancel, retry, err := g.openUpstreamStream(ctx, cfg, key, body, operation, affinityID)
		return upstreamStreamOpenResult{Key: key, Resp: resp, Reader: reader, Cancel: cancel, Retry: retry, Err: err}
	}

	type attempt struct {
		key    string
		cancel context.CancelFunc
	}

	resultCh := make(chan upstreamStreamOpenResult, 2)
	attempts := map[string]attempt{}
	startAttempt := func(attemptKey string) {
		attemptCtx, cancel := context.WithCancel(ctx)
		attempts[attemptKey] = attempt{key: attemptKey, cancel: cancel}
		go func() {
			resp, reader, upstreamCancel, retry, err := g.openUpstreamStream(attemptCtx, cfg, attemptKey, body, operation, affinityID)
			resultCh <- upstreamStreamOpenResult{Key: attemptKey, Resp: resp, Reader: reader, Cancel: upstreamCancel, Retry: retry, Err: err}
		}()
	}

	startAttempt(key)
	timer := time.NewTimer(time.Duration(cfg.HedgedRequestDelayMs) * time.Millisecond)
	defer timer.Stop()

	startedHedge := false
	pending := 1
	var firstFailure *upstreamStreamOpenResult

	cleanupLosers := func(winner string) {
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
			if firstFailure == nil {
				copyResult := res
				firstFailure = &copyResult
			}
			if pending == 0 {
				if firstFailure != nil {
					return *firstFailure
				}
				return res
			}
		case <-timer.C:
			if startedHedge {
				continue
			}
			startedHedge = true
			exclude := map[string]struct{}{key: {}}
			hedgeKey, err := g.acquireAlternateKey(ctx, cfg, cfg.MaxConcurrency, operation, exclude)
			if err != nil || hedgeKey == "" {
				continue
			}
			recordUpstreamRuntimeEvent(operation, "hedge_started", hedgeKey, true, 0, "主请求等待首段超出延迟阈值，已并发启动备用 NVIDIA 官方 Key")
			startAttempt(hedgeKey)
			pending++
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
