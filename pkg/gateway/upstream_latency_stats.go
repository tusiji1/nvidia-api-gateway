package gateway

import (
	"sort"
	"strings"
	"sync"
	"time"

	"nvidia-api-gateway/pkg/models"
)

type upstreamLatencyRecord struct {
	Samples   int
	EWMAMs    float64
	UpdatedAt time.Time
}

type upstreamLatencyStore struct {
	mu    sync.Mutex
	items map[string]upstreamLatencyRecord
}

var systemUpstreamLatencyStore = &upstreamLatencyStore{items: map[string]upstreamLatencyRecord{}}

func recordUpstreamLatencySample(key string, elapsed time.Duration, cfg models.SystemConfig) {
	key = strings.TrimSpace(key)
	if key == "" || elapsed <= 0 {
		return
	}
	cfg = models.NormalizeSystemConfig(cfg)
	alpha := float64(cfg.LatencyAwareEwmaAlpha) / 100
	if alpha <= 0 || alpha > 1 {
		alpha = float64(models.DefaultLatencyAwareEwmaAlpha) / 100
	}
	value := float64(elapsed.Milliseconds())
	systemUpstreamLatencyStore.mu.Lock()
	defer systemUpstreamLatencyStore.mu.Unlock()
	record := systemUpstreamLatencyStore.items[key]
	if record.Samples == 0 || record.EWMAMs <= 0 {
		record.EWMAMs = value
	} else {
		record.EWMAMs = alpha*value + (1-alpha)*record.EWMAMs
	}
	record.Samples++
	record.UpdatedAt = time.Now()
	systemUpstreamLatencyStore.items[key] = record
}

func latencyAwareRankedKeys(keys []string, cfg models.SystemConfig) []string {
	if len(keys) == 0 {
		return nil
	}
	cfg = models.NormalizeSystemConfig(cfg)
	minSamples := cfg.LatencyAwareMinSamples
	if minSamples <= 0 {
		minSamples = models.DefaultLatencyAwareMinSamples
	}
	type rankedKey struct {
		key     string
		samples int
		ewma    float64
		known   bool
		index   int
	}
	ranked := make([]rankedKey, 0, len(keys))
	systemUpstreamLatencyStore.mu.Lock()
	for i, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		record := systemUpstreamLatencyStore.items[key]
		known := record.Samples >= minSamples && record.EWMAMs > 0
		if !known {
			continue
		}
		ranked = append(ranked, rankedKey{
			key:     key,
			samples: record.Samples,
			ewma:    record.EWMAMs,
			known:   known,
			index:   i,
		})
	}
	systemUpstreamLatencyStore.mu.Unlock()
	sort.SliceStable(ranked, func(i, j int) bool {
		left := ranked[i]
		right := ranked[j]
		if left.known != right.known {
			return left.known
		}
		if left.known && right.known && left.ewma != right.ewma {
			return left.ewma < right.ewma
		}
		return left.index < right.index
	})
	out := make([]string, 0, len(ranked))
	for _, item := range ranked {
		out = append(out, item.key)
	}
	return out
}

func resetUpstreamLatencySamplesForTest() {
	systemUpstreamLatencyStore.mu.Lock()
	defer systemUpstreamLatencyStore.mu.Unlock()
	systemUpstreamLatencyStore.items = map[string]upstreamLatencyRecord{}
}
