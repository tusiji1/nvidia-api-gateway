package gateway

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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

type hedgeLatencySample struct {
	At        time.Time
	ElapsedMs int64
}

type hedgeLatencyWindowStore struct {
	mu      sync.Mutex
	samples []hedgeLatencySample
}

type hedgeLatencyWindowSnapshot struct {
	ShouldHedge bool
	Reason      string
	SampleCount int
	SlowCount   int
	MaxMs       int64
	ThresholdMs int
	WindowSec   int
}

var systemUpstreamLatencyStore = &upstreamLatencyStore{items: map[string]upstreamLatencyRecord{}}
var systemHedgeLatencyWindowStore = &hedgeLatencyWindowStore{}

// latencyAwarePoolCounter 用于 Hot/Warm/Explore 轮转节奏控制。
// 具体节奏由 SystemConfig 里的 Hot/Warm/Explore 权重决定。
var latencyAwarePoolCounter atomic.Int64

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
	recordHedgeLatencyWindowSample(elapsed, cfg)
}

func recordHedgeLatencyWindowSample(elapsed time.Duration, cfg models.SystemConfig) {
	if elapsed <= 0 {
		return
	}
	cfg = models.NormalizeSystemConfig(cfg)
	window := time.Duration(cfg.HedgedRequestWindowSec) * time.Second
	if window <= 0 {
		window = time.Duration(models.DefaultHedgedRequestWindowSec) * time.Second
	}
	now := time.Now()
	cutoff := now.Add(-window)
	systemHedgeLatencyWindowStore.mu.Lock()
	defer systemHedgeLatencyWindowStore.mu.Unlock()
	kept := systemHedgeLatencyWindowStore.samples[:0]
	for _, sample := range systemHedgeLatencyWindowStore.samples {
		if sample.At.After(cutoff) || sample.At.Equal(cutoff) {
			kept = append(kept, sample)
		}
	}
	kept = append(kept, hedgeLatencySample{At: now, ElapsedMs: elapsed.Milliseconds()})
	systemHedgeLatencyWindowStore.samples = kept
}

func dynamicHedgeLatencyWindowSnapshot(cfg models.SystemConfig) hedgeLatencyWindowSnapshot {
	cfg = models.NormalizeSystemConfig(cfg)
	threshold := cfg.HedgedRequestSlowThresholdMs
	if threshold <= 0 {
		threshold = models.DefaultHedgedRequestSlowThresholdMs
	}
	windowSec := cfg.HedgedRequestWindowSec
	if windowSec <= 0 {
		windowSec = models.DefaultHedgedRequestWindowSec
	}
	minSamples := cfg.HedgedRequestWindowMinSamples
	if minSamples <= 0 {
		minSamples = models.DefaultHedgedRequestWindowMinSamples
	}
	snapshot := hedgeLatencyWindowSnapshot{
		Reason:      "window_fast",
		ThresholdMs: threshold,
		WindowSec:   windowSec,
	}
	cutoff := time.Now().Add(-time.Duration(windowSec) * time.Second)
	systemHedgeLatencyWindowStore.mu.Lock()
	defer systemHedgeLatencyWindowStore.mu.Unlock()
	kept := systemHedgeLatencyWindowStore.samples[:0]
	for _, sample := range systemHedgeLatencyWindowStore.samples {
		if sample.At.Before(cutoff) {
			continue
		}
		kept = append(kept, sample)
		snapshot.SampleCount++
		if sample.ElapsedMs > snapshot.MaxMs {
			snapshot.MaxMs = sample.ElapsedMs
		}
		if sample.ElapsedMs > int64(threshold) {
			snapshot.SlowCount++
		}
	}
	systemHedgeLatencyWindowStore.samples = kept
	if snapshot.SampleCount < minSamples {
		snapshot.Reason = "insufficient_window_samples"
		return snapshot
	}
	if snapshot.SlowCount > 0 {
		snapshot.ShouldHedge = true
		snapshot.Reason = "window_has_slow_sample"
	}
	return snapshot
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
	systemHedgeLatencyWindowStore.mu.Lock()
	systemHedgeLatencyWindowStore.samples = nil
	systemHedgeLatencyWindowStore.mu.Unlock()
	latencyAwarePoolCounter.Store(0)
}

// latencyAwarePoolSelection 包含 latency-aware 号池选择的完整元数据，
// 供 acquireLatencyAwareKey 写入 runtime event detail/rawDetail。
type latencyAwarePoolSelection struct {
	Keys            []string // 最终排序后的候选列表
	Mode            string   // "pool", "ewma", "none"
	PreferredPool   string   // "hot", "warm", "explore", "ewma", "none"
	ActualPool      string   // 如果 preferred pool 空而 fallback，记录实际第一池
	Fallback        bool     // preferred pool 为空，回退到其他池
	Reason          string   // pool_disabled / no_known_keys / no_candidates / ""
	Counter         int64    // 当前 atomic counter 值
	Phase           int64    // 当前 phase（counter % total）
	Cycle           int64    // 权重总和（即 cycle 周期）
	CandidateCount  int      // 所有候选 key 数量
	KnownCount      int      // 有足够样本的 key 数量
	UnknownCount    int      // 样本不足的 key 数量
	HotCount        int      // Hot 池大小
	WarmCount       int      // Warm 池大小
	ExploreCount    int      // Explore 池大小（unknown + coldKnown）
	HotWeight       int      // 约分后 Hot 选择权重
	WarmWeight      int      // 约分后 Warm 选择权重
	ExploreWeight   int      // 约分后 Explore 选择权重
	HotPoolPercent  int      // Hot 池切分百分比配置
	WarmPoolPercent int      // Warm 池切分百分比配置
}

func latencyAwarePooledKeySelection(keys []string, cfg models.SystemConfig) latencyAwarePoolSelection {
	sel := latencyAwarePoolSelection{CandidateCount: len(keys)}
	if len(keys) == 0 {
		sel.Mode = "none"
		sel.PreferredPool = "none"
		sel.Reason = "no_candidates"
		return sel
	}
	cfg = models.NormalizeSystemConfig(cfg)

	if !cfg.LatencyAwarePoolEnabled {
		ranked := latencyAwareRankedKeys(keys, cfg)
		knownCount, unknownCount := latencyAwareKnownUnknownCounts(keys, cfg)
		sel.Keys = ranked
		sel.Mode = "ewma"
		sel.PreferredPool = "ewma"
		sel.ActualPool = "ewma"
		sel.Reason = "pool_disabled"
		sel.KnownCount = knownCount
		sel.UnknownCount = unknownCount
		sel.HotPoolPercent = cfg.LatencyAwareHotPoolPercent
		sel.WarmPoolPercent = cfg.LatencyAwareWarmPoolPercent
		return sel
	}

	minSamples := cfg.LatencyAwareMinSamples
	if minSamples <= 0 {
		minSamples = models.DefaultLatencyAwareMinSamples
	}

	type keyedEWMA struct {
		key  string
		ewma float64
		idx  int
	}

	known := make([]keyedEWMA, 0, len(keys))
	unknown := make([]keyedEWMA, 0, len(keys))

	systemUpstreamLatencyStore.mu.Lock()
	for i, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		record := systemUpstreamLatencyStore.items[key]
		if record.Samples >= minSamples && record.EWMAMs > 0 {
			known = append(known, keyedEWMA{key: key, ewma: record.EWMAMs, idx: i})
		} else {
			unknown = append(unknown, keyedEWMA{key: key, ewma: 0, idx: i})
		}
	}
	systemUpstreamLatencyStore.mu.Unlock()

	sel.KnownCount = len(known)
	sel.UnknownCount = len(unknown)

	if len(known) == 0 {
		sel.Mode = "none"
		sel.PreferredPool = "none"
		sel.Reason = "no_known_keys"
		return sel
	}

	sort.SliceStable(known, func(i, j int) bool {
		return known[i].ewma < known[j].ewma
	})

	knownLen := len(known)
	hotPoolPercent := cfg.LatencyAwareHotPoolPercent
	if hotPoolPercent <= 0 {
		hotPoolPercent = models.DefaultLatencyAwareHotPoolPercent
	}
	warmPoolPercent := cfg.LatencyAwareWarmPoolPercent
	if warmPoolPercent <= 0 {
		warmPoolPercent = models.DefaultLatencyAwareWarmPoolPercent
	}
	sel.HotPoolPercent = hotPoolPercent
	sel.WarmPoolPercent = warmPoolPercent

	hotEnd := (knownLen*hotPoolPercent + 99) / 100
	if hotEnd < 1 {
		hotEnd = 1
	}
	if hotEnd > knownLen {
		hotEnd = knownLen
	}
	warmEnd := knownLen * warmPoolPercent / 100
	if warmEnd <= hotEnd {
		warmEnd = hotEnd + 1
	}
	if warmEnd > knownLen {
		warmEnd = knownLen
	}

	hot := known[:hotEnd]
	warm := known[hotEnd:warmEnd]
	coldKnown := known[warmEnd:]

	explore := make([]keyedEWMA, 0, len(unknown)+len(coldKnown))
	explore = append(explore, unknown...)
	explore = append(explore, coldKnown...)

	sel.HotCount = len(hot)
	sel.WarmCount = len(warm)
	sel.ExploreCount = len(explore)

	hotWeight := cfg.LatencyAwareHotSelectionPercent
	warmWeight := cfg.LatencyAwareWarmSelectionPercent
	exploreWeight := cfg.LatencyAwareExploreSelectionPercent
	if hotWeight < 0 {
		hotWeight = 0
	}
	if warmWeight < 0 {
		warmWeight = 0
	}
	if exploreWeight < 0 {
		exploreWeight = 0
	}
	total := int64(hotWeight + warmWeight + exploreWeight)
	if total <= 0 {
		hotWeight = models.DefaultLatencyAwareHotSelectionPercent
		warmWeight = models.DefaultLatencyAwareWarmSelectionPercent
		exploreWeight = models.DefaultLatencyAwareExploreSelectionPercent
		total = int64(hotWeight + warmWeight + exploreWeight)
	}
	if divisor := gcdPositiveInts(hotWeight, warmWeight, exploreWeight); divisor > 1 {
		hotWeight /= divisor
		warmWeight /= divisor
		exploreWeight /= divisor
		total = int64(hotWeight + warmWeight + exploreWeight)
	}
	sel.HotWeight = hotWeight
	sel.WarmWeight = warmWeight
	sel.ExploreWeight = exploreWeight
	sel.Cycle = total

	n := latencyAwarePoolCounter.Add(1)
	phase := (n - 1) % total
	sel.Counter = n
	sel.Phase = phase

	var primary, secondary, tertiary []keyedEWMA
	switch {
	case phase < int64(hotWeight) && hotWeight > 0:
		primary, secondary, tertiary = hot, warm, explore
		sel.PreferredPool = "hot"
	case phase < int64(hotWeight+warmWeight) && warmWeight > 0:
		primary, secondary, tertiary = warm, hot, explore
		sel.PreferredPool = "warm"
	default:
		primary, secondary, tertiary = explore, hot, warm
		sel.PreferredPool = "explore"
	}

	rotate := func(pool []keyedEWMA) []string {
		if len(pool) == 0 {
			return nil
		}
		offset := int(n) % len(pool)
		out := make([]string, 0, len(pool))
		for i := 0; i < len(pool); i++ {
			out = append(out, pool[(offset+i)%len(pool)].key)
		}
		return out
	}

	seen := make(map[string]struct{}, len(keys))
	result := make([]string, 0, len(keys))
	addPool := func(pool []keyedEWMA) {
		rotated := rotate(pool)
		for _, k := range rotated {
			if _, ok := seen[k]; !ok {
				seen[k] = struct{}{}
				result = append(result, k)
			}
		}
	}

	if len(primary) == 0 {
		sel.Fallback = true
		addPool(hot)
		addPool(warm)
		addPool(explore)
		// 记录实际第一池
		if len(hot) > 0 {
			sel.ActualPool = "hot"
		} else if len(warm) > 0 {
			sel.ActualPool = "warm"
		} else if len(explore) > 0 {
			sel.ActualPool = "explore"
		}
	} else {
		addPool(primary)
		addPool(secondary)
		addPool(tertiary)
		sel.ActualPool = sel.PreferredPool
	}

	sel.Keys = result
	sel.Mode = "pool"
	return sel
}

// latencyAwarePooledKeys 将 candidates 按 Hot/Warm/Explore 分层，返回一个有序列表供
// acquireLatencyAwareKey 按序 TryAcquire。
//
// 分层规则：
//   - known：样本数 >= LatencyAwareMinSamples 且 EWMA > 0，按 EWMA 升序排列。
//   - unknown：样本不足或无 EWMA 的 key，保持候选原始顺序。
//   - 如果没有 known key，返回 nil，让调用方回退原始 weighted round robin。
//
// known 进一步分层（切分点由 cfg.LatencyAwareHotPoolPercent / WarmPoolPercent 控制）：
//   - Hot pool：EWMA 最快的前 HotPoolPercent%，至少 1 把。
//   - Warm pool：接下来的 key，直到 known 的 WarmPoolPercent%。
//   - Cold known：known 剩余部分。
//   - Explore pool：unknown + Cold known。
//
// 选择节奏（基于 atomic counter，按权重总和求模）：
//   - phase < hotWeight：优先 Hot pool
//   - phase < hotWeight+warmWeight：优先 Warm pool
//   - 否则：优先 Explore pool
//
// 目标池为空时按 Hot -> Warm -> Explore fallback。
// 池内使用 counter 对池长度取模做轻量轮转。
// 返回列表：优先池在前，随后补齐其他池，不重复 key。
//
// 如果 cfg.LatencyAwarePoolEnabled 为 false，回到纯 EWMA 排序（latencyAwareRankedKeys）。
func latencyAwarePooledKeys(keys []string, cfg models.SystemConfig) []string {
	return latencyAwarePooledKeySelection(keys, cfg).Keys
}

func latencyAwareKnownUnknownCounts(keys []string, cfg models.SystemConfig) (int, int) {
	minSamples := cfg.LatencyAwareMinSamples
	if minSamples <= 0 {
		minSamples = models.DefaultLatencyAwareMinSamples
	}
	known, unknown := 0, 0
	systemUpstreamLatencyStore.mu.Lock()
	defer systemUpstreamLatencyStore.mu.Unlock()
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		record := systemUpstreamLatencyStore.items[key]
		if record.Samples >= minSamples && record.EWMAMs > 0 {
			known++
		} else {
			unknown++
		}
	}
	return known, unknown
}

func gcdPositiveInts(values ...int) int {
	gcd := 0
	for _, value := range values {
		if value <= 0 {
			continue
		}
		if gcd == 0 {
			gcd = value
			continue
		}
		gcd = gcdInt(gcd, value)
	}
	if gcd == 0 {
		return 1
	}
	return gcd
}

func gcdInt(a, b int) int {
	if a < 0 {
		a = -a
	}
	if b < 0 {
		b = -b
	}
	for b != 0 {
		a, b = b, a%b
	}
	if a == 0 {
		return 1
	}
	return a
}
