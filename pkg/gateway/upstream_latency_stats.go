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

var systemUpstreamLatencyStore = &upstreamLatencyStore{items: map[string]upstreamLatencyRecord{}}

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
	latencyAwarePoolCounter.Store(0)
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
	if len(keys) == 0 {
		return nil
	}
	cfg = models.NormalizeSystemConfig(cfg)
	if !cfg.LatencyAwarePoolEnabled {
		return latencyAwareRankedKeys(keys, cfg)
	}
	minSamples := cfg.LatencyAwareMinSamples
	if minSamples <= 0 {
		minSamples = models.DefaultLatencyAwareMinSamples
	}

	type keyedEWMA struct {
		key  string
		ewma float64
		idx  int // 原始 candidates 中的序号，用于 unknown 保持原始顺序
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

	if len(known) == 0 {
		return nil
	}

	// 按 EWMA 升序排列 known
	sort.SliceStable(known, func(i, j int) bool {
		return known[i].ewma < known[j].ewma
	})

	// 分层：Hot 前 hotPoolPercent%（至少 1），Warm 到 warmPoolPercent%。
	knownLen := len(known)
	hotPoolPercent := cfg.LatencyAwareHotPoolPercent
	if hotPoolPercent <= 0 {
		hotPoolPercent = models.DefaultLatencyAwareHotPoolPercent
	}
	warmPoolPercent := cfg.LatencyAwareWarmPoolPercent
	if warmPoolPercent <= 0 {
		warmPoolPercent = models.DefaultLatencyAwareWarmPoolPercent
	}
	hotEnd := (knownLen*hotPoolPercent + 99) / 100 // 向上取整，保证至少 1
	if hotEnd < 1 {
		hotEnd = 1
	}
	if hotEnd > knownLen {
		hotEnd = knownLen
	}
	warmEnd := knownLen * warmPoolPercent / 100 // 80%
	if warmEnd <= hotEnd {
		warmEnd = hotEnd + 1
	}
	if warmEnd > knownLen {
		warmEnd = knownLen
	}

	hot := known[:hotEnd]
	warm := known[hotEnd:warmEnd]
	coldKnown := known[warmEnd:]

	// Explore pool = unknown + cold known（unknown 在前，优先探索真正没样本的 key）
	explore := make([]keyedEWMA, 0, len(unknown)+len(coldKnown))
	explore = append(explore, unknown...)
	explore = append(explore, coldKnown...)

	// 选择优先池：按 cfg.LatencyAwareHotSelectionPercent / Warm / Explore 权重求模。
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

	n := latencyAwarePoolCounter.Add(1)
	phase := (n - 1) % total

	var primary, secondary, tertiary []keyedEWMA
	switch {
	case phase < int64(hotWeight) && hotWeight > 0:
		primary, secondary, tertiary = hot, warm, explore
	case phase < int64(hotWeight+warmWeight) && warmWeight > 0:
		primary, secondary, tertiary = warm, hot, explore
	default:
		primary, secondary, tertiary = explore, hot, warm
	}

	// 池内轮转：用 counter 对池长度取模作为起始偏移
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

	// 合并结果：优先池在前，随后补齐其他池，去重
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

	// 如果 primary 为空，按 Hot -> Warm -> Explore fallback
	if len(primary) == 0 {
		addPool(hot)
		addPool(warm)
		addPool(explore)
	} else {
		addPool(primary)
		addPool(secondary)
		addPool(tertiary)
	}

	return result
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
