package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"nvidia-api-gateway/pkg/db"
	"nvidia-api-gateway/pkg/scheduler"
	"nvidia-api-gateway/pkg/utils"

	"github.com/gofiber/fiber/v2"
)

type upstreamRuntimeSummary struct {
	TotalKeys      int              `json:"totalKeys"`
	ActiveKeys     int              `json:"activeKeys"`
	CoolingKeys    int              `json:"coolingKeys"`
	DeadKeys       int              `json:"deadKeys"`
	DisabledKeys   int              `json:"disabledKeys"`
	SchedulerStats *scheduler.Stats `json:"schedulerStats"`
}

type upstreamRuntimeEvent struct {
	At                      time.Time `json:"at"`
	Operation               string    `json:"operation"`
	OperationLabel          string    `json:"operationLabel,omitempty"`
	Stage                   string    `json:"stage"`
	StageLabel              string    `json:"stageLabel,omitempty"`
	SourceType              string    `json:"sourceType,omitempty"`
	SourceLabel             string    `json:"sourceLabel,omitempty"`
	UpstreamKeyName         string    `json:"upstreamKeyName,omitempty"`
	Success                 bool      `json:"success"`
	HTTPStatus              int       `json:"httpStatus,omitempty"`
	Detail                  string    `json:"detail,omitempty"`
	RawDetail               string    `json:"rawDetail,omitempty"`
	ProxyMode               string    `json:"proxyMode,omitempty"`
	ProxySource             string    `json:"proxySource,omitempty"`
	ProxySourceLabel        string    `json:"proxySourceLabel,omitempty"`
	UpstreamProxyID         uint      `json:"upstreamProxyId,omitempty"`
	UpstreamProxyName       string    `json:"upstreamProxyName,omitempty"`
	UpstreamProxyType       string    `json:"upstreamProxyType,omitempty"`
	UpstreamProxyHostPort   string    `json:"upstreamProxyHostPort,omitempty"`
	UpstreamProxyURLPreview string    `json:"upstreamProxyUrlPreview,omitempty"`
	UpstreamProxyManagedBy  string    `json:"upstreamProxyManagedBy,omitempty"`
	EgressLabel             string    `json:"egressLabel,omitempty"`
}

type upstreamRuntimeSnapshot struct {
	GeneratedAt  time.Time              `json:"generatedAt"`
	Summary      upstreamRuntimeSummary `json:"summary"`
	LastEvent    *upstreamRuntimeEvent  `json:"lastEvent,omitempty"`
	RecentEvents []upstreamRuntimeEvent `json:"recentEvents"`
}

type upstreamRuntimeStore struct {
	mu     sync.Mutex
	events []upstreamRuntimeEvent
}

var (
	systemUpstreamRuntimeStore = &upstreamRuntimeStore{}
	upstreamRuntimeLogMu       sync.Mutex
	upstreamRuntimeLogMaxBytes int64 = 200 << 20
)

func GetUpstreamRuntime(sched *scheduler.Scheduler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		return c.JSON(systemUpstreamRuntimeStore.snapshot(sched))
	}
}

func recordUpstreamRuntimeEvent(operation, stage, plaintextKey string, success bool, httpStatus int, detail string) {
	recordUpstreamRuntimeEventWithRaw(operation, stage, plaintextKey, success, httpStatus, detail, "")
}

func recordUpstreamRuntimeEventWithRaw(operation, stage, plaintextKey string, success bool, httpStatus int, detail, rawDetail string) {
	if strings.TrimSpace(operation) == "" {
		operation = "unknown"
	}
	sourceType, sourceLabel := upstreamEventSource(stage)
	trimmedDetail := strings.TrimSpace(detail)
	trimmedRawDetail := strings.TrimSpace(rawDetail)
	if trimmedRawDetail == "" && sourceType != "gateway_internal" {
		trimmedRawDetail = trimmedDetail
	}
	egress := resolveUpstreamRuntimeEgress(plaintextKey)
	event := upstreamRuntimeEvent{
		At:              time.Now(),
		Operation:       strings.TrimSpace(operation),
		OperationLabel:  upstreamOperationLabel(operation),
		Stage:           strings.TrimSpace(stage),
		StageLabel:      upstreamStageLabel(stage),
		SourceType:      sourceType,
		SourceLabel:     sourceLabel,
		UpstreamKeyName: lookupUpstreamKeyNameByPlaintext(plaintextKey),
		Success:         success,
		HTTPStatus:      httpStatus,
		Detail:          trimmedDetail,
		RawDetail:       trimmedRawDetail,
	}
	applyEgressToEvent(&event, egress)
	systemUpstreamRuntimeStore.record(event)
	if err := appendUpstreamRuntimeEventLog(event); err != nil {
		log.Printf("upstream runtime log append skipped: %v", err)
	}
}

func upstreamOperationLabel(operation string) string {
	switch strings.TrimSpace(operation) {
	case "models.list":
		return "上游模型列表"
	case "chat.nonstream":
		return "OpenAI 对话（非流式）"
	case "chat.stream":
		return "OpenAI 对话（流式）"
	case "chat/completions":
		return "上游 Chat Completions"
	case "embeddings":
		return "上游 Embeddings"
	case "responses.stream":
		return "OpenAI Responses（流式）"
	case "claude.stream":
		return "Claude Messages（流式）"
	case "gemini.stream":
		return "Gemini Generate Content（流式）"
	case "unknown":
		return "未知操作"
	default:
		if strings.HasSuffix(operation, ".stream") {
			return operation + "（流式）"
		}
		if strings.HasSuffix(operation, ".nonstream") {
			return operation + "（非流式）"
		}
		return operation
	}
}

func upstreamStageLabel(stage string) string {
	switch strings.TrimSpace(stage) {
	case "scheduler_error":
		return "调度器出错"
	case "key_selected":
		return "已选中上游 Key"
	case "hedge_started":
		return "已启动延迟对冲"
	case "restore_attempt":
		return "尝试恢复上游 Key 状态"
	case "request_cancelled":
		return "请求已取消"
	case "queue_timeout":
		return "队列等待超时"
	case "first_byte_timeout":
		return "等待首包超时"
	case "first_chunk_timeout":
		return "等待首个 chunk 超时"
	case "upstream_error":
		return "上游请求出错"
	case "rate_limited":
		return "上游限流"
	case "auth_rejected":
		return "上游鉴权被拒"
	case "upstream_failed":
		return "上游响应失败"
	case "upstream_ok":
		return "上游响应成功"
	case "latency_pool_skipped":
		return "延迟感知号池跳过"
	case "latency_pool_exhausted":
		return "延迟感知号池候选已满"
	default:
		if strings.TrimSpace(stage) == "" {
			return ""
		}
		return stage
	}
}

func upstreamEventSource(stage string) (string, string) {
	switch strings.TrimSpace(stage) {
	case "rate_limited", "auth_rejected", "upstream_failed", "upstream_ok":
		return "upstream_http", "官方 HTTP 返回"
	case "upstream_error":
		return "network_error", "上游网络错误"
	case "first_byte_timeout", "first_chunk_timeout":
		return "gateway_timeout", "网关等待上游超时"
	default:
		return "gateway_internal", "网关内部阶段"
	}
}

func lookupUpstreamKeyNameByPlaintext(plaintext string) string {
	plaintext = strings.TrimSpace(plaintext)
	if plaintext == "" {
		return ""
	}
	secret := strings.TrimSpace(utils.GetEncryptionKey())
	if secret == "" {
		return ""
	}
	store, err := db.ReadStore()
	if err != nil {
		return ""
	}
	for _, key := range store.APIKeys {
		decrypted, decErr := utils.Decrypt(key.Key, secret)
		if decErr != nil {
			continue
		}
		if decrypted == plaintext {
			return key.Name
		}
	}
	return ""
}

func (s *upstreamRuntimeStore) record(event upstreamRuntimeEvent) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
	if len(s.events) > 20 {
		s.events = append([]upstreamRuntimeEvent(nil), s.events[len(s.events)-20:]...)
	}
}

func (s *upstreamRuntimeStore) snapshot(sched *scheduler.Scheduler) upstreamRuntimeSnapshot {
	summary := buildUpstreamRuntimeSummary(context.Background(), sched)
	snapshot := upstreamRuntimeSnapshot{
		GeneratedAt:  time.Now(),
		Summary:      summary,
		RecentEvents: make([]upstreamRuntimeEvent, 0),
	}
	if s == nil {
		return snapshot
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.events) > 0 {
		last := s.events[len(s.events)-1]
		snapshot.LastEvent = &last
		snapshot.RecentEvents = append([]upstreamRuntimeEvent(nil), s.events...)
	}
	return snapshot
}

func buildUpstreamRuntimeSummary(ctx context.Context, sched *scheduler.Scheduler) upstreamRuntimeSummary {
	summary := upstreamRuntimeSummary{SchedulerStats: &scheduler.Stats{}}
	store, err := db.ReadStore()
	if err == nil {
		for _, key := range store.APIKeys {
			summary.TotalKeys++
			switch key.Status {
			case APIKeyStatusActive:
				summary.ActiveKeys++
			case APIKeyStatusCooling:
				summary.CoolingKeys++
			case APIKeyStatusDead:
				summary.DeadKeys++
			case APIKeyStatusDisabled:
				summary.DisabledKeys++
			}
		}
	}
	if sched != nil {
		if stats, statsErr := sched.Stats(ctx); statsErr == nil && stats != nil {
			summary.SchedulerStats = stats
		}
	}
	return summary
}

func buildUpstreamHTTPRawDetail(respStatus int, contentType, retryAfter string, body []byte) string {
	lines := []string{fmt.Sprintf("HTTP %d", respStatus)}
	if strings.TrimSpace(retryAfter) != "" {
		lines = append(lines, "Retry-After: "+strings.TrimSpace(retryAfter))
	}
	if strings.TrimSpace(contentType) != "" {
		lines = append(lines, "Content-Type: "+strings.TrimSpace(contentType))
	}
	trimmedBody := strings.TrimSpace(string(body))
	if trimmedBody != "" {
		lines = append(lines, "Body:")
		lines = append(lines, truncateUpstreamRuntimeRawDetail(trimmedBody, 3000))
	}
	return strings.Join(lines, "\n")
}

func truncateUpstreamRuntimeRawDetail(value string, limit int) string {
	value = strings.TrimSpace(value)
	if limit <= 0 || len(value) <= limit {
		return value
	}
	return value[:limit] + "\n...[truncated]"
}

func appendUpstreamRuntimeEventLog(event upstreamRuntimeEvent) error {
	line, err := json.Marshal(event)
	if err != nil {
		return err
	}
	line = append(line, '\n')

	path := utils.ResolveUpstreamRuntimeLogPath()
	if strings.TrimSpace(path) == "" {
		return nil
	}

	upstreamRuntimeLogMu.Lock()
	defer upstreamRuntimeLogMu.Unlock()

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if err := cleanupUpstreamRuntimeLogForAppend(path, int64(len(line))); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = file.Write(line)
	return err
}

func cleanupUpstreamRuntimeLogForAppend(path string, appendBytes int64) error {
	maxBytes := upstreamRuntimeLogMaxBytes
	if maxBytes <= 0 {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Size()+appendBytes <= maxBytes {
		return nil
	}
	return os.Truncate(path, 0)
}

// upstreamRuntimeEgress holds resolved proxy/egress metadata for a runtime event.
type upstreamRuntimeEgress struct {
	Mode        string
	Source      string
	SourceLabel string
	ProxyID     uint
	ProxyName   string
	ProxyType   string
	HostPort    string
	URLPreview  string
	ManagedBy   string
	Label       string
}

// resolveUpstreamRuntimeEgress determines the egress metadata for a given plaintext key.
// If plaintextKey is empty, returns zero value (no proxy/direct shown).
func resolveUpstreamRuntimeEgress(plaintextKey string) upstreamRuntimeEgress {
	plaintextKey = strings.TrimSpace(plaintextKey)
	if plaintextKey == "" {
		return upstreamRuntimeEgress{}
	}

	// Try key-bound proxy first.
	if info, ok := lookupKeyRuntimeInfo(plaintextKey); ok {
		if info.ProxyID > 0 {
			if proxyInfo, found := lookupProxyRuntimeInfo(info.ProxyID); found {
				return buildEgressFromProxyInfo(proxyInfo, "key")
			}
		}
		// Fallback: key has ProxyURL but no resolved proxy (legacy/abnormal index).
		if trimmedURL := strings.TrimSpace(info.ProxyURL); trimmedURL != "" {
			preview := safeProxyURLPreview(trimmedURL)
			return upstreamRuntimeEgress{
				Mode:        "proxy",
				Source:      "key",
				SourceLabel: "Key 绑定代理",
				ProxyID:     info.ProxyID,
				ProxyName:   info.ProxyName,
				URLPreview:  preview,
				Label:       egressLabelFromNameOrPreview(info.ProxyName, preview),
			}
		}
	}

	// Try system proxy.
	cfg := loadSystemConfig()
	if sysInfo, ok := resolveSystemProxyRuntimeInfo(cfg); ok && strings.TrimSpace(sysInfo.URL) != "" {
		return buildEgressFromProxyInfo(sysInfo, "system")
	}

	// Direct connection.
	return upstreamRuntimeEgress{
		Mode:        "direct",
		Source:      "direct",
		SourceLabel: "直连",
		Label:       "直连",
	}
}

// buildEgressFromProxyInfo constructs egress metadata from an upstreamProxyRuntimeInfo.
func buildEgressFromProxyInfo(proxyInfo upstreamProxyRuntimeInfo, source string) upstreamRuntimeEgress {
	sourceLabel := "系统代理"
	if source == "key" {
		sourceLabel = "Key 绑定代理"
	}
	preview := ""
	if proxyInfo.Type != "" && proxyInfo.HostPort != "" {
		preview = proxyInfo.Type + "://" + proxyInfo.HostPort
	} else if strings.TrimSpace(proxyInfo.URL) != "" {
		preview = safeProxyURLPreview(proxyInfo.URL)
	}
	return upstreamRuntimeEgress{
		Mode:        "proxy",
		Source:      source,
		SourceLabel: sourceLabel,
		ProxyID:     proxyInfo.ID,
		ProxyName:   proxyInfo.Name,
		ProxyType:   proxyInfo.Type,
		HostPort:    proxyInfo.HostPort,
		URLPreview:  preview,
		ManagedBy:   proxyInfo.ManagedBy,
		Label:       egressLabelFromNameOrPreview(proxyInfo.Name, preview),
	}
}

// egressLabelFromNameOrPreview returns the best display label for an egress.
func egressLabelFromNameOrPreview(name, preview string) string {
	name = strings.TrimSpace(name)
	if name != "" {
		return name
	}
	preview = strings.TrimSpace(preview)
	if preview != "" {
		return preview
	}
	return "直连"
}

// safeProxyURLPreview extracts scheme, host and port from a proxy URL, stripping credentials.
// Input: "http://user:pass@host:port", "socks5h://127.0.0.1:21084", etc.
// Output: "http://host:port", "socks5h://127.0.0.1:21084", or empty string on failure.
func safeProxyURLPreview(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		// Fallback: try to extract scheme://hostPort from the raw string.
		return safeProxyURLPreviewFallback(raw)
	}
	scheme := strings.TrimSpace(parsed.Scheme)
	hostPort := strings.TrimSpace(parsed.Host)
	if scheme == "" || hostPort == "" {
		return safeProxyURLPreviewFallback(raw)
	}
	return scheme + "://" + hostPort
}

// safeProxyURLPreviewFallback is a best-effort extraction for malformed URLs.
func safeProxyURLPreviewFallback(raw string) string {
	raw = strings.TrimSpace(raw)
	// Find scheme.
	idx := strings.Index(raw, "://")
	if idx <= 0 {
		return ""
	}
	scheme := raw[:idx]
	rest := raw[idx+3:]
	// Strip credentials: remove everything before and including '@'.
	if atIdx := strings.LastIndex(rest, "@"); atIdx >= 0 {
		rest = rest[atIdx+1:]
	}
	// rest should now be host:port or host.
	// Trim any path/query/fragment.
	if suffixIdx := strings.IndexAny(rest, "/?#"); suffixIdx >= 0 {
		rest = rest[:suffixIdx]
	}
	if rest == "" {
		return ""
	}
	return scheme + "://" + rest
}

// applyEgressToEvent copies egress metadata onto the event.
func applyEgressToEvent(event *upstreamRuntimeEvent, egress upstreamRuntimeEgress) {
	if egress.Source == "" && egress.Mode == "" {
		return
	}
	event.ProxyMode = egress.Mode
	event.ProxySource = egress.Source
	event.ProxySourceLabel = egress.SourceLabel
	event.UpstreamProxyID = egress.ProxyID
	event.UpstreamProxyName = egress.ProxyName
	event.UpstreamProxyType = egress.ProxyType
	event.UpstreamProxyHostPort = egress.HostPort
	event.UpstreamProxyURLPreview = egress.URLPreview
	event.UpstreamProxyManagedBy = egress.ManagedBy
	event.EgressLabel = egress.Label
}
