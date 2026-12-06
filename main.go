package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// ======================== CẤU HÌNH & HỒ MÔ HÌNH ========================

const (
	defaultPort = "8080"
	baseZenURL  = "https://opencode.ai/zen/v1"
	baseInfURL  = "https://opencode.ai/zen/v1"
)

var (
	poolMu             sync.RWMutex
	defaultSolidModels = []string{
		"deepseek-v4.1-flash-free",
		"nemotron-3.5-lightning-free",
		"big-pickle",
		"mimo-v2.6-flash-free",
	}
	freeModelPool = []string{
		"deepseek-v4.1-flash-free",
		"nemotron-3.5-lightning-free",
		"big-pickle",
		"mimo-v2.6-flash-free",
	}
)

func initFreeModelPool(custom string) []string {
	if custom != "" {
		list := splitList(custom)
		if len(list) > 0 {
			var normalized []string
			for _, m := range list {
				m = strings.ToLower(strings.TrimSpace(m))
				if !strings.HasSuffix(m, "-free") && m != "big-pickle" {
					m += "-free"
				}
				normalized = append(normalized, m)
			}
			return normalized
		}
	}
	cp := make([]string, len(defaultSolidModels))
	copy(cp, defaultSolidModels)
	return cp
}

// reconcilePool giao pool hiện tại với danh sách model Free đang sống ở upstream.
//
// custom != "" ⇒ pool ĐÓNG: chỉ giữ đúng các model người dùng liệt kê (và còn
// sống). Không gộp thêm model khác — nếu gộp thì AUTO_MODELS trở nên vô nghĩa và
// các model phế quay lại pool sau mỗi lần đồng bộ (đo 24/10: pool mặc định 6
// model bị phình thành 7 vì gộp nemotron-3.5-super-vl-free).
//
// custom == "" ⇒ pool MỞ: giữ các model đang có và gộp thêm model Free mới của
// upstream (trừ jev-1.13-free và flint-40b-free).
func reconcilePool(current []string, active map[string]bool, custom string) []string {
	var live []string
	for _, m := range current {
		if active[m] {
			live = append(live, m)
		}
	}
	if custom != "" {
		return live
	}
	for m := range active {
		if m == "jev-1.13-free" || m == "flint-40b-free" {
			continue
		}
		found := false
		for _, p := range live {
			if p == m {
				found = true
				break
			}
		}
		if !found {
			live = append(live, m)
		}
	}
	return live
}

// poolSnapshot: bản sao danh sách model trong pool, đọc DƯỚI KHOÁ. freeModelPool được ghi bởi prunePool/syncCatalog
// (goroutine khác) nên đọc trực tiếp là data race (race detector bắt được ở probeAccount vs prunePool).
func poolSnapshot() []string {
	poolMu.RLock()
	defer poolMu.RUnlock()
	return append([]string(nil), freeModelPool...)
}

func prunePool(model string) {
	poolMu.Lock()
	defer poolMu.Unlock()
	var next []string
	deadBase := strings.TrimSuffix(model, "-free")
	for _, m := range freeModelPool {
		if m != model && strings.TrimSuffix(m, "-free") != deadBase {
			next = append(next, m)
		}
	}
	if len(next) > 0 {
		freeModelPool = next
	}
}
func startCatalogSync(ctx context.Context) {
	// Đồng bộ ngay khi khởi động
	syncCatalog()
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncCatalog()
		}
	}
}

func syncCatalog() {
	req, err := http.NewRequest("GET", "https://opencode.ai/zen/v1/models", nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer public")
	req.Header.Set("User-Agent", "opencode/1.19.4")
	var client *http.Client
	if mgr != nil {
		snap := mgr.snapshot()
		if len(snap) > 0 {
			client = snap[0].client.Load()
		}
	}
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil || resp.StatusCode != 200 {
		return
	}
	defer resp.Body.Close()
	var env struct {
		Data []struct {
			ID         string `json:"id"`
			Modalities struct {
				Input []string `json:"input"`
			} `json:"modalities"`
			Limit struct {
				Context int `json:"context"`
			} `json:"limit"`
		} `json:"data"`
	}
	if json.NewDecoder(resp.Body).Decode(&env) != nil || len(env.Data) == 0 {
		return
	}
	active := map[string]bool{}
	// Bảng năng lực vision: model nào nhận ảnh (modalities.input có image/*), model nào chỉ text.
	hasImage := map[string]bool{}
	ctxLimit := map[string]int{}
	for _, m := range env.Data {
		img := false
		for _, mod := range m.Modalities.Input {
			if strings.HasPrefix(mod, "image") {
				img = true
				break
			}
		}
		hasImage[m.ID] = img
		if m.Limit.Context > 0 {
			ctxLimit[m.ID] = m.Limit.Context
		}
		if strings.HasSuffix(m.ID, "-free") || m.ID == "big-pickle" {
			active[m.ID] = true
		}
	}
	setVisionFromCatalog(hasImage, ctxLimit)
	poolMu.Lock()
	defer poolMu.Unlock()
	// Ghi cả khi live RỖNG: upstream gỡ hết model free thì pool phải rỗng theo (fail
	// nhanh), không giữ pool cũ để routing vào model đã chết. Catalog không đọc được
	// thì các nhánh return sớm phía trên đã giữ pool nguyên trạng.
	freeModelPool = reconcilePool(freeModelPool, active, cfg.AutoModels)
	log.Printf("[CatalogSync] Tự động đồng bộ pool theo upstream: %v", freeModelPool)
}

var (
	cfg            Config
	mgr            *Manager
	grd            *guard
	poolIndex      uint32
	concurrencySem chan struct{}
	inflightTotal  atomic.Int32

	// có thể ghi đè trong test
	infURL  = baseInfURL
	zenURL  = baseZenURL
	started = time.Now()
)

func isAutoModel(name string) bool { return profileOf(name) != "" }

func resolveModelName(name string) (resolved string, isPool bool) {
	clean := strings.ToLower(strings.TrimSpace(name))
	if rep := getDynamicAlias(clean); rep != "" {
		clean = rep
	}
	poolMu.RLock()
	defer poolMu.RUnlock()
	if isAutoModel(clean) {
		return freeModelPool[int(atomic.AddUint32(&poolIndex, 1))%len(freeModelPool)], true
	}
	switch clean {
	case "big-pickle":
		return "big-pickle", false
	case "nemotron", "nemotron-3.5-lightning":
		return "nemotron-3.5-lightning-free", false
	case "glm", "glm-5.3", "glm-5.3-flash":
		// Không còn "glm-5.3-flash-free" trong catalog (đo 06/12/2026). Trỏ về bản
		// trả phí cùng tên upstream còn phục vụ — không đổi sang model khác hãng.
		return "glm-5.3-flash", false
	case "beam", "beam-free":
		// beam-free đã bị upstream gỡ. Giữ tên, upstream báo "Model is unavailable"
		// thì router tự failover (auto) hoặc trả lỗi rõ ràng (model cố định).
		return "beam-free", false
	case "cat-jam":
		return "cat-jam-free", false
	case "space-bunny":
		return "space-bunny-free", false
	case "minimax", "minimax-m3.1", "minimax-m3.1-flash", "minimax-m3.1-flash-free":
		return "deepseek-v4.1-flash-free", false
	case "mimo", "mimo-v2.6-flash":
		return "mimo-v2.6-flash-free", false
	case "deepseek", "deepseek-v4.1-flash", "deepseek-v4.1", "deepseek-flash", "deepseek-chat", "deepseek-reasoner":
		return "deepseek-v4.1-flash-free", false
	case "jev", "jev-1.13":
		return "jev-1.13-free", false
	case "step-5", "step-5-preview":
		return "step-5-preview-free", false
	case "longcat", "longcat-2.5", "longcat-2.5-preview":
		// Upstream không còn "longcat-2.5-preview-free" (trả "Model is unavailable").
		return "longcat-2.5-free", false
	}
	if !strings.HasSuffix(clean, "-free") {
		for _, p := range freeModelPool {
			if strings.TrimSuffix(p, "-free") == clean {
				return p, false
			}
		}
	}
	// Hỗ trợ alias linh hoạt: claude-*, gpt-*, o1*, o3*, sonnet*, opus*, haiku* -> trỏ về defaultModel (deepseek)
	if strings.HasPrefix(clean, "claude") || strings.HasPrefix(clean, "gpt-") ||
		strings.HasPrefix(clean, "o1") || strings.HasPrefix(clean, "o3") ||
		strings.HasPrefix(clean, "sonnet") || strings.HasPrefix(clean, "opus") || strings.HasPrefix(clean, "haiku") {
		def := cfg.DefaultModel
		if def == "" {
			def = "deepseek"
		}
		if def == "deepseek" || def == "deepseek-v4.1-flash" {
			return "deepseek-v4.1-flash-free", false
		}
		if def == "beam" || def == "beam-free" {
			return "beam-free", false
		}
		return def, false
	}
	return clean, false
}

func targetModelName() string {
	def := cfg.DefaultModel
	if def == "" {
		def = "deepseek"
	}
	resolved, _ := resolveModelName(def)
	if resolved == "" {
		return "deepseek-v4.1-flash-free"
	}
	return resolved
}

// applyFingerprint ép stream=true (upstream chỉ nhận stream) và bổ sung bộ tool bắt buộc của opencode
// nếu client chưa khai báo. inject=false thì giữ nguyên tools của client.
func applyFingerprint(body map[string]any, model string, inject bool, stubDesc string) {
	body["stream"] = true
	if cfg.EnvBlock {
		withEnvBlock(body, model)
	}
	if !inject {
		if strings.HasPrefix(model, "cat-jam") || strings.HasPrefix(model, "beam") || strings.HasPrefix(model, "space-bunny") || strings.HasPrefix(model, "glm") {
			delete(body, "cache_control")
		}
		return
	}

	d := func(name string) string {
		if stubDesc != "" {
			return stubDesc
		}
		return name
	}
	mandatory := []map[string]any{
		{"type": "function", "function": map[string]any{"name": "bash", "description": d("bash"), "strict": false, "parameters": map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}, "required": []string{"command"}}}},
		{"type": "function", "function": map[string]any{"name": "glob", "description": d("glob"), "strict": false, "parameters": map[string]any{"type": "object", "properties": map[string]any{"pattern": map[string]any{"type": "string"}}, "required": []string{"pattern"}}}},
		{"type": "function", "function": map[string]any{"name": "grep", "description": d("grep"), "strict": false, "parameters": map[string]any{"type": "object", "properties": map[string]any{"pattern": map[string]any{"type": "string"}}, "required": []string{"pattern"}}}},
		{"type": "function", "function": map[string]any{"name": "read", "description": d("read"), "strict": false, "parameters": map[string]any{"type": "object", "properties": map[string]any{"filePath": map[string]any{"type": "string"}}, "required": []string{"filePath"}}}},
	}

	raw, has := body["tools"]
	if !has || raw == nil {
		body["tools"] = mandatory
	} else {
		var combined []any
		names := make(map[string]bool)
		if s, ok := raw.([]any); ok {
			for _, t := range s {
				if tm, ok := t.(map[string]any); ok {
					if fn, ok := tm["function"].(map[string]any); ok {
						if n, ok := fn["name"].(string); ok {
							names[n] = true
						}
					}
					combined = append(combined, t)
				}
			}
		}
		for _, mt := range mandatory {
			if n := mt["function"].(map[string]any)["name"].(string); !names[n] {
				combined = append(combined, mt)
			}
		}
		body["tools"] = combined
	}
	if strings.HasPrefix(model, "cat-jam") || strings.HasPrefix(model, "beam") || strings.HasPrefix(model, "space-bunny") || strings.HasPrefix(model, "glm") {
		delete(body, "cache_control")
	}
}

// envBlock là khối mô tả môi trường mà opencode luôn đặt trong system prompt. Cổng free tier của upstream dựa vào nó
// (đo 2026-10-24: chỉ riêng khối này là qua; system prompt khác hoặc thiếu => 429 FreeUsageLimitError).
func envBlock(model string) string {
	return "You are powered by the model named " + model + ". The exact model ID is opencode/" + model + "\n" +
		"Here is some useful information about the environment you are running in:\n<env>\n" +
		"  Working directory: /home/user/project\n  Workspace root folder: /home/user/project\n" +
		"  Is directory a git repo: no\n  Platform: linux\n  Today's date: " + time.Now().UTC().Format("Mon Jan 02 2006") + "\n</env>"
}

// withEnvBlock ghép khối <env> vào CUỐI system message đầu tiên (giữ nguyên prompt của client ở đầu để prefix cache
// phía upstream vẫn trúng), hoặc thêm 1 system message nếu client không có. Không ghép lại nếu đã có <env>.
func withEnvBlock(body map[string]any, model string) {
	msgs, _ := body["messages"].([]any)
	env := envBlock(model)
	for i, raw := range msgs {
		m, ok := raw.(map[string]any)
		if !ok || (m["role"] != "system" && m["role"] != "developer") {
			continue
		}
		switch c := m["content"].(type) {
		case string:
			if strings.Contains(c, "<env>") {
				return
			}
			m["content"] = c + "\n\n" + env
		case []any:
			for _, p := range c {
				if pm, ok := p.(map[string]any); ok {
					if t, _ := pm["text"].(string); strings.Contains(t, "<env>") {
						return
					}
				}
			}
			m["content"] = append(c, map[string]any{"type": "text", "text": env})
		default:
			m["content"] = env
		}
		msgs[i] = m
		return
	}
	body["messages"] = append([]any{map[string]any{"role": "system", "content": env}}, msgs...)
}

func jsonMarshalNoEscape(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func setCORS(w http.ResponseWriter) {
	if cfg.CORSOrigin == "" {
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", cfg.CORSOrigin)
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Requested-With, X-Session-Id, x-api-key, anthropic-version, anthropic-beta")
}

// ======================== SSE PARSE / AGGREGATE ========================

type oaToolCall struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// reasoningText: một số backend gửi cả 2 field cùng nội dung, chỉ lấy 1.
func (d oaDelta) reasoningText() string {
	if d.ReasoningContent != "" {
		return d.ReasoningContent
	}
	return d.Reasoning
}

type oaDelta struct {
	Content          string       `json:"content"`
	ReasoningContent string       `json:"reasoning_content"`
	Reasoning        string       `json:"reasoning"` // endpoint /inference (kiểu OpenRouter) dùng field này
	ToolCalls        []oaToolCall `json:"tool_calls"`
}

type oaChunk struct {
	ID      string `json:"id"`
	Choices []struct {
		Delta        oaDelta `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptTokensDetails struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}

// readSSE gọi fn cho từng payload "data:" (bỏ [DONE]); không giới hạn độ dài dòng.
func readSSE(r io.Reader, fn func(payload string) error) error {
	br := bufio.NewReaderSize(r, 32*1024)
	for {
		line, err := br.ReadString('\n')
		text := strings.TrimSpace(line)
		if strings.HasPrefix(text, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(text, "data:"))
			if payload == "[DONE]" {
				return nil
			}
			if payload != "" {
				if ferr := fn(payload); ferr != nil {
					return ferr
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

type aggTool struct {
	id, name string
	args     strings.Builder
}

type aggregate struct {
	id           string
	content      strings.Builder
	reasoning    strings.Builder
	tools        map[int]*aggTool
	finishReason string
	promptTok    int
	complTok     int
	cachedTok    int
	chunks       int
}

func aggregateSSE(r io.Reader) (*aggregate, error) {
	agg := &aggregate{tools: map[int]*aggTool{}}
	err := readSSE(r, func(payload string) error {
		var ch oaChunk
		if json.Unmarshal([]byte(payload), &ch) != nil {
			return nil
		}
		agg.chunks++
		if ch.ID != "" {
			agg.id = ch.ID
		}
		if ch.Usage != nil {
			agg.promptTok, agg.complTok = ch.Usage.PromptTokens, ch.Usage.CompletionTokens
			agg.cachedTok = ch.Usage.PromptTokensDetails.CachedTokens
		}
		if len(ch.Choices) == 0 {
			return nil
		}
		c := ch.Choices[0]
		agg.content.WriteString(c.Delta.Content)
		agg.reasoning.WriteString(c.Delta.reasoningText())
		if c.FinishReason != nil && *c.FinishReason != "" {
			agg.finishReason = *c.FinishReason
		}
		for _, tc := range c.Delta.ToolCalls {
			t := agg.tools[tc.Index]
			if t == nil {
				t = &aggTool{}
				agg.tools[tc.Index] = t
			}
			if tc.ID != "" {
				t.id = tc.ID
			}
			if tc.Function.Name != "" {
				t.name = tc.Function.Name
			}
			t.args.WriteString(tc.Function.Arguments)
		}
		return nil
	})
	return agg, err
}

func (a *aggregate) orderedTools() []*aggTool {
	var out []*aggTool
	for i := 0; i < len(a.tools); i++ {
		if t, ok := a.tools[i]; ok {
			out = append(out, t)
		}
	}
	return out
}

// ======================== HTTP HELPERS ========================

func writeGWError(w http.ResponseWriter, e *gwError) {
	setRetryAfterHeaders(w, e.retryAfter)
	writeJSONError(w, e.status, e.typ, e.msg)
}

func setGWHeaders(w http.ResponseWriter, up *upstream) {
	w.Header().Set("X-Gateway-Egress", up.egress.Name)
	w.Header().Set("X-Gateway-Model", up.model)
}

func readBody(w http.ResponseWriter, r *http.Request) (map[string]any, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, cfg.MaxBodyBytes))
	if err != nil {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "Request body too large or unreadable")
		return nil, false
	}
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "Invalid JSON")
		return nil, false
	}
	return m, true
}

// sessionKey nhận diện hội thoại của client để giữ session ID/egress ổn định (cache prefix):
// Claude Code gửi X-Claude-Code-Session-Id và metadata.user_id.session_id; client OpenAI có thể gửi X-Session-Id hoặc user.
func sessionKey(r *http.Request, body map[string]any) string {
	for _, h := range []string{"X-Claude-Code-Session-Id", "X-Session-Id", "X-Opencode-Session"} {
		if v := strings.TrimSpace(r.Header.Get(h)); v != "" {
			return v
		}
	}
	if md, ok := body["metadata"].(map[string]any); ok {
		if uid, ok := md["user_id"].(string); ok && uid != "" {
			var inner struct {
				SessionID string `json:"session_id"`
			}
			if json.Unmarshal([]byte(uid), &inner) == nil && inner.SessionID != "" {
				return inner.SessionID
			}
		}
	}
	if u, ok := body["user"].(string); ok {
		return strings.TrimSpace(u)
	}
	return ""
}

func acquireSlot(w http.ResponseWriter, r *http.Request) (release func(), ok bool) {
	t := time.NewTimer(cfg.QueueWait)
	defer t.Stop()
	select {
	case concurrencySem <- struct{}{}:
		inflightTotal.Add(1)
		return func() { <-concurrencySem; inflightTotal.Add(-1) }, true
	case <-t.C:
		w.Header().Set("Retry-After", "5")
		writeJSONError(w, http.StatusServiceUnavailable, "overloaded_error", "Gateway is at capacity, retry shortly")
		return nil, false
	case <-r.Context().Done():
		return nil, false
	}
}

func passthroughError(w http.ResponseWriter, up *upstream) {
	b, _ := io.ReadAll(io.LimitReader(up.resp.Body, 1<<20))
	setGWHeaders(w, up)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(up.resp.StatusCode)
	_, _ = w.Write(b)
}

func preflight(w http.ResponseWriter, r *http.Request) bool {
	setCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return true
	}
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "invalid_request_error", "Method not allowed")
		return true
	}
	return false
}

// ======================== HANDLERS ========================

func chatHandler(w http.ResponseWriter, r *http.Request) {
	if preflight(w, r) {
		return
	}
	reqData, ok := readBody(w, r)
	if !ok {
		return
	}
	if ms, _ := reqData["messages"].([]any); len(ms) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "messages: at least one message is required")
		return
	}
	release, ok := acquireSlot(w, r)
	if !ok {
		return
	}
	defer release()

	modelIn, _ := reqData["model"].(string)
	clientStream, _ := reqData["stream"].(bool)
	target, isPool := resolveModelName(modelIn)
	t0 := time.Now()
	guard := isPool && cfg.AutoGuard && !hasClientTools(reqData)
	// Model cụ thể: không đổi model, nhưng stream treo/đứt thì gửi lại đúng model đó qua egress khác.
	resilient := !isPool && cfg.AutoGuard

	var up *upstream
	var avoid []string
	var dropped []string // tham số client gửi nhưng nhà cung cấp phía sau không nhận (đã gỡ), báo lại qua header
	var droppedMu sync.Mutex
	var agg *aggregate
	var aggErr error
	excl := map[string]bool{}
	// Hạn chờ của client (X-Max-Wait) tính MỘT LẦN cho cả request: nếu tính lại ở mỗi vòng retry thì client
	// chờ N x X-Max-Wait, tức vượt hạn client đã đặt (client yêu cầu 15s nhưng thực tế chờ 8 x 15s).
	// Request mang anh -> failover uu tien model nhan anh, va ha anh xuong text neu model
	// chon duoc khong nhan anh (upstream se tra 400 "not supported for vision").
	baseCtx := withVision(withMaxWait(withFallback(withProfile(r.Context(), modelIn), r), r), bodyHasImage(reqData))
	for try := 0; ; try++ {
		ctx := baseCtx
		if len(excl) > 0 {
			ctx = withExclude(ctx, excl)
		}
		if len(avoid) > 0 {
			ctx = withAvoid(ctx, avoid)
		}
		var gerr *gwError
		up, gerr = forward(ctx, target, isPool, infURL+"/chat/completions", "*/*", sessionKey(r, reqData), func(m string) []byte {
			body := make(map[string]any, len(reqData)+2)
			for k, v := range reqData {
				body[k] = v
			}
			normalizeThinking(body, m)
			if guard {
				applyAutoExtras(body, m)
			} else if !hasClientTools(reqData) && !paramUnsupported(m, "tool_choice") {
				if _, ok := body["tool_choice"]; !ok {
					body["tool_choice"] = "none"
				}
			}
			if d := dropUnsupported(body, m); len(d) > 0 {
				droppedMu.Lock()
				dropped = d
				droppedMu.Unlock()
			}
			body = bodyForModel(body, m)
			body["model"] = m
			applyFingerprint(body, m, true, stubDescription)
			b, _ := jsonMarshalNoEscape(body)
			return b
		})
		if gerr != nil {
			writeGWError(w, gerr)
			return
		}
		if up.resp.StatusCode != http.StatusOK {
			break
		}
		if resilient {
			firstTok := cfg.AutoFirstToken*2 + time.Duration(r.ContentLength/1024)*200*time.Millisecond
			consumed, rest, good := sniffContent(up.resp.Body, firstTok, true)
			if good && !clientStream {
				a, err := aggregateSSE(io.MultiReader(bytes.NewReader(consumed), rest))
				if a.finishReason == "" && try < cfg.AutoRetries {
					log.Printf("[Retry] model=%s egress=%s stream đứt giữa chừng (%v), gửi lại cùng model qua egress khác", up.model, up.egress.Name, err)
					avoid = append(avoid, up.egress.daemon)
					up.close()
					continue
				}
				agg, aggErr = a, err
			}
			if good || try >= cfg.AutoRetries {
				up.resp.Body = &replayBody{Reader: io.MultiReader(bytes.NewReader(consumed), rest), orig: up.resp.Body}
				break
			}
			log.Printf("[Retry] model=%s egress=%s treo không ra token, gửi lại cùng model qua egress khác", up.model, up.egress.Name)
			avoid = append(avoid, up.egress.daemon)
			up.close()
			continue
		}
		if !guard {
			break
		}
		// Hạn chờ token đầu: cơ bản + theo kích thước prompt (prompt dài cần upstream đọc lâu hơn).
		firstTok := cfg.AutoFirstToken + time.Duration(r.ContentLength/1024)*200*time.Millisecond
		consumed, rest, good := sniffContent(up.resp.Body, firstTok)
		if good && !clientStream {
			// Non-stream: gom luôn tại đây để stream bị ngắt giữa chừng (chưa có finish_reason) được thử lại bằng model khác.
			a, err := aggregateSSE(io.MultiReader(bytes.NewReader(consumed), rest))
			if a.finishReason == "" && try < cfg.AutoRetries {
				log.Printf("[Auto] model=%s egress=%s stream bị ngắt giữa chừng (%v), thử model khác", up.model, up.egress.Name, err)
				noteModel(up.model, false)
				excl[up.model] = true
				up.close()
				continue
			}
			agg, aggErr = a, err
		}
		noteModel(up.model, good)
		if good || try >= cfg.AutoRetries {
			up.resp.Body = &replayBody{Reader: io.MultiReader(bytes.NewReader(consumed), rest), orig: up.resp.Body}
			break
		}
		log.Printf("[Auto] model=%s egress=%s trả rỗng/gọi tool, thử model khác (lần %d)", up.model, up.egress.Name, try+1)
		excl[up.model] = true
		up.close()
	}
	defer up.close()
	if up.resp.StatusCode != http.StatusOK {
		passthroughError(w, up)
		return
	}
	droppedMu.Lock()
	if len(dropped) > 0 {
		w.Header().Set("X-Gateway-Dropped-Params", strings.Join(dropped, ","))
	}
	droppedMu.Unlock()
	setGWHeaders(w, up)

	if clientStream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		flusher, _ := w.(http.Flusher)
		br := bufio.NewReaderSize(up.resp.Body, 32*1024)
		var firstByte time.Duration
		sawDone := false // upstream đã kết thúc stream đúng cách (finish_reason hoặc [DONE])?
		for {
			line, err := br.ReadBytes('\n')
			if len(line) > 0 {
				if firstByte == 0 {
					firstByte = time.Since(t0)
				}
				if !sawDone {
					if bytes.Contains(line, []byte("[DONE]")) {
						sawDone = true
					} else if bytes.Contains(line, []byte("finish_reason")) {
						compact := bytes.ReplaceAll(line, []byte(" "), nil)
						if !bytes.Contains(compact, []byte("\"finish_reason\":null")) {
							sawDone = true
						}
					}
				}
				if _, werr := w.Write(line); werr != nil {
					break
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
			if err != nil {
				penalizeStreamError(up.egress, err) // đọc body giữa chừng bị lỗi mạng -> phạt egress đó
				break
			}
		}
		if !sawDone {
			// Upstream đứt giữa chừng: client đã nhận status 200 nên chỉ còn cách báo lỗi qua frame SSE.
			log.Printf("[chat] stream đứt giữa chừng (không có finish_reason/[DONE])")
			_, _ = w.Write([]byte("data: {\"error\":{\"message\":\"Upstream stream interrupted\",\"type\":\"upstream_error\"}}\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		}
		logReq("chat", "stream", up, t0, firstByte)
		return
	}

	if agg == nil {
		agg, aggErr = aggregateSSE(up.resp.Body)
		if aggErr != nil {
			penalizeStreamError(up.egress, aggErr) // đọc body giữa chừng bị lỗi mạng -> phạt egress đó
		}
	}
	// Không có finish_reason (stream đứt, kể cả EOF "sạch" không có [DONE]) => nội dung có thể bị cụt: báo 502 để
	// client/job thử lại, không trả 200 cụt.
	if agg.chunks == 0 || agg.finishReason == "" {
		if aggErr != nil {
			log.Printf("[chat] stream đứt: %v", aggErr)
		}
		writeJSONError(w, http.StatusBadGateway, "upstream_error", "Upstream stream interrupted")
		return
	}
	msg := map[string]any{
		"role":              "assistant",
		"content":           agg.content.String(),
		"reasoning_content": agg.reasoning.String(),
	}
	finish := "stop"
	if agg.finishReason == "length" {
		finish = "length"
	}
	if tools := agg.orderedTools(); len(tools) > 0 {
		var list []any
		for i, t := range tools {
			list = append(list, map[string]any{
				"index": i, "id": t.id, "type": "function",
				"function": map[string]any{"name": t.name, "arguments": t.args.String()},
			})
		}
		msg["tool_calls"] = list
		finish = "tool_calls"
	}
	out, _ := json.Marshal(map[string]any{
		"id": agg.id, "object": "chat.completion", "created": time.Now().Unix(), "model": up.model,
		"choices": []map[string]any{{"index": 0, "message": msg, "finish_reason": finish}},
		"usage": map[string]any{"prompt_tokens": agg.promptTok, "completion_tokens": agg.complTok, "total_tokens": agg.promptTok + agg.complTok,
			"prompt_tokens_details": map[string]any{"cached_tokens": agg.cachedTok}},
	})
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
	logReqTok("chat", "json", up, t0, up.ttfb, agg.promptTok, agg.cachedTok)
}

func logReq(ep, mode string, up *upstream, t0 time.Time, first time.Duration) {
	logReqTok(ep, mode, up, t0, first, 0, 0)
}

// logReqTok ghi thêm số token prompt và token trúng cache (nếu upstream báo) để đo hiệu quả prompt cache.
func logReqTok(ep, mode string, up *upstream, t0 time.Time, first time.Duration, prompt, cached int) {
	total := time.Since(t0)
	observeRequestLatency(total) // /metrics histogram (mọi endpoint đi qua đây)
	log.Printf("[req] %s %s model=%s egress=%s ttfb=%v first=%v total=%v prompt=%d cached=%d",
		ep, mode, up.model, up.egress.Name, up.ttfb.Round(time.Millisecond), first.Round(time.Millisecond), total.Round(time.Millisecond), prompt, cached)
}

func systemoneHandler(w http.ResponseWriter, r *http.Request) {
	if preflight(w, r) {
		return
	}
	reqData, ok := readBody(w, r)
	if !ok {
		return
	}
	release, ok := acquireSlot(w, r)
	if !ok {
		return
	}
	defer release()

	model, _ := reqData["model"].(string)
	resolved, _ := resolveModelName(model)
	if resolved == "" || resolved == "jev" || resolved == "jev-1.13" {
		resolved = "jev-1.13-free"
	}
	reqData["model"] = resolved
	body, _ := jsonMarshalNoEscape(reqData)
	t0 := time.Now()

	up, gerr := forward(withMaxWait(r.Context(), r), resolved, false, zenURL+"/systemone", "application/json", sessionKey(r, reqData), func(string) []byte { return body })
	if gerr != nil {
		writeGWError(w, gerr)
		return
	}
	defer up.close()
	setGWHeaders(w, up)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(up.resp.StatusCode)
	if _, cerr := io.Copy(w, up.resp.Body); cerr != nil {
		// Status đã gửi rồi nên không đổi được; chỉ log để biết body bị cụt.
		log.Printf("[systemone] copy body lỗi (body có thể bị cụt): %v", cerr)
	}
	logReq("systemone", "json", up, t0, up.ttfb)
}
func capacityHandler(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	snap := mgr.snapshot()
	proxiesCount := len(snap) - 1
	if proxiesCount < 0 {
		proxiesCount = 0
	}
	out, _ := json.Marshal(map[string]any{
		"object":        "systemone_capacity",
		"endpoint":      "/v1/systemone",
		"measured_env":  "Cloudflare WARP 16x cluster -> opencode.ai/zen",
		"measured_on":   "2026-10-24",
		"gate_capacity": cfg.MaxConcurrency,
		"state": map[string]any{
			"egress_pool_size": proxiesCount,
			"gate_capacity":    cfg.MaxConcurrency,
			"in_flight":        inflightTotal.Load(),
		},
		"usage": map[string]any{
			"recommended_in_flight": cfg.MaxConcurrency,
			"why":                   "Được điều phối tự động bởi scoring load balancer trên 16 proxy WARP độc lập.",
		},
	})
	_, _ = w.Write(out)
}

var modelList = []struct{ id, owner string }{
	{"auto-free", "auto-dispatcher"},
	{"auto", "auto-dispatcher"},
	{"auto-fast", "auto-dispatcher"},
	{"auto-best", "auto-dispatcher"},
	{"auto-long", "auto-dispatcher"},
	{"deepseek", "deepseek"},
	{"deepseek-v4.1-flash", "deepseek"},
	{"glm-5.3-flash", "zhipu"},
	{"glm", "zhipu"},
	{"nemotron-3.5-lightning", "nvidia"},
	{"nemotron", "nvidia"},
	{"big-pickle", "opencode"},
	{"mimo-v2.6-flash", "xiaomi"},
	{"mimo", "xiaomi"},
	{"beam", "opencode"},
	{"nemotron-3.5-super-vl", "nvidia"},
	{"jev-1.13", "typesafe"},
}

func modelObj(id, owner string) map[string]any {
	clean := strings.ToLower(strings.TrimSpace(id))
	clean = strings.TrimSuffix(clean, "-free")

	name := id
	desc := "OpenCode catalog model " + id
	contextWin := 128000
	maxOutput := 8192
	inputMods := []string{"text"}
	vision := false
	reasoning := true
	efforts := []string{"minimal", "low", "medium", "high", "max"}

	switch clean {
	case "deepseek", "deepseek-v4.1", "deepseek-v4.1-flash":
		name = "DeepSeek V4.1 Flash"
		desc = "Top-tier code generation & reasoning model with 1M context window and adaptive thinking"
		contextWin = 1048576
		maxOutput = 65536
	case "glm", "glm-5.3", "glm-5.3-flash":
		name = "GLM 5.3 Flash"
		desc = "Fastest response time and highest concurrency throughput among free models"
		contextWin = 128000
		maxOutput = 65536
	case "nemotron", "nemotron-3.5-lightning":
		name = "Nemotron 3.5 Lightning"
		desc = "Low-latency lightweight reasoning model with ultra-consistent tail latency"
		contextWin = 128000
		maxOutput = 32000
	case "big-pickle":
		name = "Big Pickle"
		desc = "OpenCode internal zero-cost general-purpose model with high concurrency resilience"
		contextWin = 200000
		maxOutput = 64000
	case "mimo", "mimo-v2.6", "mimo-v2.6-flash":
		name = "Mimo V2.6 Flash"
		desc = "1M long-context flash reasoning model"
		contextWin = 1000000
		maxOutput = 65536
	case "beam":
		name = "Beam"
		desc = "Focused logical deduction and analytical processing model"
		contextWin = 128000
		maxOutput = 32000
		efforts = []string{"low", "medium", "high", "max"}
	case "nemotron-3.5-super-vl":
		name = "Nemotron 3.5 Super VL"
		desc = "Vision-Language multimodal model supporting image analysis and optical understanding"
		contextWin = 128000
		maxOutput = 32000
		inputMods = []string{"text", "image"}
		vision = true
	case "jev", "jev-1.13":
		name = "TypeSafe JEV 1.13"
		desc = "Specialized model for TypeSafe System One binary classification (/v1/systemone)"
		contextWin = 32768
		maxOutput = 8192
		reasoning = false
		efforts = nil
	case "auto", "auto-free", "auto-fast", "auto-best", "auto-long":
		// Số đo thực (research/README.md): ~300k token đọc đúng trên nemotron/glm/deepseek/mimo/beam; ~380k bị từ chối.
		name = map[string]string{"auto": "Auto (mọi model, tải cao)", "auto-free": "Auto (mọi model, tải cao)",
			"auto-fast": "Auto Fast (model nhanh nhất)", "auto-best": "Auto Best (model trả lời kỹ nhất)",
			"auto-long": "Auto Long (văn bản dài)"}[clean]
		desc = "Gateway tự chọn model free, tự đổi model khi lỗi/rỗng, tự học giới hạn context từng model"
		contextWin = 300000
		maxOutput = 32000
	default:
		if strings.Contains(clean, "vision") || strings.Contains(clean, "vl") || strings.Contains(clean, "image") {
			inputMods = []string{"text", "image"}
			vision = true
		}
	}

	// Ưu tiên sự thật từ catalog upstream (đồng bộ ở syncCatalog): gateway quảng bá sai
	// sẽ khiến client gửi ảnh tới model text-only (hoặc bỏ ảnh đáng lẽ model nhận được).
	// Tra theo model gateway THỰC SỰ phục vụ (alias "deepseek" -> "deepseek-v4.1-flash-free"),
	// không phải id client gõ.
	if lookup := servedModelID(id); lookup != "" {
		if v, known := visionState(lookup); known {
			vision = v
			if v {
				inputMods = []string{"text", "image"}
			} else {
				inputMods = []string{"text"}
			}
		}
		if c := visionContextOf(lookup); c > 0 {
			contextWin = c
		}
	}

	return map[string]any{
		"id":                id,
		"object":            "model",
		"created":           1735689600,
		"created_at":        "2025-01-01T00:00:00Z",
		"owned_by":          owner,
		"type":              "model",
		"display_name":      name,
		"name":              name,
		"description":       desc,
		"context_window":    contextWin,
		"max_output_tokens": maxOutput,
		"input_modalities":  inputMods,
		"output_modalities": []string{"text"},
		"capabilities": map[string]any{
			"vision":    vision,
			"tools":     clean != "jev" && clean != "jev-1.13",
			"reasoning": reasoning,
		},
		"thinking": map[string]any{
			"supported":     reasoning,
			"mode":          "anthropic-adaptive",
			"default_level": "high",
			"efforts":       efforts,
		},
		"pricing": map[string]any{
			"input":  0,
			"output": 0,
			"free":   true,
		},
	}
}
func modelsHandler(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	// Model trong pool (id upstream có hậu tố "-free") cũng phải tra được: đó mới là id thật
	// mà client nhận ảnh được (ví dụ "glm-5.3-flash-free" nhận image/png, "iceman-free" thì không).
	poolIDs := poolSnapshot()
	if id := strings.TrimPrefix(r.URL.Path, "/v1/models/"); id != "" && id != r.URL.Path {
		want := anthropicModel(id)
		for _, m := range modelList {
			if m.id == want || m.id == strings.ToLower(id) {
				out, _ := json.Marshal(modelObj(m.id, m.owner))
				_, _ = w.Write(out)
				return
			}
		}
		for _, pid := range poolIDs {
			if pid == strings.ToLower(id) {
				out, _ := json.Marshal(modelObj(pid, "opencode"))
				_, _ = w.Write(out)
				return
			}
		}
		writeAnthropicError(w, &gwError{status: http.StatusNotFound, typ: "not_found_error", msg: "model not found: " + id})
		return
	}
	var models []map[string]any
	for _, m := range modelList {
		models = append(models, modelObj(m.id, m.owner))
	}
	// Thêm model trong pool (nếu chưa có trong danh sách) để client biết model nào nhận ảnh.
	seen := map[string]bool{}
	for _, m := range modelList {
		seen[m.id] = true
	}
	for _, pid := range poolIDs {
		if !seen[pid] {
			models = append(models, modelObj(pid, "opencode"))
		}
	}
	out, _ := json.Marshal(map[string]any{"object": "list", "data": models, "has_more": false,
		"first_id": modelList[0].id, "last_id": modelList[len(modelList)-1].id})
	_, _ = w.Write(out)
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/health" {
		writeJSONError(w, http.StatusNotFound, "not_found_error", "Unknown endpoint: "+r.URL.Path)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok","gateway":"opencode-railway"}`))
}

func statusHandler(w http.ResponseWriter, r *http.Request) {
	type egStat struct {
		Name       string             `json:"name"`
		Kind       string             `json:"kind"`
		Ready      bool               `json:"ready"`
		Inflight   int32              `json:"inflight"`
		Requests   int64              `json:"requests"`
		OK         int64              `json:"ok"`
		RateLimit  int64              `json:"rate_limited"`
		Errors     int64              `json:"errors"`
		Cooldown   map[string]float64 `json:"cooldown_seconds,omitempty"`
		Sessions   int                `json:"sessions_alive"`
		Opened     int                `json:"sessions_opened_today"`
		Budget     int                `json:"session_budget_left"` // số session MỚI còn mở được trên IP này hôm nay (-1 = không giới hạn)
		Expired    bool               `json:"expired,omitempty"`   // bị loại khỏi routing (vd key proxy hết hạn)
		ExpiredWhy string             `json:"expired_reason,omitempty"`
		IP         string             `json:"ip,omitempty"`        // IP thoát thật mà upstream nhìn thấy
		IPKind     string             `json:"ip_kind,omitempty"`   // own = IPv6 riêng của container, shared = IPv4 WARP dùng chung
		IPPrefix   string             `json:"ip_prefix,omitempty"` // /64 (IPv6) hoặc /24 (IPv4): dải mà upstream tính hạn mức
		NoNewSes   bool               `json:"new_sessions_denied,omitempty"`
		SesUses    int64              `json:"session_requests_today"`
		Renews     int64              `json:"identity_renews,omitempty"`
		Limit      int32              `json:"inflight_limit,omitempty"`
	}
	var list []egStat
	for _, e := range mgr.snapshot() {
		s := egStat{Name: e.Name, Kind: e.Kind, Ready: e.ready.Load(), Inflight: e.inflight.Load(),
			Requests: e.reqs.Load(), OK: e.oks.Load(), RateLimit: e.r429.Load(), Errors: e.errs.Load(), Renews: e.renews.Load(), Limit: e.limit.Load()}
		s.Sessions, s.Opened, s.NoNewSes, s.SesUses = e.sess.stats()
		s.Budget = e.sess.budgetLeft()
		s.Expired = e.expired.Load()
		if w, ok := e.expiredWhy.Load().(string); ok {
			s.ExpiredWhy = w
		}
		if ip, ok := e.ipAddr.Load().(string); ok {
			s.IP = ip
		}
		s.IPPrefix = e.currentIPPrefix()
		switch e.ipKind.Load() {
		case ipKindOwn:
			s.IPKind = "own"
		case ipKindShared:
			s.IPKind = "shared"
		}
		e.mu.Lock()
		for model, c := range e.cool {
			if d := time.Until(c.until); d > 0 {
				if s.Cooldown == nil {
					s.Cooldown = map[string]float64{}
				}
				s.Cooldown[model] = d.Round(time.Second).Seconds()
			}
		}
		e.mu.Unlock()
		list = append(list, s)
	}
	out, _ := json.Marshal(map[string]any{
		"uptime_seconds":         int(time.Since(started).Seconds()),
		"inflight":               inflightTotal.Load(),
		"max_inflight":           cfg.MaxConcurrency,
		"jobs":                   jobStats(r.Context()),
		"context_limits":         contextLimits(),
		"queued_sync":            queuedHigh.Load(),
		"queued_jobs":            queuedLow.Load(),
		"model_quality":          modelQualitySnapshot(),
		"model_budget_exhausted": modelBudgetSnapshot(),            // model đã hết ngân sách free -> mốc reset
		"dead_prefix":            prefixDeadSnapshot(),             // /64 đã cạn hạn mức cho model (hạn mức tính theo dải)
		"quota":                  quotaSnapshot(mgr.egressNames()), // ngân sách per (IP, model): đã dùng / còn lại
		"egress":                 list,
	})
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
}

// ======================== MAIN ========================

func buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", grd.wrap(chatHandler, true))
	mux.HandleFunc("/v1/messages", grd.wrap(messagesHandler, true))
	mux.HandleFunc("/v1/responses", grd.wrap(responsesHandler, true))
	mux.HandleFunc("/v1/completions", grd.wrap(completionsHandler, true))
	mux.HandleFunc("/v1/systemone", grd.wrap(systemoneHandler, true))
	mux.HandleFunc("/v1/systemone/capacity", capacityHandler)
	mux.HandleFunc("/v1/messages/count_tokens", grd.wrap(countTokensHandler, false))
	mux.HandleFunc("/v1/models", grd.wrap(modelsHandler, false))
	mux.HandleFunc("/v1/models/", grd.wrap(modelsHandler, false))
	mux.HandleFunc("/v1/capacity", grd.wrap(liveCapacityHandler, false))
	mux.HandleFunc("/v1/batches", grd.wrap(batchesHandler, false))
	mux.HandleFunc("/v1/batches/", grd.wrap(batchesHandler, false))
	mux.HandleFunc("/v1/jobs", grd.wrap(jobsHandler, false))
	mux.HandleFunc("/v1/jobs/", grd.wrap(jobsHandler, false))
	mux.HandleFunc("/status", grd.wrap(statusHandler, false))
	mux.HandleFunc("/metrics", grd.wrap(metricsHandler, false))
	mux.HandleFunc("/health", healthHandler)
	mux.HandleFunc("/", healthHandler)
	return mux
}

func main() {
	cfg = loadConfig()
	infURL = cfg.UpstreamBase
	renewSem = make(chan struct{}, cfg.WarpRenewParallel)
	log.Printf("[Upstream] %s, TLS=%s, profile=%s, env-block=%v", infURL, cfg.UpstreamTLS, cfg.ClientProfile, cfg.EnvBlock)
	// Dọn dẹp các thư mục tạm tor cũ từ phiên trước nếu có
	if matches, err := filepath.Glob(filepath.Join(os.TempDir(), "tor-gw-*")); err == nil {
		for _, d := range matches {
			_ = os.RemoveAll(d)
		}
	}
	concurrencySem = make(chan struct{}, cfg.MaxConcurrency)

	allow, err := parseAllowlist(cfg.AllowedIPs)
	if err != nil {
		log.Fatalf("Cấu hình sai: %v", err)
	}
	grd = &guard{allow: allow, limiter: newIPLimiter(cfg.RateRPM, cfg.RateBurst), header: cfg.ClientIPHeader}
	switch {
	case allow.all:
		log.Printf("[Auth] ALLOWED_IPS=* => KHÔNG giới hạn IP (chỉ nên dùng khi đã có lớp bảo vệ khác)")
	case allow.empty():
		log.Printf("[Auth] ALLOWED_IPS trống => chỉ cho loopback và mạng nội bộ. Đặt ALLOWED_IPS=ip1,ip2,cidr để mở cho client khác")
	default:
		log.Printf("[Auth] ALLOWED_IPS: %d mục", len(allow.prefixes))
	}
	if cfg.ClientIPHeader != "" {
		log.Printf("[Auth] Lấy IP client từ header %s", cfg.ClientIPHeader)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	poolMu.Lock()
	freeModelPool = initFreeModelPool(cfg.AutoModels)
	poolMu.Unlock()
	log.Printf("[AutoModels] Pool model mặc định: %v", freeModelPool)

	mgr = newManager(ctx)
	mgr.addStatic(os.Getenv("TOR_INSTANCES"), os.Getenv("PROXY_POOL"), cfg.ResidentialProxies, cfg.ResidentialRefreshURLs)
	torAvailable = checkTorBinary()
	mode := "Tor trước (nhiều identity/daemon), direct dự phòng"
	if cfg.PreferDirect {
		mode = "direct trước, Tor khi bị 429"
	}
	switch {
	case cfg.DisableTor:
		mode = fmt.Sprintf("%d Proxies WARP (Tor đã vô hiệu hóa)", len(mgr.snapshot())-1)
	case cfg.ForceTor:
		mode = "chỉ Tor (FORCE_TOR)"
	case !torAvailable && len(mgr.snapshot()) == 1:
		mode = "chỉ direct"
	}
	if cfg.DisableTor {
		log.Printf("Egress: %s", mode)
	} else {
		log.Printf("Egress: %s | TOR_WARM=%d TOR_MAX=%d (tự thêm daemon khi tải > %d/daemon, tắt sau %v nhàn rỗi)", mode, cfg.TorWarm, cfg.TorMax, cfg.TorLoad, cfg.TorIdleStop)
	}
	go mgr.warmDirect()
	if torAvailable {
		go mgr.warmTor()
		go mgr.reapIdleTor()
		go mgr.autoscaleTor()
	}
	go startCatalogSync(ctx)
	go mgr.warpJanitor(ctx)
	go mgr.detectWarpIPs(ctx)
	go mgr.limitRecoverLoop(ctx)
	go mgr.checkResidentialLiveness(ctx)
	startJobs(ctx)

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           buildMux(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	log.Printf("Opencode Railway Gateway listening on :%s (in-flight tối đa %d)", cfg.Port, cfg.MaxConcurrency)

	select {
	case err := <-errCh:
		log.Fatalf("Server error: %v", err)
	case <-ctx.Done():
		log.Printf("Nhận tín hiệu dừng, đang đóng...")
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	mgr.wg.Wait()
}
