package main

import (
	"testing"
	"time"
)

// Hạn mức free là của cặp (model, IP): model đã cạn trên IP này thì KHÔNG được loại model đó ở mức toàn cục -
// các IP khác vẫn còn ngân sách cho model đó.
func TestModelBudgetIsPerModelAndEgress(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	noteModelExhausted("glm-5.3-flash-free", "proxy1", time.Now().Add(2*time.Hour), 32)
	if !modelExhaustedOn("glm-5.3-flash-free", "proxy1") {
		t.Fatal("cặp (model, egress) vừa ghi phải bị coi là hết ngân sách")
	}
	if modelExhaustedOn("glm-5.3-flash-free", "proxy2") {
		t.Fatal("IP khác phải còn ngân sách cho model đó")
	}
	if modelExhaustedOn("nemotron-3.5-lightning-free", "proxy1") {
		t.Fatal("model khác không được coi là hết ngân sách")
	}
}

// Hết hạn (tới mốc reset) thì cặp đó dùng lại được, không cần thăm dò.
func TestModelBudgetExpires(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	noteModelExhausted("glm-5.3-flash-free", "proxy1", time.Now().Add(50*time.Millisecond), 32)
	if !modelExhaustedOn("glm-5.3-flash-free", "proxy1") {
		t.Fatal("phải còn hết ngân sách trước mốc reset")
	}
	time.Sleep(80 * time.Millisecond)
	if modelExhaustedOn("glm-5.3-flash-free", "proxy1") {
		t.Fatal("tới mốc reset thì cặp phải dùng lại được")
	}
}

// Khi model đã cạn ở MỌI egress còn dùng được -> bỏ model khỏi routing toàn cục (lối tắt để khỏi thử mãi).
func TestModelBudgetGlobalShortcutWhenMostEgressesDead(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	// 2 egress -> cạn trên cả 2 thì model bị loại toàn cục
	noteModelExhausted("glm-5.3-flash-free", "proxy1", time.Now().Add(time.Hour), 2)
	if modelExhaustedOn("glm-5.3-flash-free", "proxy2") {
		t.Fatal("mới cạn 1/2 egress thì chưa được loại toàn cục")
	}
	noteModelExhausted("glm-5.3-flash-free", "proxy2", time.Now().Add(time.Hour), 2)
	if !modelExhaustedOn("glm-5.3-flash-free", "proxy3") {
		t.Fatal("cạn trên hết các egress thì model phải bị loại toàn cục")
	}
}

// Hồi quy 2026-10-26: ngưỡng lối tắt toàn cục từng so "số egress đã cạn" với SỐ MODEL trong pool
// (freeModelPool) -> với 32 egress và 7 model, chỉ cần cạn 4 egress là cả model bị bỏ khỏi routing
// tới 00:00 UTC, dù 28 egress còn tốt. Gateway trả 429 cho cả model đó.
func TestModelBudgetNotDroppedGloballyWhileOtherEgressesAlive(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	const totalEgresses = 32
	for i := 1; i <= 4; i++ {
		egress := "proxy" + string(rune('0'+i))
		noteModelExhausted("glm-5.3-flash-free", egress, time.Now().Add(time.Hour), totalEgresses)
	}
	// 4/32 egress cạn -> các egress còn lại vẫn phải phục vụ được model này
	for i := 5; i <= 10; i++ {
		egress := "proxy" + string(rune('0'+i))
		if modelExhaustedOn("glm-5.3-flash-free", egress) {
			t.Fatalf("egress %s còn tốt thì model không được bị loại toàn cục", egress)
		}
	}
	// Cạn hết 32/32 mới được loại toàn cục
	for i := 1; i <= totalEgresses; i++ {
		egress := "proxy" + string(rune('0'+i/10)) + string(rune('0'+i%10))
		noteModelExhausted("glm-5.3-flash-free", egress, time.Now().Add(time.Hour), totalEgresses)
	}
	if !modelExhaustedOn("glm-5.3-flash-free", "proxy99") {
		t.Fatal("cạn hết mọi egress thì model phải bị loại toàn cục")
	}
}

// Đổi IP của 1 egress -> model không còn cạn ở mọi nơi -> phải bỏ lệnh cấm toàn cục.
func TestModelBudgetGlobalShortcutClearedOnIPChange(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	noteModelExhausted("m1", "proxy1", time.Now().Add(time.Hour), 1)
	if !modelExhaustedOn("m1", "proxy2") {
		t.Fatal("cạn hết egress thì model phải bị loại toàn cục")
	}
	clearBudgetForEgress("proxy1") // egress này có IP mới
	if modelExhaustedOn("m1", "proxy2") {
		t.Fatal("IP mới thì model phải dùng lại được, không được cấm toàn cục nữa")
	}
}

// Ghi hạn dài hơn thì không được ghi đè bằng hạn ngắn hơn.
func TestModelBudgetKeepsLongestExpiry(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	noteModelExhausted("m1", "proxy1", time.Now().Add(2*time.Hour), 32)
	noteModelExhausted("m1", "proxy1", time.Now().Add(30*time.Minute), 32)
	snap := modelBudgetSnapshot()
	byEgress, _ := snap["m1"].(map[string]string)
	until, err := time.Parse(time.RFC3339, byEgress["proxy1"])
	if err != nil {
		t.Fatalf("mốc reset không đúng định dạng: %v", err)
	}
	if time.Until(until) < 90*time.Minute {
		t.Fatalf("phải giữ mốc hạn dài nhất, còn %v", time.Until(until))
	}
}

// Model cạn trên mọi IP -> phải xoay danh tính để lấy IP mới (WARP luôn có IP).
func TestModelUsableEgressCount(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	// chưa ghi gì -> mọi IP còn ngân sách
	if n := modelUsableEgresses("m1", 5); n != 5 {
		t.Fatalf("chưa có bằng chứng nào thì cả 5 IP còn ngân sách, got %d", n)
	}
	noteModelExhausted("m1", "proxy1", time.Now().Add(time.Hour), 5)
	if n := modelUsableEgresses("m1", 5); n != 4 {
		t.Fatalf("còn 4 IP có ngân sách, got %d", n)
	}
	for _, e := range []string{"proxy2", "proxy3", "proxy4", "proxy5"} {
		noteModelExhausted("m1", e, time.Now().Add(time.Hour), 5)
	}
	if n := modelUsableEgresses("m1", 5); n != 0 {
		t.Fatalf("cạn hết 5 IP thì phải là 0 (để kích hoạt xoay danh tính), got %d", n)
	}
}

// Đổi IP thì cặp (model, IP) cũ hết hiệu lực -> model dùng lại được với IP mới.
func TestClearBudgetForEgressOnIPChange(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	noteModelExhausted("m1", "proxy1", time.Now().Add(time.Hour), 1)
	if n := modelUsableEgresses("m1", 1); n != 0 {
		t.Fatalf("IP đã cạn thì phải = 0, got %d", n)
	}
	clearBudgetForEgress("proxy1") // IP mới
	if n := modelUsableEgresses("m1", 1); n != 1 {
		t.Fatalf("sau khi đổi IP, model phải dùng lại được, got %d", n)
	}
}

func TestTargetModelNameResolution(t *testing.T) {
	oldDef := cfg.DefaultModel
	defer func() { cfg.DefaultModel = oldDef }()

	cfg.DefaultModel = "deepseek"
	if got := targetModelName(); got != "deepseek-v4.1-flash-free" {
		t.Fatalf("expected deepseek-v4.1-flash-free, got %s", got)
	}

	cfg.DefaultModel = "glm"
	// glm-5.3-flash-free đã bị upstream gỡ (06/12/2026) — alias trỏ bản trả phí.
	if got := targetModelName(); got != "glm-5.3-flash" {
		t.Fatalf("expected glm-5.3-flash, got %s", got)
	}
}

func TestTargetModelPipelineRotationCondition(t *testing.T) {
	resetModelBudget()
	defer resetModelBudget()

	target := "deepseek-v4.1-flash-free"
	total := 4

	// Ban đầu cả 4 egress đều còn quota
	if usable := modelUsableEgresses(target, total); usable != 4 {
		t.Fatalf("expected 4 usable egresses, got %d", usable)
	}

	// 1 egress (proxy1) cạn quota
	noteModelExhausted(target, "proxy1", time.Now().Add(time.Hour), total)
	if !modelExhaustedOn(target, "proxy1") {
		t.Fatal("proxy1 must be exhausted for target model")
	}
	usable := modelUsableEgresses(target, total)
	if usable != 3 {
		t.Fatalf("expected 3 usable egresses, got %d", usable)
	}
	// Điều kiện xoay gối đầu: usable > 0 và proxy1 cạn -> proxy1 được kích hoạt xoay ngầm
	shouldRotateProxy1 := usable > 0 && modelExhaustedOn(target, "proxy1")
	if !shouldRotateProxy1 {
		t.Fatal("pipeline rotation condition should be met for proxy1")
	}

	// proxy2 chưa cạn -> không xoay
	if modelExhaustedOn(target, "proxy2") {
		t.Fatal("proxy2 should not be exhausted")
	}
}
