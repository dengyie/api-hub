package service

import (
	"strings"
	"testing"
	"time"
)

// 自动刷新任务的资格判断是纯逻辑：状态白名单 + 过期阈值。这里用与任务
// 相同的判定表达式做表驱动回归，防止阈值语义（Google token ~1h 过期，
// 提前 45min 续期）被后续改动悄然破坏。
func TestAntigravityCredentialAutoRefreshEligibility(t *testing.T) {
	if !shouldAutoRefreshAntigravityChannelStatus(1) { // enabled
		t.Fatal("enabled channel should be auto-refreshed")
	}
	if !shouldAutoRefreshAntigravityChannelStatus(3) { // auto disabled
		t.Fatal("auto-disabled channel should keep being refreshed (codex parity)")
	}
	if shouldAutoRefreshAntigravityChannelStatus(2) { // manually disabled
		t.Fatal("manually disabled channel must not be refreshed")
	}

	now := time.Now()
	cases := []struct {
		name    string
		expired string
		want    bool // true = 需要刷新
	}{
		{"missing expired falls back to refresh", "", true},
		{"garbage expired falls back to refresh", "not-a-time", true},
		{"expires in 30min -> refresh", now.Add(30 * time.Minute).Format(time.RFC3339), true},
		{"expires in 44min -> refresh", now.Add(44 * time.Minute).Format(time.RFC3339), true},
		{"expires in 46min -> skip", now.Add(46 * time.Minute).Format(time.RFC3339), false},
		{"expires in 2h -> skip", now.Add(2 * time.Hour).Format(time.RFC3339), false},
	}
	for _, tc := range cases {
		expiredAt, err := time.Parse(time.RFC3339, tc.expired)
		needsRefresh := err != nil || expiredAt.IsZero() ||
			expiredAt.Sub(now) <= antigravityCredentialRefreshThreshold
		if needsRefresh != tc.want {
			t.Errorf("%s: needsRefresh=%v want %v", tc.name, needsRefresh, tc.want)
		}
	}
}

// 缺 oauth_client_secret 的 key 在扫描阶段就该被跳过（刷新链必失败），
// 与任务循环里的判断保持同一字段来源。
func TestAntigravityCredentialAutoRefreshSkipsMissingSecret(t *testing.T) {
	key, err := parseAntigravityOAuthKey(`{"access_token":"ya29.x","refresh_token":"1//y"}`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(key.OAuthClientSecret) != "" {
		t.Fatal("expected empty client secret")
	}

	keyWithSecret, err := parseAntigravityOAuthKey(`{"refresh_token":"1//y","oauth_client_secret":"GOCSPX-z"}`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(keyWithSecret.OAuthClientSecret) == "" {
		t.Fatal("expected client secret to parse")
	}
}
