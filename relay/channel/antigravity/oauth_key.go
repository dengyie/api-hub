package antigravity

import (
	"errors"
	"strings"
)

// OAuthKey：agy consumer 渠道的凭据 JSON（渠道 key 字段）。与 codex 渠道的
// OAuthKey 同构，但字段按 Google OAuth 语义命名：
//
//	{"access_token": "ya29.…", "refresh_token": "1//…", "expired": "RFC3339",
//	 "email": "…", "type": "antigravity"}
//
// access_token 由凭据刷新链（service.RefreshAntigravityChannelCredential）
// 定期用 refresh_token 换新后回写渠道 key；adaptor 只读 access_token。
type OAuthKey struct {
	AccessToken  string `json:"access_token,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	IDToken      string `json:"id_token,omitempty"`

	Email       string `json:"email,omitempty"`
	Type        string `json:"type,omitempty"`
	LastRefresh string `json:"last_refresh,omitempty"`
	Expired     string `json:"expired,omitempty"`
	ProjectID   string `json:"project_id,omitempty"` // consumer 固定 aicode-consumers，预留
}

func ParseOAuthKey(raw string) (*OAuthKey, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("antigravity channel: empty oauth key")
	}
	var key OAuthKey
	if err := commonUnmarshal([]byte(raw), &key); err != nil {
		return nil, errors.New("antigravity channel: invalid oauth key json")
	}
	return &key, nil
}
