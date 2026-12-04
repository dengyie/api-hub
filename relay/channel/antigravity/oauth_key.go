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
//
// ⚠️ 字段集必须与 service 侧 AntigravityOAuthKey 保持一致（含
// oauth_client_id / oauth_client_secret 覆盖字段）：回写渠道 key 只允许走
// service 侧 struct；本 struct 若重新序列化会丢字段，不得用于回写。
type OAuthKey struct {
	AccessToken  string `json:"access_token,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	IDToken      string `json:"id_token,omitempty"`

	Email       string `json:"email,omitempty"`
	Type        string `json:"type,omitempty"`
	LastRefresh string `json:"last_refresh,omitempty"`
	Expired     string `json:"expired,omitempty"`
	ProjectID   string `json:"project_id,omitempty"` // consumer 固定 aicode-consumers，预留

	// Google OAuth client 覆盖（刷新链用；adaptor 不读）。与 service 侧
	// AntigravityOAuthKey 字段对齐，防「解析→重序列化」路径静默丢 secret。
	OAuthClientID     string `json:"oauth_client_id,omitempty"`
	OAuthClientSecret string `json:"oauth_client_secret,omitempty"`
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
