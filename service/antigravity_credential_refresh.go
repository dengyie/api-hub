package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/model"
)

// agy（Antigravity）consumer 凭据刷新链：与 codex 渠道同构，但走 Google OAuth2。
// refresh_token 来自 agy CLI 登录后的本地凭据（macOS 钥匙串 service=gemini
// account=antigravity，go-keyring-base64 包裹的 JSON），换取的是 scope
// https://www.googleapis.com/auth/aicode 的 access_token。
//
// client_id/secret 可按渠道覆盖（渠道 key JSON 里的 oauth_client_id /
// oauth_client_secret 字段优先）；默认值取 agy 1.5.18 二进制内置的
// 884354919052 客户端（真机探测确认 refresh_token 归属此 client，且刷新
// 需要 client_secret）。若上游轮换 client，从新 agy 二进制重新提取即可。
const (
	antigravityOAuthTokenURL = "https://oauth2.googleapis.com/token"

	defaultAntigravityOAuthClientID = "884354919052-36trc1jjb3tguiac32ov6cod268c5blh.apps.googleusercontent.com"
	// 默认 secret 未知（agy 未内置明文/探测未配对成功）：渠道 key 必须显式提供
	// oauth_client_secret，否则刷新链返回明确错误而不是拿默认值打上游。
)

type AntigravityCredentialRefreshOptions struct {
	ResetCaches bool
}

type AntigravityOAuthKey struct {
	AccessToken  string `json:"access_token,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	IDToken      string `json:"id_token,omitempty"`

	Email       string `json:"email,omitempty"`
	Type        string `json:"type,omitempty"`
	LastRefresh string `json:"last_refresh,omitempty"`
	Expired     string `json:"expired,omitempty"`
	ProjectID   string `json:"project_id,omitempty"`

	// Google OAuth client 覆盖（刷新链用）。agy 1.5.18 的 884 client 刷新需要
	// client_secret，二进制未内置明文 —— 由渠道 key 显式携带。
	OAuthClientID     string `json:"oauth_client_id,omitempty"`
	OAuthClientSecret string `json:"oauth_client_secret,omitempty"`
}

func parseAntigravityOAuthKey(raw string) (*AntigravityOAuthKey, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("antigravity channel: empty oauth key")
	}
	var key AntigravityOAuthKey
	if err := common.Unmarshal([]byte(raw), &key); err != nil {
		return nil, errors.New("antigravity channel: invalid oauth key json")
	}
	return &key, nil
}

func RefreshAntigravityChannelCredential(ctx context.Context, channelID int, opts AntigravityCredentialRefreshOptions) (*AntigravityOAuthKey, *model.Channel, error) {
	ch, err := model.GetChannelById(channelID, true)
	if err != nil {
		return nil, nil, err
	}
	if ch == nil {
		return nil, nil, fmt.Errorf("channel not found")
	}
	if ch.Type != constant.ChannelTypeAntigravity {
		return nil, nil, fmt.Errorf("channel type is not Antigravity")
	}
	// 多 key 渠道的 key 是多条凭据的聚合 blob，整 key 回写会把它覆盖成单条
	// JSON —— 与 codex_usage.go 的「OAuth 渠道禁 multi-key」约定对齐，拒绝刷新。
	if ch.ChannelInfo.IsMultiKey {
		return nil, nil, fmt.Errorf("antigravity channel does not support multi-key")
	}

	oauthKey, err := parseAntigravityOAuthKey(strings.TrimSpace(ch.Key))
	if err != nil {
		return nil, nil, err
	}
	if strings.TrimSpace(oauthKey.RefreshToken) == "" {
		return nil, nil, fmt.Errorf("antigravity channel: refresh_token is required to refresh credential")
	}

	refreshCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	res, err := RefreshAntigravityOAuthTokenWithClient(refreshCtx,
		strings.TrimSpace(oauthKey.OAuthClientID), strings.TrimSpace(oauthKey.OAuthClientSecret),
		oauthKey.RefreshToken, ch.GetSetting().Proxy)
	if err != nil {
		return nil, nil, err
	}

	oauthKey.AccessToken = res.AccessToken
	oauthKey.RefreshToken = res.RefreshToken
	oauthKey.LastRefresh = time.Now().Format(time.RFC3339)
	oauthKey.Expired = res.ExpiresAt.Format(time.RFC3339)
	if strings.TrimSpace(oauthKey.Type) == "" {
		oauthKey.Type = "antigravity"
	}
	if strings.TrimSpace(oauthKey.ProjectID) == "" {
		oauthKey.ProjectID = "aicode-consumers"
	}

	encoded, err := common.Marshal(oauthKey)
	if err != nil {
		return nil, nil, err
	}

	if err := model.DB.Model(&model.Channel{}).Where("id = ?", ch.Id).Update("key", string(encoded)).Error; err != nil {
		return nil, nil, err
	}

	if opts.ResetCaches {
		model.InitChannelCache()
	}

	return oauthKey, ch, nil
}

type AntigravityOAuthTokenResult struct {
	AccessToken  string
	RefreshToken string
	ExpiresAt    time.Time
}

// RefreshAntigravityOAuthTokenWithClient：按渠道 key 提供的 client 配对刷新。
// clientID 缺省用 agy 默认 client；clientSecret 为空直接报错（884 client 必需
// secret，缺它打上游只会得到 invalid_client，提前失败给出可操作信息）。
func RefreshAntigravityOAuthTokenWithClient(ctx context.Context, clientID, clientSecret, refreshToken, proxyURL string) (*AntigravityOAuthTokenResult, error) {
	cid := strings.TrimSpace(clientID)
	if cid == "" {
		cid = defaultAntigravityOAuthClientID
	}
	sec := strings.TrimSpace(clientSecret)
	if sec == "" {
		return nil, errors.New("antigravity channel: oauth_client_secret is required in channel key (agy 884 client needs it; grab it via packet capture when agy refreshes its token)")
	}
	client, err := getCodexOAuthHTTPClient(proxyURL) // HTTP 客户端构造与 codex 相同语义，直接复用
	if err != nil {
		return nil, err
	}
	return refreshAntigravityOAuthToken(ctx, client, antigravityOAuthTokenURL, cid, sec, refreshToken)
}

func refreshAntigravityOAuthToken(
	ctx context.Context,
	client *http.Client,
	tokenURL string,
	clientID string,
	clientSecret string,
	refreshToken string,
) (*AntigravityOAuthTokenResult, error) {
	rt := strings.TrimSpace(refreshToken)
	if rt == "" {
		return nil, errors.New("empty refresh_token")
	}

	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", rt)
	form.Set("client_id", clientID)
	form.Set("client_secret", clientSecret)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var payload struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		IDToken      string `json:"id_token"`
		ExpiresIn    int    `json:"expires_in"`
	}

	if err := common.DecodeJson(resp.Body, &payload); err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("antigravity oauth refresh failed: status=%d", resp.StatusCode)
	}

	if strings.TrimSpace(payload.AccessToken) == "" || payload.ExpiresIn <= 0 {
		return nil, errors.New("antigravity oauth refresh response missing fields")
	}

	// Google 的 refresh_token 长期有效，响应通常不回带 refresh_token（未轮换）：
	// 缺省时保留调用方传入的旧值，避免把渠道 key 里的 refresh_token 清掉导致断链。
	newRefresh := strings.TrimSpace(payload.RefreshToken)
	if newRefresh == "" {
		newRefresh = rt
	}

	return &AntigravityOAuthTokenResult{
		AccessToken:  strings.TrimSpace(payload.AccessToken),
		RefreshToken: newRefresh,
		ExpiresAt:    time.Now().Add(time.Duration(payload.ExpiresIn) * time.Second),
	}, nil
}
