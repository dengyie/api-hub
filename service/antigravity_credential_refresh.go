package service

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	defaultAntigravityOAuthClientID = "884354919052-36trc1jjb3tguiac32ov6cod268c5blh.apps.googleusercontent.com"
	// 默认 secret 未知（agy 未内置明文/探测未配对成功）：渠道 key 必须显式提供
	// oauth_client_secret，否则刷新链返回明确错误而不是拿默认值打上游。
)

// antigravityOAuthTokenURL：var 而非 const 仅为测试注入假端点（生产不改动）。
var antigravityOAuthTokenURL = "https://oauth2.googleapis.com/token"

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
	// CAS 基准：读到的 key 原文。回写用条件更新，防「OAuth 往返窗口内管理员
	// 改 key 被旧凭据覆盖」与「双刷新并发把已轮换的 refresh_token 回退旧值」。
	originalKey := strings.TrimSpace(ch.Key)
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

	// 条件写（CAS）：key 已被并发修改（管理员换凭据/另一次刷新已回写）则放弃，
	// 不覆盖。RowsAffected==0 是唯一可信的「期间被改过」信号。
	update := model.DB.Model(&model.Channel{}).Where("id = ? AND key = ?", ch.Id, originalKey).Update("key", string(encoded))
	if update.Error != nil {
		return nil, nil, update.Error
	}
	if update.RowsAffected == 0 {
		return nil, nil, fmt.Errorf("antigravity channel: channel key changed concurrently, refresh aborted")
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

	// 一次性读完（64KB 封顶）：错误分支要把 Google 的 error/error_description
	// 带回（invalid_client / client_secret is missing 是 client 配对排查的
	// 关键信息，只报 status=420 排不了障）。
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var oauthErr struct {
			Error       string `json:"error"`
			Description string `json:"error_description"`
		}
		detail := ""
		if common.Unmarshal(body, &oauthErr) == nil && (oauthErr.Error != "" || oauthErr.Description != "") {
			detail = fmt.Sprintf(" (%s: %s)", oauthErr.Error, oauthErr.Description)
		}
		return nil, fmt.Errorf("antigravity oauth refresh failed: status=%d%s", resp.StatusCode, detail)
	}

	var payload struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		IDToken      string `json:"id_token"`
		ExpiresIn    int    `json:"expires_in"`
	}
	if err := common.Unmarshal(body, &payload); err != nil {
		return nil, err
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
