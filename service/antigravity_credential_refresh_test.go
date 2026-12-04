package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/model"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type antigravityOAuthRoundTripper func(*http.Request) (*http.Response, error)

func (f antigravityOAuthRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestRefreshAntigravityOAuthTokenKeepsRefreshTokenWhenNotRotated(t *testing.T) {
	client := &http.Client{Transport: antigravityOAuthRoundTripper(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		values, err := url.ParseQuery(string(body))
		require.NoError(t, err)
		assert.Equal(t, "refresh_token", values.Get("grant_type"))
		assert.Equal(t, "old-refresh-token", values.Get("refresh_token"))

		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"access_token":"new-access-token","expires_in":3600}`)),
			Request:    req,
		}, nil
	})}

	result, err := refreshAntigravityOAuthToken(context.Background(), client,
		"https://oauth.example/token", "client-id", "client-secret", "old-refresh-token")
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, "new-access-token", result.AccessToken)
	assert.Equal(t, "old-refresh-token", result.RefreshToken)
	assert.WithinDuration(t, time.Now().Add(time.Hour), result.ExpiresAt, time.Minute)
}

// CAS 回写：库里 key 已被并发修改（管理员换凭据/另一次刷新已回写）时必须
// 放弃覆盖并报错，不能把管理员的新凭据打回旧值。
func TestRefreshAntigravityChannelCredentialCASAbortsOnConcurrentKeyChange(t *testing.T) {
	previousDB := model.DB
	previousURL := antigravityOAuthTokenURL
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.Channel{}))
	model.DB = db
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.fresh","expires_in":3600}`))
	}))
	defer tokenServer.Close()
	antigravityOAuthTokenURL = tokenServer.URL
	t.Cleanup(func() {
		model.DB = previousDB
		antigravityOAuthTokenURL = previousURL
	})

	ch := model.Channel{
		Name:   "agy-cas",
		Type:   constant.ChannelTypeAntigravity,
		Key:    `{"access_token":"ya29.old","refresh_token":"1//old","oauth_client_id":"cid","oauth_client_secret":"sec"}`,
		Group:  "default",
		Status: common.ChannelStatusEnabled,
	}
	require.NoError(t, db.Create(&ch).Error)

	// 模拟 OAuth 往返窗口内的并发改 key：token 端点响应前，管理员把 DB key
	// 换成新凭据。刷新读的是旧 key，回写时 CAS 不命中 → 必须放弃覆盖。
	adminKey := `{"access_token":"ya29.admin","refresh_token":"1//new","oauth_client_secret":"sec"}`
	tokenServer.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, db.Model(&model.Channel{}).Where("id = ?", ch.Id).Update("key", adminKey).Error)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.fresh","expires_in":3600}`))
	})

	_, _, err = RefreshAntigravityChannelCredential(context.Background(), int(ch.Id), AntigravityCredentialRefreshOptions{ResetCaches: false})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "changed concurrently")

	// 管理员的新凭据必须原封不动
	var after model.Channel
	require.NoError(t, db.First(&after, "id = ?", ch.Id).Error)
	assert.Equal(t, adminKey, after.Key)
}

// invalid_client / client_secret is missing 是 client 配对排查的关键信息。
func TestRefreshAntigravityOAuthTokenErrorIncludesGoogleDetail(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantSubstr []string
	}{
		{
			name:       "json error body",
			status:     http.StatusBadRequest,
			body:       `{"error":"invalid_client","error_description":"client_secret is missing"}`,
			wantSubstr: []string{"status=400", "invalid_client", "client_secret is missing"},
		},
		{
			name:       "non-json error body",
			status:     http.StatusBadGateway,
			body:       `<html>Bad Gateway</html>`,
			wantSubstr: []string{"status=502"},
		},
	}
	for _, tc := range cases {
		client := &http.Client{Transport: antigravityOAuthRoundTripper(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: tc.status,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader(tc.body)),
				Request:    req,
			}, nil
		})}

		_, err := refreshAntigravityOAuthToken(context.Background(), client,
			"https://oauth.example/token", "client-id", "client-secret", "old-refresh-token")
		require.Error(t, err, tc.name)
		for _, want := range tc.wantSubstr {
			assert.Contains(t, err.Error(), want, tc.name)
		}
	}
}

func TestRefreshAntigravityOAuthTokenUsesRotatedRefreshToken(t *testing.T) {
	client := &http.Client{Transport: antigravityOAuthRoundTripper(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"access_token":"new-access-token","refresh_token":"rotated-refresh-token","expires_in":3600}`)),
			Request:    req,
		}, nil
	})}

	result, err := refreshAntigravityOAuthToken(context.Background(), client,
		"https://oauth.example/token", "client-id", "client-secret", "old-refresh-token")
	require.NoError(t, err)
	assert.Equal(t, "rotated-refresh-token", result.RefreshToken)
}
