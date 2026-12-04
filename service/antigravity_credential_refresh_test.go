package service

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
