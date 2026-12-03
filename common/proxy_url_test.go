package common

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestProxyEndpointKey(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "http proxy with credentials strips auth",
			raw:  "http://mangoapi-ch428__type_clash_proxy:secret@127.0.0.1:9101",
			want: "127.0.0.1:9101",
		},
		{
			name: "http proxy without port uses default 80",
			raw:  "http://Proxy.Example.COM/",
			want: "proxy.example.com:80",
		},
		{
			name: "https proxy without port uses default 443",
			raw:  "https://proxy.example.com",
			want: "proxy.example.com:443",
		},
		{
			name: "socks5 proxy with explicit port",
			raw:  "socks5://127.0.0.1:11080",
			want: "127.0.0.1:11080",
		},
		{
			name: "socks5 proxy without port defaults to 1080",
			raw:  "socks5://127.0.0.1",
			want: "127.0.0.1:1080",
		},
		{
			name: "ipv6 proxy endpoint normalized",
			raw:  "socks5h://[::1]:10808",
			want: "[::1]:10808",
		},
		{
			name: "empty or invalid returns empty",
			raw:  "ftp://127.0.0.1:21",
			want: "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ProxyEndpointKey(tc.raw))
		})
	}
}
