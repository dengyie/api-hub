package kitutil

import "testing"

func TestMaskSensitiveInfoPreservesQuotesAroundURL(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "go http client EOF error keeps closing quote",
			in:   `Post "https://cli-chat-proxy.grok.com/v1/responses": EOF`,
			want: `Post "https://***.com/***/***": EOF`,
		},
		{
			name: "plain url with query params",
			in:   `https://api.test.org/v1/users/123?key=secret`,
			want: `https://***.org/***/***/***?key=***`,
		},
		{
			name: "ipv4 masked",
			in:   `dial tcp 192.168.1.1:443: connection refused`,
			want: `dial tcp ***.***.***.***:443: connection refused`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := MaskSensitiveInfo(tc.in); got != tc.want {
				t.Fatalf("MaskSensitiveInfo(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
