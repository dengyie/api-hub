package antigravity

import (
	"io"
	"net/http/httptest"

	relaycommon "github.com/dengyie/apihub/relay/common"
	relayconstant "github.com/dengyie/apihub/relay/constant"

	"github.com/gin-gonic/gin"
)

// minimalRelayInfo：测试用最小 RelayInfo（不依赖 gin 上下文）。
func minimalRelayInfo(model string) *relaycommon.RelayInfo {
	info := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{ApiKey: `{"access_token":"ya29.test"}`},
		RelayMode:   relayconstant.RelayModeGemini,
	}
	info.UpstreamModelName = model
	return info
}

func minimalRelayInfoWithKey(key string) *relaycommon.RelayInfo {
	info := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{ApiKey: key},
		RelayMode:   relayconstant.RelayModeGemini,
	}
	info.UpstreamModelName = "gemini-4-hydrogen-high"
	return info
}

// testGinContext：SetupApiRequestHeader 需要 c.Request（读 Content-Type/Accept）。
func testGinContext() *gin.Context {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", nil)
	return c
}

// fakeBody：按给定分片顺序吐出的 io.ReadCloser（跨 chunk 测试用）。
func newFakeBody(chunks ...string) io.ReadCloser {
	return &fakeBody{chunks: chunks}
}

type fakeBody struct {
	chunks []string
	idx    int
}

func (f *fakeBody) Read(p []byte) (int, error) {
	if f.idx >= len(f.chunks) {
		return 0, io.EOF
	}
	n := copy(p, f.chunks[f.idx])
	if n < len(f.chunks[f.idx]) {
		f.chunks[f.idx] = f.chunks[f.idx][n:]
	} else {
		f.idx++
	}
	return n, nil
}

func (f *fakeBody) Close() error { return nil }
