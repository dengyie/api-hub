package helper

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRequestBody(body string) io.Reader {
	return bytes.NewBufferString(body)
}

// agy 信封入站验证：真实 agy CLI 信封外层无 contents，验证层必须解析内层
// request —— contents/内层 maxOutputTokens 都对真实上行内容生效；否则
// 「顶层 innocent contents + 内层真内容」的手工 payload 可绕过审查与上限。
func TestGetAndValidateGeminiRequestAGyEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	newJSONContext := func(t *testing.T, body string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-hydrogen-high:generateContent", newRequestBody(body))
		c.Request.Header.Set("Content-Type", "application/json")
		return c
	}

	t.Run("real agy envelope: inner request validated, marker set", func(t *testing.T) {
		body := `{"project":"aicode-consumers","requestId":"agent/a/1/b/1","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]},"model":"gemini-4-hydrogen-high","userAgent":"antigravity","requestType":"agent"}`
		c := newJSONContext(t, body)
		req, err := GetAndValidateGeminiRequest(c)
		require.NoError(t, err, "真实 agy 信封必须通过验证（内层有 contents）")
		require.Len(t, req.Contents, 1, "解析的必须是内层 request")
		assert.Equal(t, "hi", req.Contents[0].Parts[0].Text)
		assert.True(t, common.GetContextKeyBool(c, constant.ContextKeyRequestBodyIsAGyEnvelope), "必须打透传标记")
	})

	t.Run("envelope without inner contents rejected", func(t *testing.T) {
		body := `{"project":"aicode-consumers","request":{"foo":1},"model":"m","userAgent":"antigravity","requestType":"agent"}`
		c := newJSONContext(t, body)
		_, err := GetAndValidateGeminiRequest(c)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "contents is required")
	})

	t.Run("inner maxOutputTokens bound enforced", func(t *testing.T) {
		body := `{"project":"aicode-consumers","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"maxOutputTokens":18446744073686646784}},"model":"m","userAgent":"antigravity","requestType":"agent"}`
		c := newJSONContext(t, body)
		_, err := GetAndValidateGeminiRequest(c)
		require.Error(t, err, "内层 maxOutputTokens 超限必须拒绝（防预扣费算术污染）")
		assert.Contains(t, err.Error(), "maxOutputTokens is invalid")
	})

	t.Run("plain gemini body unaffected", func(t *testing.T) {
		body := `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`
		c := newJSONContext(t, body)
		req, err := GetAndValidateGeminiRequest(c)
		require.NoError(t, err)
		require.Len(t, req.Contents, 1)
		assert.False(t, common.GetContextKeyBool(c, constant.ContextKeyRequestBodyIsAGyEnvelope))
	})
}
