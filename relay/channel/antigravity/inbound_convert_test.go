package antigravity

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dengyie/apihub/constant"
	relayconstant "github.com/dengyie/apihub/relay/constant"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// 异构入站（OpenAI chat completions / Claude / Responses）统一转 Gemini 后
// 包 agy 信封出站 —— 上游只认完整 agy 信封接口时的核心链路。
func TestConvertOpenAIRequestBuildsEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	req := &dto.GeneralOpenAIRequest{
		Model: "gemini-4-hydrogen-high",
		Messages: []dto.Message{
			{Role: "user", Content: "hi, reply with one word"},
		},
	}
	out, err := testAdaptor().ConvertOpenAIRequest(c, info, req)
	require.NoError(t, err)

	envelope, ok := out.(*agyEnvelope)
	require.True(t, ok)
	assert.Equal(t, "gemini-4-hydrogen-high", envelope.Model)
	assert.Equal(t, "aicode-consumers", envelope.Project)
	assert.Equal(t, "antigravity", envelope.UserAgent)
	assert.Equal(t, "agent", envelope.RequestType)
	require.NotEmpty(t, envelope.Request.Contents)
	assert.Equal(t, "user", envelope.Request.Contents[0].Role)

	// wire 字段顺序与包壳路径一致（同一 buildEnvelope）
	wire, err := json.Marshal(envelope)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(wire), `{"project":`))
	assert.True(t, strings.Index(string(wire), `"requestId":`) < strings.Index(string(wire), `"request":`))
}

func TestConvertClaudeRequestBuildsEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)

	info := minimalRelayInfo("gemini-3-pro-high")
	req := &dto.ClaudeRequest{
		Model: "gemini-3-pro-high",
		Messages: []dto.ClaudeMessage{
			{Role: "user", Content: "hi"},
		},
		MaxTokens: func() *uint { v := uint(128); return &v }(),
	}
	out, err := testAdaptor().ConvertClaudeRequest(c, info, req)
	require.NoError(t, err)

	envelope, ok := out.(*agyEnvelope)
	require.True(t, ok)
	assert.Equal(t, "gemini-3-pro-high", envelope.Model)
	require.NotEmpty(t, envelope.Request.Contents)
}

func TestConvertOpenAIResponsesRequestBuildsEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	req := dto.OpenAIResponsesRequest{
		Model: "gemini-4-hydrogen-high",
		Input: json.RawMessage(`"hi"`),
	}
	out, err := testAdaptor().ConvertOpenAIResponsesRequest(c, info, req)
	require.NoError(t, err)

	envelope, ok := out.(*agyEnvelope)
	require.True(t, ok)
	assert.Equal(t, "gemini-4-hydrogen-high", envelope.Model)
}

// 渠道 key 双模：纯文本 = 上游 agy 兼容中转站的 API key，整 key 做 Bearer，
// 伪装头集合与 OAuth JSON 模式一致。
func TestSetupRequestHeaderPlainAPIKey(t *testing.T) {
	info := minimalRelayInfoWithKey(`sk-relay-station-key-123`)
	header := &http.Header{}
	err := testAdaptor().SetupRequestHeader(testGinContext(), header, info)
	require.NoError(t, err)

	assert.Equal(t, "Bearer sk-relay-station-key-123", header.Get("Authorization"))
	ua := header.Get("User-Agent")
	assert.True(t, strings.HasPrefix(ua, "antigravity/cli/"), "UA must claim antigravity client")
	assert.Contains(t, ua, "auth_method=consumer)")
	assert.Equal(t, "application/json", header.Get("Content-Type"))
	assert.Empty(t, header.Get("Accept"), "真机不带 Accept 头")
}

// 纯 key 前后空格容忍（管理台粘贴常见），空 key 拒绝。
func TestSetupRequestHeaderPlainAPIKeyTrimmed(t *testing.T) {
	info := minimalRelayInfoWithKey("  sk-with-spaces  ")
	header := &http.Header{}
	require.NoError(t, testAdaptor().SetupRequestHeader(testGinContext(), header, info))
	assert.Equal(t, "Bearer sk-with-spaces", header.Get("Authorization"))

	empty := minimalRelayInfoWithKey("   ")
	err := testAdaptor().SetupRequestHeader(testGinContext(), &http.Header{}, empty)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty channel key")
}

// DoResponse 默认分支（OpenAI/Claude 入站）：剥 {"response":…} 壳后，
// 客户端收到的是 OpenAI chat completions 形状的 SSE 流。
func TestDoResponseOpenAIBranchUnwrapsToOpenAIStream(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	info.RelayMode = relayconstant.RelayModeChatCompletions
	info.RelayFormat = types.RelayFormatOpenAI
	info.IsStream = true
	// StreamScannerHandler 的 ticker 间隔取自全局常量，单测环境未初始化时为 0 会 panic
	oldStreamingTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 300
	defer func() { constant.StreamingTimeout = oldStreamingTimeout }()

	chunk, err := json.Marshal(dto.GeminiChatResponse{
		Candidates: []dto.GeminiChatCandidate{{
			Content: dto.GeminiChatContent{
				Role:  "model",
				Parts: []dto.GeminiPart{{Text: "hello"}},
			},
			FinishReason: func() *string { v := "STOP"; return &v }(),
		}},
		UsageMetadata: dto.GeminiUsageMetadata{
			PromptTokenCount:     10,
			CandidatesTokenCount: 1,
			TotalTokenCount:      11,
		},
	})
	require.NoError(t, err)
	// 上游真实形状：每帧包 {"response":…} 信封
	enveloped, err := json.Marshal(map[string]any{
		"response": json.RawMessage(chunk),
		"traceId":  "tr-stream",
	})
	require.NoError(t, err)
	sse := "data: " + string(enveloped) + "\n\ndata: [DONE]\n"
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader([]byte(sse))),
	}

	usage, apiErr := testAdaptor().DoResponse(c, resp, info)
	require.Nil(t, apiErr)
	require.NotNil(t, usage)
	assert.Equal(t, 11, usage.(*dto.Usage).TotalTokens)

	// 客户端侧必须是 OpenAI 形状（choices/delta），且信封字段已被剥掉
	body := recorder.Body.String()
	assert.Contains(t, body, `"choices"`)
	assert.Contains(t, body, `"delta"`)
	assert.Contains(t, body, `"hello"`)
	assert.NotContains(t, body, `"traceId"`)
	// 每个 data 帧不含 response 包壳
	for _, line := range strings.Split(body, "\n") {
		payload, ok := strings.CutPrefix(strings.TrimSpace(line), "data: ")
		if !ok || payload == "[DONE]" {
			continue
		}
		assert.False(t, gjson.Get(payload, "response").Exists(), "信封必须剥净: %s", payload)
	}
}

// DoResponse 默认分支非流式：剥壳后 OpenAI chat completion JSON。
func TestDoResponseOpenAIBranchUnwrapsToOpenAIJSON(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	info.RelayMode = relayconstant.RelayModeChatCompletions
	info.RelayFormat = types.RelayFormatOpenAI

	inner, err := json.Marshal(dto.GeminiChatResponse{
		Candidates: []dto.GeminiChatCandidate{{
			Content: dto.GeminiChatContent{
				Role:  "model",
				Parts: []dto.GeminiPart{{Text: "answer"}},
			},
			FinishReason: func() *string { v := "STOP"; return &v }(),
		}},
		UsageMetadata: dto.GeminiUsageMetadata{PromptTokenCount: 5, TotalTokenCount: 6},
	})
	require.NoError(t, err)
	envelope, err := json.Marshal(map[string]any{
		"response": json.RawMessage(inner),
		"traceId":  "tr-1",
	})
	require.NoError(t, err)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader(envelope)),
	}

	usage, apiErr := testAdaptor().DoResponse(c, resp, info)
	require.Nil(t, apiErr)
	require.NotNil(t, usage)
	assert.Equal(t, 6, usage.(*dto.Usage).TotalTokens)

	body := recorder.Body.String()
	assert.Contains(t, body, `"choices"`)
	assert.Contains(t, body, `"answer"`)
	assert.NotContains(t, body, "traceId")
}

// 信封缺 response 字段 → 明确报错（防裸形状误路由静默吞内容）。
func TestDoResponseOpenAIBranchMissingEnvelopeField(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	info.RelayMode = relayconstant.RelayModeChatCompletions

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Body:       io.NopCloser(bytes.NewReader([]byte(`{"foo":1}`))),
	}
	_, apiErr := testAdaptor().DoResponse(c, resp, info)
	require.NotNil(t, apiErr)
	assert.Contains(t, apiErr.Error(), "response")
}

// 防御分支（正常流不可达：relay 层六个调用点都有 200 门）：上游 >=400 错误体
// 走 RelayErrorHandler 保真返回，不得误解析为空回复或断流噪声。
func TestDoResponseUpstreamErrorFidelity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name string
		mode int
		body string
	}{
		{"gemini-stream", relayconstant.RelayModeGemini, `{"error":{"message":"relay upstream quota exceeded","type":"quota"},"traceId":"tr-err"}`},
		{"chat-nonstream", relayconstant.RelayModeChatCompletions, `{"error":{"message":"bad api key","code":"invalid_key"}}`},
		{"responses-nonstream", relayconstant.RelayModeResponses, `{"error":{"message":"model not found","code":"model_404"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

			info := minimalRelayInfo("gemini-4-hydrogen-high")
			info.RelayMode = tc.mode

			resp := &http.Response{
				StatusCode: http.StatusBadGateway,
				Header:     http.Header{},
				Body:       io.NopCloser(bytes.NewReader([]byte(tc.body))),
			}
			usage, apiErr := testAdaptor().DoResponse(c, resp, info)
			require.NotNil(t, apiErr)
			assert.Nil(t, usage)
			assert.Equal(t, http.StatusBadGateway, apiErr.StatusCode)
			// 上游错误详情必须保真透传
			assert.Contains(t, apiErr.Error(), "message")
		})
	}
}
