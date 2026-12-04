package antigravity

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/relaykit/dto"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// 信封形状对齐真机抓包（2026-12 agy 1.5.18）：
//
//	{"project":"aicode-consumers","requestId":"agent/<cascade>/<ms>/<uuid>/<step>",
//	 "request":{…},"model":"…","userAgent":"antigravity","requestType":"agent"}
func TestBuildEnvelopeShape(t *testing.T) {
	info := minimalRelayInfo("gemini-4-hydrogen-high")
	req := &dto.GeminiChatRequest{
		Contents: []dto.GeminiChatContent{{Role: "user", Parts: []dto.GeminiPart{{Text: "hi"}}}},
	}
	envelope, err := testAdaptor().ConvertGeminiRequest(testGinContext(), info, req)
	require.NoError(t, err)

	m, ok := envelope.(*agyEnvelope)
	require.True(t, ok)
	assert.Equal(t, "aicode-consumers", m.Project)
	assert.Equal(t, "antigravity", m.UserAgent)
	assert.Equal(t, "agent", m.RequestType)
	assert.Equal(t, "gemini-4-hydrogen-high", m.Model)

	requestId := m.RequestID
	parts := strings.Split(requestId, "/")
	require.Len(t, parts, 5, "requestId must be agent/<cascade>/<ms>/<uuid>/<step>")
	assert.Equal(t, "agent", parts[0])
	assert.NotEmpty(t, parts[1])
	assert.NotEmpty(t, parts[2]) // epoch ms
	assert.NotEmpty(t, parts[3])
	assert.Equal(t, "1", parts[4])

	assert.NotNil(t, m.Request, "request must stay as Gemini payload")

	// wire 字段顺序与真机抓包一致：project, requestId, request, model, userAgent, requestType
	wire, err := json.Marshal(m)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(wire), `{"project":`), "first wire field must be project")
	assert.True(t, strings.Contains(string(wire), `"requestId":`), "second wire field must be requestId")
	assert.True(t, strings.Index(string(wire), `"requestId":`) < strings.Index(string(wire), `"request":`))
	assert.True(t, strings.Index(string(wire), `"request":`) < strings.Index(string(wire), `"model":`))
	assert.True(t, strings.Index(string(wire), `"model":`) < strings.Index(string(wire), `"userAgent":`))
	assert.True(t, strings.Index(string(wire), `"userAgent":`) < strings.Index(string(wire), `"requestType":`))
}

// requestId 的 cascade/uuid 段必须是 UUIDv4 形状（8-4-4-4-12 全小写十六进制）。
func TestNewIDShape(t *testing.T) {
	id := newID()
	parts := strings.Split(id, "-")
	require.Len(t, parts, 5)
	lens := []int{8, 4, 4, 4, 12}
	for i, want := range lens {
		assert.Len(t, parts[i], want)
		for _, r := range parts[i] {
			assert.True(t, (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f'), "must be lowercase hex")
		}
	}
	assert.Equal(t, '4', rune(parts[2][0]), "version nibble must be 4")
	vr := rune(parts[3][0])
	assert.True(t, vr >= '8' && vr <= 'b', "variant nibble must be 8/9/a/b")
}

// SetupRequestHeader：UA 伪装形状 + Bearer。真机形状：
// antigravity/cli/1.5.18 (aidev_client; os_type=darwin; arch=arm64; cl=…; auth_method=consumer)
func TestSetupRequestHeader(t *testing.T) {
	info := minimalRelayInfoWithKey(`{"access_token":"ya29.test","refresh_token":"1//test"}`)
	header := &http.Header{}
	err := testAdaptor().SetupRequestHeader(testGinContext(), header, info)
	require.NoError(t, err)

	ua := header.Get("User-Agent")
	assert.True(t, strings.HasPrefix(ua, "antigravity/cli/"), "UA must claim antigravity client")
	assert.Contains(t, ua, "(aidev_client; ")
	assert.Contains(t, ua, "os_type=")
	assert.Contains(t, ua, "arch=")
	assert.Contains(t, ua, "auth_method=consumer)")
	assert.Equal(t, "Bearer ya29.test", header.Get("Authorization"))
	assert.Equal(t, "application/json", header.Get("Content-Type"))
}

func TestSetupRequestHeaderInvalidKey(t *testing.T) {
	// `{` 开头按 OAuth JSON 解析：非法 JSON 必须拒绝
	info := minimalRelayInfoWithKey(`{bad json`)
	header := &http.Header{}
	err := testAdaptor().SetupRequestHeader(testGinContext(), header, info)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid oauth key json")
}

func TestSetupRequestHeaderEmptyAccessToken(t *testing.T) {
	info := minimalRelayInfoWithKey(`{"refresh_token":"1//x"}`)
	header := &http.Header{}
	err := testAdaptor().SetupRequestHeader(testGinContext(), header, info)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "access_token")
}

// GetRequestURL：流式 v1internal:streamGenerateContent?alt=sse；非流式 v1internal:generateContent
func TestGetRequestURL(t *testing.T) {
	info := minimalRelayInfo("gemini-4-hydrogen-high")
	info.ChannelBaseUrl = "https://daily-cloudcode-pa.googleapis.com"

	info.IsStream = true
	url, err := testAdaptor().GetRequestURL(info)
	require.NoError(t, err)
	assert.Equal(t, "https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse", url)

	info.IsStream = false
	url, err = testAdaptor().GetRequestURL(info)
	require.NoError(t, err)
	assert.Equal(t, "https://daily-cloudcode-pa.googleapis.com/v1internal:generateContent", url)
}

// 剥壳：data 行包 {"response":…} → 裸 Gemini 帧；非 data 行与已裸形状透传。
func TestUnwrapLine(t *testing.T) {
	u := newUnwrappingBody(http.NoBody)

	// 信封形状（真机抓包）
	envelope := `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]}}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1,"totalTokenCount":11},"modelVersion":"gemini-4-hydrogen","responseId":"abc"},"traceId":"tr","metadata":{}}`
	out := string(u.unwrapLine("data: " + envelope + "\n"))
	assert.True(t, strings.HasPrefix(out, "data: "))
	var parsed map[string]any
	require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(strings.TrimRight(out, "\n"), "data: ")), &parsed))
	assert.NotContains(t, parsed, "response", "envelope must be stripped")
	assert.NotContains(t, parsed, "traceId")
	assert.Contains(t, parsed, "candidates")
	// 剥壳后帧以空行收尾（SSE 事件边界）
	assert.True(t, strings.HasSuffix(out, "\n\n"))

	// 非 data 行透传
	assert.Equal(t, "\n", string(u.unwrapLine("\n")))
	assert.Equal(t, ":keepalive\n", string(u.unwrapLine(":keepalive\n")))

	// 裸 Gemini 形状（兼容）原样透传
	bare := `data: {"candidates":[]}` + "\n"
	assert.Equal(t, bare, string(u.unwrapLine(bare)))

	// [DONE] 透传
	assert.Equal(t, "data: [DONE]\n", string(u.unwrapLine("data: [DONE]\n")))
}

// 跨 chunk 半行缓冲：信封 data 行被 TCP 分包截断也能正确剥壳。
func TestUnwrappingBodyChunked(t *testing.T) {
	envelope := `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]}}],"modelVersion":"gemini-4-hydrogen"}}`
	full := "data: " + envelope + "\n\n"
	u := newUnwrappingBody(newFakeBody(full[0:20], full[20:]))

	var got strings.Builder
	buf := make([]byte, 512)
	for {
		n, err := u.Read(buf)
		got.Write(buf[:n])
		if err != nil {
			break
		}
	}
	out := got.String()
	assert.Contains(t, out, `"candidates"`)
	assert.NotContains(t, out, `"response"`)
	assert.NotContains(t, out, `"traceId"`)
}

// EOF 残行路径：agy 末尾 data 行可能不带换行（unwrappingBody.Read 在
// 非 EOF 错误/EOF 前必须把残余半行剥壳下发，而不是静默丢弃）。
func TestUnwrappingBodyEOFPartialLine(t *testing.T) {
	envelope := `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"tail"}]}}]}}`
	// 末尾 data 行无 \n\n，直接以 EOF 结束
	u := newUnwrappingBody(newFakeBody("data: " + envelope))

	var got strings.Builder
	buf := make([]byte, 512)
	for {
		n, err := u.Read(buf)
		got.Write(buf[:n])
		if err != nil {
			break
		}
	}
	out := got.String()
	assert.Contains(t, out, `"candidates"`)
	assert.NotContains(t, out, `"traceId"`)
	assert.Contains(t, out, "\n\n", "剥壳帧必须自带 SSE 帧边界")
}

// 单行超限防线：无换行的超长畸形流必须报错终止，而不是让 buf 无界增长 OOM。
// 17 个 1MB 分片 = 17MB 连续无换行数据，累计超过 16MB 上限后 Read 必须报错。
func TestUnwrappingBodyOversizedLine(t *testing.T) {
	mb := strings.Repeat("x", 1024*1024)
	chunks := make([]string, 17)
	for i := range chunks {
		chunks[i] = mb
	}
	u := newUnwrappingBody(newFakeBody(chunks...))

	buf := make([]byte, 4096)
	var lastErr error
	for {
		_, err := u.Read(buf)
		if err != nil {
			lastErr = err
			break
		}
	}
	require.Error(t, lastErr)
	assert.Contains(t, lastErr.Error(), "maximum allowed length")
}

// 非流式剥壳：2xx 信封 body 解出 response 重封裸 Gemini 帧喂 gemini handler。
func TestUnwrapHandlerSuccess(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", nil)
	info := minimalRelayInfo("gemini-4-hydrogen-high")

	upstreamBody := `{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"hi"}]}}],"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":1,"totalTokenCount":4},"modelVersion":"gemini-4-hydrogen"},"traceId":"tr"}`
	resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(upstreamBody))}

	usageAny, apiErr := unwrapHandler(c, info, resp)
	require.Nil(t, apiErr)
	usage, ok := usageAny.(*dto.Usage)
	require.True(t, ok)
	assert.Equal(t, 3, usage.PromptTokens)
	assert.Equal(t, 1, usage.CompletionTokens)
	// 客户端拿到的是剥壳后的裸 Gemini 响应
	written := recorder.Body.String()
	assert.Contains(t, written, `"candidates"`)
	assert.NotContains(t, written, `"traceId"`)
}

// 非流式剥壳：成功响应缺 response 信封字段 → 明确的 BadResponseBody 错误。
func TestUnwrapHandlerMissingEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", nil)
	info := minimalRelayInfo("gemini-4-hydrogen-high")

	resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"foo":1}`))}
	_, apiErr := unwrapHandler(c, info, resp)
	require.NotNil(t, apiErr)
	assert.Contains(t, apiErr.Error(), "envelope missing")
}

// 入站已是 agy 信封（下游客户端就是 agy CLI）→ 原样透传，不再重包双层信封。
func TestConvertGeminiRequestPassthroughAGyEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	envelope := `{"project":"aicode-consumers","requestId":"agent/aaaabbbb-cccc-dddd-eeee-ffff00001111/1733376000000/11112222-3333-4444-5555-666677778888/3","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]},"model":"gemini-4-hydrogen-high","userAgent":"antigravity","requestType":"agent"}`

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(envelope))

	// 信封入站解不出裸 Gemini contents（外层无 contents），request 为空也不影响透传
	info := minimalRelayInfo("gemini-4-hydrogen-high")
	out, err := testAdaptor().ConvertGeminiRequest(c, info, &dto.GeminiChatRequest{})
	require.NoError(t, err)

	raw, ok := out.(json.RawMessage)
	require.True(t, ok, "passthrough must return json.RawMessage, got %T", out)
	assert.Equal(t, envelope, string(raw), "body must pass through verbatim")
}

// 普通 Gemini 入站仍走包壳路径（透传检测不得误判裸 Gemini payload）。
func TestConvertGeminiRequestPlainGeminiStillWrapped(t *testing.T) {
	gin.SetMode(gin.TestMode)
	plain := `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(plain))

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	out, err := testAdaptor().ConvertGeminiRequest(c, info, &dto.GeminiChatRequest{
		Contents: []dto.GeminiChatContent{{Role: "user", Parts: []dto.GeminiPart{{Text: "hi"}}}},
	})
	require.NoError(t, err)
	_, ok := out.(*agyEnvelope)
	require.True(t, ok, "plain Gemini must still be wrapped, got %T", out)
}

// 非法形状伪装成信封（缺 request 对象 / 缺 project / 非 JSON）不得透传：
// 空 contents 仍走明确的报错路径。
func TestConvertGeminiRequestEnvelopeLookalikeStillErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	bodies := []string{
		`{"request":{"contents":[]}}`,                    // 缺 project
		`{"project":"aicode-consumers"}`,                 // 缺 request
		`{"project":"aicode-consumers","request":"str"}`, // request 非对象
		`not-json`, // 非 JSON
		`{"project":"x","request":{"foo":1},"contents":null}`, // 形状像但内层不是 Gemini
	}
	for _, body := range bodies {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(body))
		out, err := testAdaptor().ConvertGeminiRequest(c, minimalRelayInfo("gemini-4-hydrogen-high"), &dto.GeminiChatRequest{})
		require.Error(t, err, "body %s must not pass through", body)
		assert.Nil(t, out)
		assert.Contains(t, err.Error(), "contents is required")
	}
}

// 信封 model 与请求模型不一致必须拒绝：上游端点 URL 不含模型，
// envelope.model 是上游唯一模型信号，不校验则可 A 模型计费 B 模型执行。
func TestConvertGeminiRequestPassthroughModelMismatch(t *testing.T) {
	gin.SetMode(gin.TestMode)
	envelope := func(model string) string {
		return `{"project":"aicode-consumers","requestId":"agent/aaaabbbb-cccc-dddd-eeee-ffff00001111/1733376000000/11112222-3333-4444-5555-666677778888/3","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]},"model":"` + model + `","userAgent":"antigravity","requestType":"agent"}`
	}

	cases := []struct {
		name      string
		model     string
		origin    string
		upstream  string
		wantError bool
	}{
		{"mismatch vs origin and upstream", "claude-opus-4-6", "gemini-4-hydrogen-high", "gemini-4-hydrogen-high", true},
		{"missing model", "", "gemini-4-hydrogen-high", "gemini-4-hydrogen-high", true},
		{"exact origin match", "gemini-4-hydrogen-high", "gemini-4-hydrogen-high", "gemini-4-hydrogen-high", false},
		{"upstream match after mapping", "gemini-4-hydrogen-high", "gemini-3-pro-high", "gemini-4-hydrogen-high", false},
	}
	for _, tc := range cases {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(envelope(tc.model)))
		info := minimalRelayInfo("gemini-4-hydrogen-high")
		info.OriginModelName = tc.origin
		info.UpstreamModelName = tc.upstream

		out, err := testAdaptor().ConvertGeminiRequest(c, info, &dto.GeminiChatRequest{})
		if tc.wantError {
			require.Error(t, err, tc.name)
			assert.Contains(t, err.Error(), "does not match requested model")
			assert.Nil(t, out)
		} else {
			require.NoError(t, err, tc.name)
			raw, ok := out.(json.RawMessage)
			require.True(t, ok, "%s: must pass through", tc.name)
			// 信封 model 一律规范为路由后的 UpstreamModelName（model_mapping 不被透传绕过）
			assert.Equal(t, tc.upstream, gjson.GetBytes(raw, "model").String(), tc.name)
		}
	}
}

// 客户端用映射源名发请求（配了 model_mapping 的渠道）：验证通过后 model 字段
// 必须被规范化为 UpstreamModelName。
func TestConvertGeminiRequestPassthroughModelNormalized(t *testing.T) {
	gin.SetMode(gin.TestMode)
	envelope := `{"project":"aicode-consumers","requestId":"agent/a/1/b/1","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]},"model":"gemini-3-pro-high","userAgent":"antigravity","requestType":"agent"}`
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(envelope))
	info := minimalRelayInfo("gemini-4-hydrogen-high")
	info.OriginModelName = "gemini-3-pro-high"
	info.UpstreamModelName = "gemini-4-hydrogen-high"

	out, err := testAdaptor().ConvertGeminiRequest(c, info, &dto.GeminiChatRequest{})
	require.NoError(t, err)
	raw, ok := out.(json.RawMessage)
	require.True(t, ok)
	assert.Equal(t, "gemini-4-hydrogen-high", gjson.GetBytes(raw, "model").String())
	assert.Contains(t, string(raw), `"contents"`, "model 之外的内层字段必须逐字节保留")
}

// 渠道 SystemPrompt 注入对信封透传必须在内层 request.systemInstruction 生效，
// 与 gemini_handler 对 struct 的注入语义逐分支对齐。
func TestConvertGeminiRequestPassthroughSystemPromptInjection(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const gatewayPrompt = "GATEWAY-POLICY"

	build := func(t *testing.T, innerRequest string, prompt string, override bool) (string, error) {
		body := `{"project":"aicode-consumers","requestId":"agent/aaaabbbb-cccc-dddd-eeee-ffff00001111/1733376000000/11112222-3333-4444-5555-666677778888/3","request":` + innerRequest + `,"model":"gemini-4-hydrogen-high","userAgent":"antigravity","requestType":"agent"}`
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(body))
		info := minimalRelayInfo("gemini-4-hydrogen-high")
		info.ChannelSetting.SystemPrompt = prompt
		info.ChannelSetting.SystemPromptOverride = override

		out, err := testAdaptor().ConvertGeminiRequest(c, info, &dto.GeminiChatRequest{})
		if err != nil {
			return "", err
		}
		raw, ok := out.(json.RawMessage)
		require.True(t, ok)
		return string(raw), nil
	}

	// 内层无 systemInstruction → 补渠道提示词，其余字段保留
	out, err := build(t, `{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`, gatewayPrompt, false)
	require.NoError(t, err)
	var parsed map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &parsed))
	request := parsed["request"].(map[string]any)
	si := request["systemInstruction"].(map[string]any)
	parts := si["parts"].([]any)
	assert.Equal(t, gatewayPrompt, parts[0].(map[string]any)["text"])
	assert.Contains(t, out, `"contents"`, "其余内层字段必须保留")

	// 内层已有提示词 + override 关 → 原样保留
	clientSI := `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"systemInstruction":{"parts":[{"text":"client prompt"}]}}`
	out, err = build(t, clientSI, gatewayPrompt, false)
	require.NoError(t, err)
	assert.NotContains(t, out, gatewayPrompt)
	assert.Contains(t, out, "client prompt")

	// 内层已有提示词 + override 开 → 渠道提示词前置合并进第一个非空 part
	out, err = build(t, clientSI, gatewayPrompt, true)
	require.NoError(t, err)
	assert.Contains(t, out, "GATEWAY-POLICY\\nclient prompt")

	// 内层全是空 text part + override 开 → 前插渠道提示词 part，原 part 字段保留
	emptySI := `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"systemInstruction":{"parts":[{"text":""},{"tool":{}}]}}`
	out, err = build(t, emptySI, gatewayPrompt, true)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal([]byte(out), &parsed))
	request = parsed["request"].(map[string]any)
	si = request["systemInstruction"].(map[string]any)
	parts = si["parts"].([]any)
	require.Len(t, parts, 3)
	assert.Equal(t, gatewayPrompt, parts[0].(map[string]any)["text"])
	assert.Contains(t, out, `"tool"`, "原 part 字段必须保留")

	// 无渠道提示词 → 内层保持客户端原样（客户端自带 systemInstruction 不动）
	out, err = build(t, clientSI, "", false)
	require.NoError(t, err)
	assert.Contains(t, out, "client prompt")
	assert.NotContains(t, out, gatewayPrompt, "no-op 时不得注入")
}

// ApplyReasoningModelSuffix 在 struct 上施加的模型修饰符（Temperature/TopP/
// 清 ThinkingConfig）必须同步回内层 generationConfig，与包壳路径语义一致。
func TestConvertGeminiRequestPassthroughModelModifierSync(t *testing.T) {
	gin.SetMode(gin.TestMode)
	body := `{"project":"aicode-consumers","requestId":"agent/a/1/b/1","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"temperature":0.7,"topP":0.9,"thinkingConfig":{"thinkingBudget":1024}}},"model":"gemini-4-hydrogen-high","userAgent":"antigravity","requestType":"agent"}`

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1beta/models/x:generateContent", strings.NewReader(body))
	common.SetContextKey(c, constant.ContextKeyRequestBodyIsAGyEnvelope, true)

	// 模拟 ApplyReasoningModelSuffix 之后的 struct 状态：修饰符改写 Temperature/
	// TopP、清 ThinkingConfig（温度与内层原值不同，topP 与原值相同）
	temp := 0.5
	sameTopP := 0.9
	request := &dto.GeminiChatRequest{}
	require.NoError(t, json.Unmarshal([]byte(body), request)) // 解析进 struct（内层字段在顶层此处无关紧要，直接构 GenerationConfig）
	request.GenerationConfig = dto.GeminiChatGenerationConfig{Temperature: &temp, TopP: &sameTopP}

	info := minimalRelayInfo("gemini-4-hydrogen-high")
	info.OriginModelName = "gemini-4-hydrogen-high"

	out, err := testAdaptor().ConvertGeminiRequest(c, info, request)
	require.NoError(t, err)
	raw, ok := out.(json.RawMessage)
	require.True(t, ok)

	inner := gjson.GetBytes(raw, "request.generationConfig")
	assert.Equal(t, 0.5, inner.Get("temperature").Float(), "被修饰符改写的 temperature 必须同步")
	assert.Equal(t, 0.9, inner.Get("topP").Float(), "与原值相同的 topP 不应改动")
	assert.False(t, inner.Get("thinkingConfig").Exists(), "被修饰符清掉的 thinkingConfig 必须删除")
	assert.True(t, gjson.GetBytes(raw, "request.contents").Exists(), "其余字段逐字节保留")
}

func TestParseOAuthKey(t *testing.T) {
	key, err := ParseOAuthKey(`{"access_token":"ya29.a","refresh_token":"1//b","email":"x@y.z"}`)
	require.NoError(t, err)
	assert.Equal(t, "ya29.a", key.AccessToken)
	assert.Equal(t, "1//b", key.RefreshToken)

	_, err = ParseOAuthKey("")
	assert.Error(t, err)
	_, err = ParseOAuthKey(`[]`)
	assert.Error(t, err)
}

// ---- 测试脚手架 ----

func testAdaptor() *Adaptor {
	gin.SetMode(gin.TestMode)
	return &Adaptor{}
}
