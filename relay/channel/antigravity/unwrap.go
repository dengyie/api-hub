package antigravity

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/dengyie/apihub/relay/channel/gemini"
	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/service"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// 回包剥壳：agy 上游每条 SSE data 是 {"response": {…Gemini…}, "traceId": …,
// "metadata": …}（非流式是整个 body 包一层）。剥壳后与 gemini 渠道的原生
// handler 完全同构 —— 用量统计/断流熔断/finishReason 语义都复用。

// relayUpstreamError：上游 4xx/5xx 防御路径。正常流里 relay 层六个 DoResponse
// 调用点都有 200 门（非 200 走 RelayErrorHandler，到不了这里），此分支只为
// 未来新增调用点漏检时兜底——gemini handler 内部不检查 StatusCode（非流式
// 直接 unmarshal、流式直接当 SSE 扫），裸传会把错误体误解析成空回复/断流
// 噪声并丢失上游错误详情，所以这里与调用点同款走 RelayErrorHandler 保真。
func relayUpstreamError(resp *http.Response) (any, *types.NewAPIError) {
	if apiErr := service.RelayErrorHandler(context.Background(), resp, true); apiErr != nil {
		return nil, apiErr
	}
	return nil, types.NewOpenAIError(
		errors.New("antigravity channel: upstream error response"), types.ErrorCodeBadResponseStatusCode, resp.StatusCode)
}

// unwrapStreamHandler：流式。逐行剥 "response" 信封后喂 gemini 原生流式 handler。
func unwrapStreamHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return relayUpstreamError(resp)
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: newUnwrappingBody(resp.Body)}
	return gemini.GeminiTextGenerationStreamHandler(c, info, inner)
}

// unwrapHandler：非流式。读全量 body 剥壳后走 gemini 原生非流式 handler。
func unwrapHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return relayUpstreamError(resp)
	}
	raw, err := unwrapNonStreamBody(resp)
	if err != nil {
		return nil, err
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: io.NopCloser(bytes.NewReader(raw))}
	return gemini.GeminiTextGenerationHandler(c, info, inner)
}

// unwrapChatStreamHandler：OpenAI/Claude 入站的流式回包。剥壳后喂 gemini 的
// chat handler（内部 gemini→OpenAI 形状转换，Claude 由 info.RelayFormat 适配）。
func unwrapChatStreamHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return relayUpstreamError(resp)
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: newUnwrappingBody(resp.Body)}
	return gemini.GeminiChatStreamHandler(c, info, inner)
}

// unwrapChatHandler：OpenAI/Claude 入站的非流式回包，剥壳后走 chat handler。
func unwrapChatHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return relayUpstreamError(resp)
	}
	raw, err := unwrapNonStreamBody(resp)
	if err != nil {
		return nil, err
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: io.NopCloser(bytes.NewReader(raw))}
	return gemini.GeminiChatHandler(c, info, inner)
}

// unwrapResponsesStreamHandler / unwrapResponsesHandler：Responses API 入站
// 的回包。剥壳后走 gemini 的 Responses handler（gemini→Responses 形状转换）。
func unwrapResponsesStreamHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return relayUpstreamError(resp)
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: newUnwrappingBody(resp.Body)}
	return gemini.GeminiResponsesStreamHandler(c, info, inner)
}

func unwrapResponsesHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return relayUpstreamError(resp)
	}
	raw, err := unwrapNonStreamBody(resp)
	if err != nil {
		return nil, err
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: io.NopCloser(bytes.NewReader(raw))}
	return gemini.GeminiResponsesHandler(c, info, inner)
}

// unwrapNonStreamBody：非流式剥壳公共段。读全量 body，gjson.Raw 直接抽
// response 原始字节（免一次 struct 解析 + 一次序列化，下游 handler 反正会
// 完整解析这份 payload）；缺 response 字段报错。
func unwrapNonStreamBody(resp *http.Response) ([]byte, *types.NewAPIError) {
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}
	response := gjson.GetBytes(raw, "response")
	if !response.Exists() {
		return nil, types.NewOpenAIError(
			errors.New("antigravity channel: response envelope missing `response` field"),
			types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}
	return []byte(response.Raw), nil
}

// unwrappingBody：流式剥壳 reader。上游 SSE 形状（真机抓包）：
//
//	data: {"response": {…}, "traceId": …}
//	data: {"response": {…}, …}
//
// 做法：按 SSE 行扫描，`data:` 行解出 response 字段后重新封成裸 Gemini 帧
// `data: {…}\n\n`；非 data 行（空行）原样保留。解析失败的 data 行原样透传
// （与 gemini 渠道「非 JSON 行忽略」同一容错哲学；心跳/裸形状兼容）。
const (
	maxUnwrapLineLength = 16 << 20 // 16MB 单行上限，防御超长畸形流 OOM
	readChunkSize       = 32 << 10 // 32KB 读缓存
)

type unwrappingBody struct {
	src     io.ReadCloser
	buf     []byte // 上游残余半行
	scratch []byte // 读缓存（跨 Read 复用，避免每 Read 分配 32KB）
	eof     bool
	out     []byte // 已剥壳待读输出
}

func newUnwrappingBody(src io.ReadCloser) *unwrappingBody {
	return &unwrappingBody{src: src}
}

func (u *unwrappingBody) Read(p []byte) (int, error) {
	for len(u.out) == 0 && !u.eof {
		if u.scratch == nil {
			u.scratch = make([]byte, readChunkSize)
		}
		n, err := u.src.Read(u.scratch)
		if n > 0 {
			u.buf = append(u.buf, u.scratch[:n]...)
			if len(u.buf) > maxUnwrapLineLength {
				u.eof = true
				return 0, errors.New("antigravity channel: SSE line exceeds maximum allowed length")
			}
			u.drainLines()
		}
		if err != nil {
			// EOF（或读错误）前处理残余半行：agy 末尾 data 行可能不带换行
			if len(u.buf) > 0 {
				u.out = append(u.out, u.unwrapLine(string(u.buf))...)
				u.buf = u.buf[:0]
			}
			u.eof = true
			if !errors.Is(err, io.EOF) {
				return 0, err
			}
		}
	}
	if len(u.out) == 0 {
		return 0, io.EOF
	}
	n := copy(p, u.out)
	u.out = u.out[n:]
	return n, nil
}

func (u *unwrappingBody) Close() error {
	return u.src.Close()
}

// drainLines：把 buf 里所有完整行（\n 结尾）剥壳后移入 out。
func (u *unwrappingBody) drainLines() {
	for {
		idx := bytes.IndexByte(u.buf, '\n')
		if idx < 0 {
			return
		}
		line := string(u.buf[:idx+1])
		u.buf = u.buf[idx+1:]
		u.out = append(u.out, u.unwrapLine(line)...)
	}
}

// unwrapLine：单行剥壳。非 data 行原样返回；data 行解出 response 重新封帧。
func (u *unwrappingBody) unwrapLine(line string) []byte {
	trimmed := strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(trimmed, "data:") {
		// 空行/事件名行原样透传，保持 SSE 帧边界
		return []byte(line)
	}
	payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
	if payload == "" || payload == "[DONE]" {
		return []byte(line)
	}
	// gjson.Raw 只抽 response 原始字节直接透传：下游 gemini handler 会完整
	// 解析，剥壳层不做 struct 解析/重序列化（每帧省 ~30 allocs，微基准
	// 4135ns→121ns）。裸 Gemini 形状（无 response 字段）或心跳：透传。
	response := gjson.Get(payload, "response")
	if !response.Exists() {
		return []byte(line)
	}
	return []byte("data: " + response.Raw + "\n\n")
}
