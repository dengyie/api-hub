package antigravity

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/relay/channel/gemini"
	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"

	"github.com/gin-gonic/gin"
)

// 回包剥壳：agy 上游每条 SSE data 是 {"response": {…Gemini…}, "traceId": …,
// "metadata": …}（非流式是整个 body 包一层）。剥壳后与 gemini 渠道的原生
// handler 完全同构 —— 用量统计/断流熔断/finishReason 语义都复用。

// unwrapStreamHandler：流式。逐行剥 "response" 信封后喂 gemini 原生流式 handler。
func unwrapStreamHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: newUnwrappingBody(resp.Body)}
	return gemini.GeminiTextGenerationStreamHandler(c, info, inner)
}

// unwrapHandler：非流式。读全量 body 剥壳后走 gemini 原生非流式 handler。
// 上游错误（4xx/5xx）不包信封：原样交给 gemini handler 走错误路径。
func unwrapHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (any, *types.NewAPIError) {
	if resp.StatusCode >= 400 {
		return gemini.GeminiTextGenerationHandler(c, info, resp)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}
	var envelope struct {
		Response *dto.GeminiChatResponse `json:"response"`
	}
	if err := common.Unmarshal(raw, &envelope); err != nil || envelope.Response == nil {
		return nil, types.NewOpenAIError(
			errors.New("antigravity channel: response envelope missing `response` field"),
			types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}
	rebody, err := common.Marshal(envelope.Response)
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}
	inner := &http.Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: io.NopCloser(bytes.NewReader(rebody))}
	return gemini.GeminiTextGenerationHandler(c, info, inner)
}

// unwrappingBody：流式剥壳 reader。上游 SSE 形状（真机抓包）：
//
//	data: {"response": {…}, "traceId": …}
//	data: {"response": {…}, …}
//
// 做法：按 SSE 行扫描，`data:` 行解出 response 字段后重新封成裸 Gemini 帧
// `data: {…}\n\n`；非 data 行（空行）原样保留。解析失败的 data 行原样透传
//（与 gemini 渠道「非 JSON 行忽略」同一容错哲学；心跳/裸形状兼容）。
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
	closed  bool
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
	u.closed = true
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
	var envelope struct {
		Response *dto.GeminiChatResponse `json:"response"`
	}
	if err := common.UnmarshalJsonStr(payload, &envelope); err != nil || envelope.Response == nil {
		// 已是裸 Gemini 形状（上游兼容形态）或心跳：透传
		return []byte(line)
	}
	rebody, err := common.Marshal(envelope.Response)
	if err != nil {
		return []byte(line)
	}
	return []byte("data: " + string(rebody) + "\n\n")
}
