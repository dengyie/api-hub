// Package antigravity：agy CLI（Google Antigravity）伪装通道。
//
// 上游与伪装特征（2026-12 agy 1.5.18 真机抓包，见 relay/channel/antigravity 包注释）：
//
//	端点  POST {base}/v1internal:streamGenerateContent?alt=sse
//	      （base 默认 https://daily-cloudcode-pa.googleapis.com，consumer OAuth）
//	伪装头 UA "antigravity/cli/1.5.18 (aidev_client; os_type=<os>; arch=<arch>;
//	      cl=<changelist>; auth_method=consumer)" + Bearer access_token
//	入站  Gemini 原生 generateContent 格式（用户选择），出站前包一层 agy 专属
//	      request 信封：{project, requestId, request, model, userAgent, requestType}
//	回包  每条 SSE data 是 {"response": {…GeminiChatResponse…}}，本包负责剥壳，
//	      让下游复用 gemini 渠道的原生 handler/用量统计。
package antigravity

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/relay/channel"
	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// StreamAction 与非流式 action 常量在 constants.go（伪装身份常量归拢处）。

type Adaptor struct {
}

func (a *Adaptor) Init(info *relaycommon.RelayInfo) {}

// ConvertGeminiRequest：入站即 Gemini 原生格式（用户选择的直通形态）。
// 若入站 body 本来就是 agy 信封形状（下游客户端就是 agy CLI），原样透传不再
// 重包（双层信封上游会拒）；普通 Gemini payload 传出前包 agy 信封（buildEnvelope），
// 回包剥壳在 DoResponse。
func (a *Adaptor) ConvertGeminiRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.GeminiChatRequest) (any, error) {
	if request == nil {
		return nil, errors.New("antigravity channel: request is nil")
	}
	// 信封透传检测读缓存的原始 body（BodyStorage 已被前置解析缓存，这里只取字节）；
	// 任何读取失败都回退普通包壳路径，不影响原生 Gemini 入站。
	if c != nil && c.Request != nil && c.Request.Body != nil {
		if storage, err := common.GetBodyStorage(c); err == nil {
			if raw, err := storage.Bytes(); err == nil && isAGyEnvelope(raw) {
				return json.RawMessage(raw), nil
			}
		}
	}
	if len(request.Contents) == 0 {
		return nil, errors.New("antigravity channel: contents is required")
	}
	return buildEnvelope(request, info), nil
}

// isAGyEnvelope：识别入站是否已是 agy CLI 信封形状。Gemini 原生
// generateContent payload 顶层没有 project/request 字段；再验内层
// request.contents 是数组（真机 agy 请求恒有），误判面趋零。
func isAGyEnvelope(body []byte) bool {
	if !gjson.ValidBytes(body) {
		return false
	}
	return gjson.GetBytes(body, "project").Exists() &&
		gjson.GetBytes(body, "request").IsObject() &&
		gjson.GetBytes(body, "request.contents").IsArray()
}

// agyEnvelope：agy CLI 的出站请求信封（真机抓包字段顺序一致：
// project, requestId, request, model, userAgent, requestType）。
// 用 struct 而非 map：Go 序列化 map 按键字母序，与真机 wire 形状不一致。
type agyEnvelope struct {
	Project     string                 `json:"project"`
	RequestID   string                 `json:"requestId"`
	Request     *dto.GeminiChatRequest `json:"request"`
	Model       string                 `json:"model"`
	UserAgent   string                 `json:"userAgent"`
	RequestType string                 `json:"requestType"`
}

// buildEnvelope：把裸 Gemini payload 包成 agy CLI 的 request 信封。
// 抓包形状（agy 1.5.18 真机）：
//
//	{
//	  "project": "aicode-consumers",
//	  "requestId": "agent/<cascadeId>/<epochMs>/<uuid>/<step>",
//	  "request": {…generateContent…},
//	  "model": "gemini-4-hydrogen-high",
//	  "userAgent": "antigravity",
//	  "requestType": "agent"
//	}
//
// requestId 用「agent/会话/毫秒时间戳/随机UUID/步骤号」合成，形状与真机一致；
// project 固定 consumer 侧值 aicode-consumers。
func buildEnvelope(req *dto.GeminiChatRequest, info *relaycommon.RelayInfo) *agyEnvelope {
	cascade := newID()
	step := newID()
	nowMs := timeNowUnixMilli()
	return &agyEnvelope{
		Project:     consumerProject,
		RequestID:   fmt.Sprintf("agent/%s/%d/%s/1", cascade, nowMs, step),
		Request:     req,
		Model:       info.UpstreamModelName,
		UserAgent:   "antigravity",
		RequestType: "agent",
	}
}

// 伪装用客户端版本 cliVersion 在 constants.go（与 clientChangelist 同源）。

// clientOS：agy UA 里的 os_type 取 darwin/linux/win32 风格，与 runtime.GOOS 对齐。
func clientOS() string {
	switch runtime.GOOS {
	case "darwin":
		return "darwin"
	case "linux":
		return "linux"
	case "windows":
		return "win32"
	default:
		return runtime.GOOS
	}
}

func (a *Adaptor) ConvertClaudeRequest(c *gin.Context, info *relaycommon.RelayInfo, req *dto.ClaudeRequest) (any, error) {
	return nil, errors.New("antigravity channel: claude inbound not supported (gemini native only)")
}

func (a *Adaptor) ConvertAudioRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.AudioRequest) (io.Reader, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertImageRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.ImageRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertOpenAIRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.GeneralOpenAIRequest) (any, error) {
	return nil, errors.New("antigravity channel: openai inbound not supported (gemini native only)")
}

func (a *Adaptor) ConvertRerankRequest(c *gin.Context, relayMode int, request dto.RerankRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertEmbeddingRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.EmbeddingRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertOpenAIResponsesRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.OpenAIResponsesRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

// GetRequestURL：{base}/v1internal:streamGenerateContent?alt=sse（流式）
// 或 {base}/v1internal:generateContent（非流式）。抓包仅见流式端点；
// 非流式 action 与 Vertex Gemini 命名同构，保真降级用。
func (a *Adaptor) GetRequestURL(info *relaycommon.RelayInfo) (string, error) {
	base := strings.TrimRight(info.ChannelBaseUrl, "/")
	if info.IsStream {
		return fmt.Sprintf("%s/%s", base, streamAction), nil
	}
	return fmt.Sprintf("%s/%s", base, nonStreamAction), nil
}

// SetupRequestHeader：agy consumer 伪装头。抓包真机形状：
//
//	UA  antigravity/cli/1.5.18 (aidev_client; os_type=darwin; arch=arm64; cl=…; auth_method=consumer)
//	Bearer ya29.…（Google OAuth access token，凭据 JSON 自动刷新）
//
// apiKey 是渠道 key JSON（见 oauth.go ParseOAuthKey），这里取已刷新的 access_token。
func (a *Adaptor) SetupRequestHeader(c *gin.Context, req *http.Header, info *relaycommon.RelayInfo) error {
	channel.SetupApiRequestHeader(info, c, req)

	key, err := ParseOAuthKey(info.ApiKey)
	if err != nil {
		return err
	}
	if strings.TrimSpace(key.AccessToken) == "" {
		return errors.New("antigravity channel: access_token is empty (refresh credential first)")
	}

	req.Set("Authorization", "Bearer "+key.AccessToken)
	// 伪装 UA 必须整头覆盖：channel.SetupApiRequestHeader 会带默认 Go UA，
	// agy 上游按 UA 前缀识别客户端族（真机抓包仅见 antigravity/cli/… 一族）。
	req.Set("User-Agent", fmt.Sprintf("antigravity/cli/%s (aidev_client; os_type=%s; arch=%s; cl=%s; auth_method=consumer)",
		cliVersion, clientOS(), runtime.GOARCH, clientChangelist))
	req.Set("Content-Type", "application/json")
	// 真机 17 个抓包样本均不带 Accept 头（连 SSE 请求也没有）——
	// 多注入 Accept 反而是可识别差异，保持与真机一致的头集合。
	req.Del("Accept")
	return nil
}

func (a *Adaptor) DoRequest(c *gin.Context, info *relaycommon.RelayInfo, requestBody io.Reader) (any, error) {
	return channel.DoApiRequest(a, c, info, requestBody)
}

// DoResponse：回包剥 {"response": …} 信封后复用 gemini 渠道的原生 handler
// （流式 GeminiTextGenerationStreamHandler / 非流式 GeminiTextGenerationHandler），
// 用量统计、断流熔断与 gemini 渠道完全同构。
func (a *Adaptor) DoResponse(c *gin.Context, resp *http.Response, info *relaycommon.RelayInfo) (usage any, err *types.NewAPIError) {
	// gemini 包避免反向依赖本包；剥壳 helper 放本包（unwrap.go），handler 转 gemini 包同名函数。
	if info.IsStream {
		return unwrapStreamHandler(c, info, resp)
	}
	return unwrapHandler(c, info, resp)
}

func (a *Adaptor) GetModelList() []string {
	return ModelList
}

func (a *Adaptor) GetChannelName() string {
	return ChannelName
}
