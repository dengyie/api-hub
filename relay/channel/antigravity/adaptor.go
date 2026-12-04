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
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/relay/channel"
	relaycommon "github.com/dengyie/apihub/relay/common"
	relayconstant "github.com/dengyie/apihub/relay/constant"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/service"
	"github.com/dengyie/apihub/setting/reasoning"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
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
	// 信封透传判定：验证层（GetAndValidateGeminiRequest）命中信封形状时已解析
	// 内层 request 并打了 context 标记，读标记直达；标记缺失时按原始 body 形状
	// 兜底嗅探（防其他入口绕过验证层）。任何读取失败都回退普通包壳路径。
	if c != nil && c.Request != nil {
		isEnvelope := common.GetContextKeyBool(c, constant.ContextKeyRequestBodyIsAGyEnvelope)
		if !isEnvelope && c.Request.Body != nil {
			if storage, err := common.GetBodyStorage(c); err == nil {
				if raw, err := storage.Bytes(); err == nil && dto.IsAGyEnvelope(raw) {
					isEnvelope = true
				}
			}
		}
		if isEnvelope {
			raw := rawBody(c)
			if raw == nil {
				return nil, errors.New("antigravity channel: envelope passthrough requires request body")
			}
			return passthroughEnvelope(info, request, raw)
		}
	}
	if len(request.Contents) == 0 {
		return nil, errors.New("antigravity channel: contents is required")
	}
	return buildEnvelope(request, info), nil
}

// 信封形状判据 IsAGyEnvelope 在 relaykit/dto（验证层与 adaptor 共用，防漂移）。

// rawBody：透传用的原始 body 字节（BodyStorage 已被验证层解析缓存）。
func rawBody(c *gin.Context) []byte {
	storage, err := common.GetBodyStorage(c)
	if err != nil {
		return nil
	}
	raw, err := storage.Bytes()
	if err != nil {
		return nil
	}
	return raw
}

// passthroughEnvelope：入站已是 agy 信封（下游就是 agy CLI），原文直传不重包
// （双层信封上游会拒）。网关策略只对外科手术式生效三处，其余字节逐字保留：
//  1. model 校验与规范化：上游端点 URL 不含模型，envelope.model 是上游唯一模型
//     信号（真机抓包）。不校验则客户端可用 A 模型路由计费、B 模型实际执行——
//     计费/ACL 绕过，必须拒绝；通过后规范为路由后的 UpstreamModelName，
//     model_mapping / reasoning 后缀剥离不被透传绕过。
//  2. 渠道 SystemPrompt 注入：gemini_handler 的注入发生在解析后的 struct 上，
//     对信封入站天然失效（真提示词在内层 request.systemInstruction）——
//     这里把同一套注入语义施加到内层（见 injectEnvelopeSystemPrompt）。
//  3. 模型修饰符同步：ApplyReasoningModelSuffix 对 struct 改的
//     Temperature/TopP/ThinkingConfig 同步回内层 generationConfig，
//     思考后缀/修饰符语义与包壳路径一致。
func passthroughEnvelope(info *relaycommon.RelayInfo, request *dto.GeminiChatRequest, raw []byte) (any, error) {
	model := gjson.GetBytes(raw, "model").String()
	if !envelopeModelAllowed(model, info) {
		return nil, fmt.Errorf("antigravity channel: envelope model %q does not match requested model %q",
			model, info.OriginModelName)
	}
	// model_mapping / reasoning suffix 的最终结果以路由后的 UpstreamModelName 为准。
	// 只改这个必要字段，避免透传绕过渠道映射或改变计费与实际执行模型。
	if model != info.UpstreamModelName {
		updated, err := sjson.SetBytes(raw, "model", info.UpstreamModelName)
		if err != nil {
			return nil, fmt.Errorf("antigravity channel: normalize envelope model: %w", err)
		}
		raw = updated
	}
	raw = syncEnvelopeGenerationConfig(request, raw)
	return json.RawMessage(injectEnvelopeSystemPrompt(info, raw)), nil
}

// syncEnvelopeGenerationConfig：把 ApplyReasoningModelSuffix 在 struct 上施加的
// 模型修饰符同步回内层 generationConfig。struct 值与原文一致时不碰（保持逐字节
// 透传）；仅修饰符真正改写的字段落 sjson。失败原样返回，不升级为请求失败。
func syncEnvelopeGenerationConfig(request *dto.GeminiChatRequest, raw []byte) []byte {
	if request == nil {
		return raw
	}
	gc := request.GenerationConfig
	if gc.Temperature != nil {
		if cur := gjson.GetBytes(raw, "request.generationConfig.temperature"); !cur.Exists() || cur.Float() != *gc.Temperature {
			if updated, err := sjson.SetBytes(raw, "request.generationConfig.temperature", *gc.Temperature); err == nil {
				raw = updated
			}
		}
	}
	if gc.TopP != nil {
		if cur := gjson.GetBytes(raw, "request.generationConfig.topP"); !cur.Exists() || cur.Float() != *gc.TopP {
			if updated, err := sjson.SetBytes(raw, "request.generationConfig.topP", *gc.TopP); err == nil {
				raw = updated
			}
		}
	}
	// hasThinking 分支：修饰符清掉 ThinkingConfig —— 内层还有 thinkingConfig 则删除
	if gc.ThinkingConfig == nil {
		if cur := gjson.GetBytes(raw, "request.generationConfig.thinkingConfig"); cur.Exists() {
			if updated, err := sjson.DeleteBytes(raw, "request.generationConfig.thinkingConfig"); err == nil {
				raw = updated
			}
		}
	}
	return raw
}

// envelopeModelAllowed：信封 model 只能是本次请求的入站名或映射后的上游名
// （含 reasoning modifier/legacy alias 剥离后的等价名）；其他模型一律拒绝。
// 通过后 passthroughEnvelope 会将它规范化为 UpstreamModelName。
func envelopeModelAllowed(model string, info *relaycommon.RelayInfo) bool {
	if model == "" || info.UpstreamModelName == "" {
		return false
	}
	for _, name := range []string{info.OriginModelName, info.UpstreamModelName} {
		if name != "" && (model == name || model == reasoning.BaseModelName(name)) {
			return true
		}
	}
	return false
}

// injectEnvelopeSystemPrompt：把渠道 SystemPrompt 语义施加到内层
// request.systemInstruction，与 gemini_handler 对 struct 的注入语义逐分支对齐：
//   - 内层无 SI / 无 parts       → 补 {"parts":[{"text":SystemPrompt}]}
//   - 有 parts 且 override 开    → 渠道提示词前置合并进第一个非空 text part
//   - 全是空 text part 且 override 开 → 前插一个渠道提示词 part
//   - 有 parts 且 override 关    → 客户端提示词原样保留
//
// 内层 SI 形状异常（非对象）时不碰，保真优先。任何 sjson/序列化失败都原样返回，
// 注入失败不升级为请求失败。
func injectEnvelopeSystemPrompt(info *relaycommon.RelayInfo, raw []byte) []byte {
	sp := info.ChannelSetting.SystemPrompt
	if sp == "" {
		return raw
	}
	si := gjson.GetBytes(raw, "request.systemInstruction")
	if si.Exists() && !si.IsObject() {
		return raw
	}
	if !si.Exists() || len(si.Get("parts").Array()) == 0 {
		created, err := common.Marshal(dto.GeminiChatContent{Parts: []dto.GeminiPart{{Text: sp}}})
		if err != nil {
			return raw
		}
		if updated, err := sjson.SetRawBytes(raw, "request.systemInstruction", created); err == nil {
			return updated
		}
		return raw
	}
	if !info.ChannelSetting.SystemPromptOverride {
		return raw
	}
	parts := si.Get("parts").Array()
	for i, part := range parts {
		if part.Get("text").String() == "" {
			continue
		}
		merged := sp + "\n" + part.Get("text").String()
		if updated, err := sjson.SetBytes(raw, fmt.Sprintf("request.systemInstruction.parts.%d.text", i), merged); err == nil {
			return updated
		}
		return raw
	}
	// 全是空 text part：前插渠道提示词 part。原 part 以 gjson.Raw 原字节拼接，
	// 不经 struct 往返（dto.GeminiPart 会丢未知字段）。
	textJSON, err := json.Marshal(sp)
	if err != nil {
		return raw
	}
	elems := make([]string, 0, len(parts)+1)
	elems = append(elems, `{"text":`+string(textJSON)+`}`)
	for _, part := range parts {
		elems = append(elems, part.Raw)
	}
	arr := []byte("[" + strings.Join(elems, ",") + "]")
	if updated, err := sjson.SetRawBytes(raw, "request.systemInstruction.parts", arr); err == nil {
		return updated
	}
	return raw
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

// convertToGeminiAndEnvelope：OpenAI/Claude/Responses 等异构入站统一走共享
// 转换（与 gemini 渠道同一条链），产出 GeminiChatRequest 后包 agy 信封出站。
func convertToGeminiAndEnvelope(c *gin.Context, info *relaycommon.RelayInfo, request any) (any, error) {
	result, err := service.ConvertRequest(c, info, types.RelayFormatGemini, request)
	if err != nil {
		return nil, err
	}
	geminiRequest, ok := result.Value.(*dto.GeminiChatRequest)
	if !ok {
		return nil, fmt.Errorf("antigravity channel: expected Gemini generateContent request, got %T", result.Value)
	}
	if len(geminiRequest.Contents) == 0 {
		return nil, errors.New("antigravity channel: contents is required")
	}
	return buildEnvelope(geminiRequest, info), nil
}

func (a *Adaptor) ConvertClaudeRequest(c *gin.Context, info *relaycommon.RelayInfo, req *dto.ClaudeRequest) (any, error) {
	if req == nil {
		return nil, errors.New("antigravity channel: request is nil")
	}
	return convertToGeminiAndEnvelope(c, info, req)
}

func (a *Adaptor) ConvertAudioRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.AudioRequest) (io.Reader, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertImageRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.ImageRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertOpenAIRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.GeneralOpenAIRequest) (any, error) {
	if request == nil {
		return nil, errors.New("antigravity channel: request is nil")
	}
	return convertToGeminiAndEnvelope(c, info, request)
}

func (a *Adaptor) ConvertRerankRequest(c *gin.Context, relayMode int, request dto.RerankRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertEmbeddingRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.EmbeddingRequest) (any, error) {
	return nil, errors.New("antigravity channel: endpoint not supported")
}

func (a *Adaptor) ConvertOpenAIResponsesRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.OpenAIResponsesRequest) (any, error) {
	return convertToGeminiAndEnvelope(c, info, &request)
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
// 渠道 key 双模：
//   - JSON（{"access_token":…}，ParseOAuthKey）→ Bearer 已刷新的 access_token
//     （直连 Google consumer 上游，凭据自动刷新链服务此形态）
//   - 纯文本 API key → Bearer 原文（上游为 agy 兼容中转站，key 即对方站令牌）
//
// UA 伪装与头集合两模一致（agy 上游按 UA 前缀识别客户端族）。
func (a *Adaptor) SetupRequestHeader(c *gin.Context, req *http.Header, info *relaycommon.RelayInfo) error {
	channel.SetupApiRequestHeader(info, c, req)

	bearer, err := resolveBearer(info.ApiKey)
	if err != nil {
		return err
	}

	req.Set("Authorization", "Bearer "+bearer)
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

// resolveBearer：渠道 key → 出站 Bearer 值。`{` 开头按 OAuth JSON 解析
// （取已刷新 access_token）；否则整 key 视为上游中转站的纯 API key。
func resolveBearer(apiKey string) (string, error) {
	trimmed := strings.TrimSpace(apiKey)
	if trimmed == "" {
		return "", errors.New("antigravity channel: empty channel key")
	}
	if !strings.HasPrefix(trimmed, "{") {
		return trimmed, nil
	}
	key, err := ParseOAuthKey(trimmed)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(key.AccessToken) == "" {
		return "", errors.New("antigravity channel: access_token is empty (refresh credential first)")
	}
	return key.AccessToken, nil
}

func (a *Adaptor) DoRequest(c *gin.Context, info *relaycommon.RelayInfo, requestBody io.Reader) (any, error) {
	return channel.DoApiRequest(a, c, info, requestBody)
}

// DoResponse：回包剥 {"response": …} 信封后复用 gemini 渠道的 handler。
// 分支镜像 gemini 适配器（adaptor.go DoResponse），按入站 RelayMode 选 handler，
// 与多格式入站（OpenAI/Claude/Responses/Gemini）一一对应：
//   - RelayModeResponses → Responses 形状回包（Responses 入站）
//   - RelayModeGemini    → Gemini 原生形状（agy 网关模式 / Gemini 原生入站）
//   - 默认（chat completions 等）→ OpenAI 形状（streamResponseGeminiChat2OpenAI，
//     Claude 入站由 handler 内部按 info.RelayFormat 适配）
func (a *Adaptor) DoResponse(c *gin.Context, resp *http.Response, info *relaycommon.RelayInfo) (usage any, err *types.NewAPIError) {
	// gemini 包避免反向依赖本包；剥壳 helper 放本包（unwrap.go），handler 转 gemini 包同名函数。
	if info.RelayMode == relayconstant.RelayModeResponses {
		if info.IsStream {
			return unwrapResponsesStreamHandler(c, info, resp)
		}
		return unwrapResponsesHandler(c, info, resp)
	}
	if info.RelayMode == relayconstant.RelayModeGemini {
		if info.IsStream {
			return unwrapStreamHandler(c, info, resp)
		}
		return unwrapHandler(c, info, resp)
	}
	if info.IsStream {
		return unwrapChatStreamHandler(c, info, resp)
	}
	return unwrapChatHandler(c, info, resp)
}

func (a *Adaptor) GetModelList() []string {
	return ModelList
}

func (a *Adaptor) GetChannelName() string {
	return ChannelName
}
