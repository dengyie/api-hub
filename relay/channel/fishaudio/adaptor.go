package fishaudio

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/dengyie/apihub/relay/channel"
	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relay/constant"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"

	"github.com/gin-gonic/gin"
)

// Adaptor serves Fish Audio's native OpenAPI v1. It is TTS-only: the channel
// exposes /v1/audio/speech and has no chat/completions endpoint upstream.
type Adaptor struct {
}

func (a *Adaptor) Init(info *relaycommon.RelayInfo) {
}

func (a *Adaptor) GetRequestURL(info *relaycommon.RelayInfo) (string, error) {
	baseURL := ""
	if info != nil && info.ChannelMeta != nil {
		baseURL = strings.TrimRight(strings.TrimSpace(info.ChannelBaseUrl), "/")
	}
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	return baseURL + "/v1/tts", nil
}

func (a *Adaptor) SetupRequestHeader(c *gin.Context, req *http.Header, info *relaycommon.RelayInfo) error {
	channel.SetupApiRequestHeader(info, c, req)
	req.Set("Authorization", "Bearer "+info.ApiKey)
	req.Set("Content-Type", "application/json")
	req.Set("Accept", "audio/mpeg")

	// The upstream model is selected through this header. ResolveModel must
	// run on every request: a missing/unknown value would make Fish Audio
	// silently bill the paid s3-pro model instead.
	modelName := info.UpstreamModelName
	if strings.TrimSpace(modelName) == "" {
		modelName = info.OriginModelName
	}
	req.Set("model", ResolveModel(modelName))

	return nil
}

func (a *Adaptor) ConvertAudioRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.AudioRequest) (io.Reader, error) {
	if info.RelayMode != constant.RelayModeAudioSpeech {
		return nil, errors.New("fish audio channel only supports audio speech")
	}

	text := strings.TrimSpace(request.Input)
	if text == "" {
		return nil, errors.New("input text is required")
	}

	fishReq := TTSRequest{
		Text:        request.Input,
		ReferenceID: strings.TrimSpace(request.Voice),
		Format:      normalizeFormat(request.ResponseFormat),
	}
	if request.Speed != nil && *request.Speed > 0 {
		fishReq.Prosody = &Prosody{Speed: *request.Speed}
	}

	// Let callers pass Fish-native options (mp3_bitrate, sample_rate, latency,
	// prosody, normalize, ...). Text is re-validated because metadata may
	// overwrite it.
	if len(request.Metadata) > 0 {
		if err := json.Unmarshal(request.Metadata, &fishReq); err != nil {
			return nil, fmt.Errorf("error unmarshalling metadata to fishaudio request: %w", err)
		}
		if strings.TrimSpace(fishReq.Text) == "" {
			return nil, errors.New("input text is required")
		}
		fishReq.Format = normalizeFormat(fishReq.Format)
	}

	jsonData, err := json.Marshal(fishReq)
	if err != nil {
		return nil, fmt.Errorf("error marshalling fishaudio request: %w", err)
	}

	c.Set("response_format", fishReq.Format)

	return bytes.NewReader(jsonData), nil
}

func (a *Adaptor) ConvertImageRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.ImageRequest) (any, error) {
	return nil, errors.New("fish audio channel does not support image generation")
}

func (a *Adaptor) ConvertOpenAIRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.GeneralOpenAIRequest) (any, error) {
	return nil, errors.New("fish audio channel only supports audio speech")
}

func (a *Adaptor) ConvertRerankRequest(c *gin.Context, relayMode int, request dto.RerankRequest) (any, error) {
	return nil, errors.New("fish audio channel does not support rerank")
}

func (a *Adaptor) ConvertEmbeddingRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.EmbeddingRequest) (any, error) {
	return nil, errors.New("fish audio channel does not support embeddings")
}

func (a *Adaptor) ConvertOpenAIResponsesRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.OpenAIResponsesRequest) (any, error) {
	return nil, errors.New("fish audio channel does not support responses")
}

func (a *Adaptor) ConvertClaudeRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.ClaudeRequest) (any, error) {
	return nil, errors.New("fish audio channel does not support Claude requests")
}

func (a *Adaptor) ConvertGeminiRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.GeminiChatRequest) (any, error) {
	return nil, errors.New("fish audio channel does not support Gemini requests")
}

func (a *Adaptor) DoRequest(c *gin.Context, info *relaycommon.RelayInfo, requestBody io.Reader) (any, error) {
	return channel.DoApiRequest(a, c, info, requestBody)
}

func (a *Adaptor) DoResponse(c *gin.Context, resp *http.Response, info *relaycommon.RelayInfo) (usage any, err *types.NewAPIError) {
	return handleTTSResponse(c, resp, info)
}

func (a *Adaptor) GetModelList() []string {
	return ModelList
}

func (a *Adaptor) GetChannelName() string {
	return ChannelName
}
