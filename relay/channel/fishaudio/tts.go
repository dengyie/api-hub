package fishaudio

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/gin-gonic/gin"
)

// TTSRequest is the request body for POST /v1/tts. The model goes in the
// `model` HTTP header (see constants.go), never in this body.
//
// All fields are optional on the upstream side; zero values are omitted so
// the upstream defaults apply. Extended consumers can override the common
// fields through `metadata` (e.g. {"mp3_bitrate":64,"prosody":{"speed":1.2}}).
type TTSRequest struct {
	Text        string   `json:"text"`
	ReferenceID string   `json:"reference_id,omitempty"`
	Format      string   `json:"format,omitempty"`
	MP3Bitrate  int      `json:"mp3_bitrate,omitempty"`
	SampleRate  int      `json:"sample_rate,omitempty"`
	Latency     string   `json:"latency,omitempty"`
	Prosody     *Prosody `json:"prosody,omitempty"`
	Normalize   *bool    `json:"normalize,omitempty"`
}

type Prosody struct {
	Speed float64 `json:"speed,omitempty"`
}

const defaultResponseFormat = "mp3"

var validFormats = map[string]string{
	"mp3":  "audio/mpeg",
	"wav":  "audio/wav",
	"pcm":  "audio/pcm",
	"opus": "audio/ogg",
}

// normalizeFormat maps the OpenAI-style response_format to a Fish Audio
// format. Anything outside the upstream enum collapses to mp3 so a bogus
// value never turns into an upstream 4xx.
func normalizeFormat(format string) string {
	format = strings.ToLower(strings.TrimSpace(format))
	if _, ok := validFormats[format]; !ok {
		return defaultResponseFormat
	}
	return format
}

func contentTypeByFormat(format string) string {
	if ct, ok := validFormats[format]; ok {
		return ct
	}
	return validFormats[defaultResponseFormat]
}

func handleTTSResponse(c *gin.Context, resp *http.Response, info *relaycommon.RelayInfo) (usage any, err *types.NewAPIError) {
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return nil, types.NewErrorWithStatusCode(
			fmt.Errorf("failed to read fishaudio response: %w", readErr),
			types.ErrorCodeReadResponseBodyFailed,
			http.StatusInternalServerError,
		)
	}
	defer resp.Body.Close()

	if len(body) == 0 {
		return nil, types.NewErrorWithStatusCode(
			fmt.Errorf("fishaudio returned an empty audio body"),
			types.ErrorCodeBadResponse,
			http.StatusBadGateway,
		)
	}

	format := defaultResponseFormat
	if v, ok := c.Get("response_format"); ok {
		if s, ok := v.(string); ok {
			format = normalizeFormat(s)
		}
	}

	c.Data(http.StatusOK, contentTypeByFormat(format), body)

	promptTokens := info.GetEstimatePromptTokens()
	if promptTokens <= 0 {
		// The audio path does not pre-estimate prompt tokens; fall back to a
		// character-based estimate so settlement never sees an empty usage.
		promptTokens = estimateTokens(info)
	}

	return &dto.Usage{
		PromptTokens:     promptTokens,
		CompletionTokens: 0,
		TotalTokens:      promptTokens,
	}, nil
}

// estimateTokens falls back to the input character count when the audio relay
// path did not pre-estimate prompt tokens. Fish Audio bills by UTF-8 bytes on
// paid models; characters are a close enough stand-in for settlement, and
// free-tier models settle at zero anyway.
func estimateTokens(info *relaycommon.RelayInfo) int {
	if info != nil {
		if req, ok := info.Request.(*dto.AudioRequest); ok && req != nil {
			if n := utf8.RuneCountInString(strings.TrimSpace(req.Input)); n > 0 {
				return n
			}
		}
	}
	return 1
}
