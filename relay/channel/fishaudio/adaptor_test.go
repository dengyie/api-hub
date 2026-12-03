package fishaudio

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relay/constant"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/gin-gonic/gin"
)

func newGinContext() (*gin.Context, *httptest.ResponseRecorder) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	req := httptest.NewRequest(http.MethodPost, "/v1/audio/speech", nil)
	req.Header.Set("Content-Type", "application/json")
	c.Request = req
	return c, rec
}

func TestResolveModelNeverFallsBackToPaid(t *testing.T) {
	cases := map[string]string{
		"":              DefaultFreeModel,
		"   ":           DefaultFreeModel,
		"s3-pro-free":   "s3-pro-free",
		"s2.1-pro-free": "s2.1-pro-free",
		// The public alias must land on the free model, not the paid one.
		PublicModel:                   DefaultFreeModel,
		"s1":                          DefaultFreeModel,
		"definitely-not-a-real-model": DefaultFreeModel,
	}
	for input, want := range cases {
		if got := ResolveModel(input); got != want {
			t.Fatalf("ResolveModel(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestModelListOnlyExposesPublicAlias(t *testing.T) {
	if len(ModelList) != 1 || ModelList[0] != PublicModel {
		t.Fatalf("ModelList = %v, want [%s]", ModelList, PublicModel)
	}
	got := (&Adaptor{}).GetModelList()
	if len(got) != 1 || got[0] != PublicModel {
		t.Fatalf("GetModelList() = %v, want [%s]", got, PublicModel)
	}
	// The public alias is advertised, but the upstream header it resolves to is
	// the zero-credit variant.
	if ResolveModel(PublicModel) != DefaultFreeModel {
		t.Fatalf("ResolveModel(%s) = %q, want %q", PublicModel, ResolveModel(PublicModel), DefaultFreeModel)
	}
}

func TestGetRequestURL(t *testing.T) {
	a := &Adaptor{}

	got, err := a.GetRequestURL(&relaycommon.RelayInfo{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := DefaultBaseURL + "/v1/tts"; got != want {
		t.Fatalf("default URL = %q, want %q", got, want)
	}

	got, err = a.GetRequestURL(&relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelBaseUrl: "https://proxy.example.com/"}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := "https://proxy.example.com/v1/tts"; got != want {
		t.Fatalf("custom URL = %q, want %q", got, want)
	}
}

func TestSetupRequestHeaderPinsModelHeader(t *testing.T) {
	a := &Adaptor{}
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{
		ApiKey:            "sk-fish-test",
		UpstreamModelName: "s2.1-pro-free",
	}}
	c, _ := newGinContext()

	header := http.Header{}
	if err := a.SetupRequestHeader(c, &header, info); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := header.Get("Authorization"); got != "Bearer sk-fish-test" {
		t.Fatalf("Authorization = %q", got)
	}
	if got := header.Get("model"); got != "s2.1-pro-free" {
		t.Fatalf("model header = %q, want s2.1-pro-free", got)
	}

	// A mapped/unknown upstream model must still be pinned to a free model.
	info.UpstreamModelName = "s3-pro"
	header = http.Header{}
	if err := a.SetupRequestHeader(c, &header, info); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := header.Get("model"); got != DefaultFreeModel {
		t.Fatalf("model header = %q, want %q", got, DefaultFreeModel)
	}

	// Falls back to the client model when no upstream name is set.
	info.UpstreamModelName = ""
	info.OriginModelName = "s2.1-pro-free"
	header = http.Header{}
	if err := a.SetupRequestHeader(c, &header, info); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := header.Get("model"); got != "s2.1-pro-free" {
		t.Fatalf("model header = %q, want s2.1-pro-free", got)
	}
}

func TestConvertAudioRequestMapsOpenAIFields(t *testing.T) {
	a := &Adaptor{}
	speed := 1.25
	info := &relaycommon.RelayInfo{RelayMode: constant.RelayModeAudioSpeech}
	c, _ := newGinContext()

	reader, err := a.ConvertAudioRequest(c, info, dto.AudioRequest{
		Input:          "你好，世界",
		Voice:          "voice-model-id",
		ResponseFormat: "wav",
		Speed:          &speed,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	body, _ := io.ReadAll(reader)

	var got TTSRequest
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("invalid JSON body: %v (%s)", err, body)
	}
	if got.Text != "你好，世界" {
		t.Fatalf("text = %q", got.Text)
	}
	if got.ReferenceID != "voice-model-id" {
		t.Fatalf("reference_id = %q", got.ReferenceID)
	}
	if got.Format != "wav" {
		t.Fatalf("format = %q", got.Format)
	}
	if got.Prosody == nil || got.Prosody.Speed != 1.25 {
		t.Fatalf("prosody = %#v", got.Prosody)
	}
	if v, ok := c.Get("response_format"); !ok || v != "wav" {
		t.Fatalf("response_format context = %#v", v)
	}
}

func TestConvertAudioRequestNormalizesUnknownFormat(t *testing.T) {
	a := &Adaptor{}
	info := &relaycommon.RelayInfo{RelayMode: constant.RelayModeAudioSpeech}
	c, _ := newGinContext()

	reader, err := a.ConvertAudioRequest(c, info, dto.AudioRequest{
		Input:          "hi",
		ResponseFormat: "flac", // not part of the upstream enum
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	body, _ := io.ReadAll(reader)
	var got TTSRequest
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("invalid JSON body: %v", err)
	}
	if got.Format != "mp3" {
		t.Fatalf("format = %q, want mp3", got.Format)
	}
}

func TestConvertAudioRequestMetadataOverride(t *testing.T) {
	a := &Adaptor{}
	info := &relaycommon.RelayInfo{RelayMode: constant.RelayModeAudioSpeech}
	c, _ := newGinContext()

	reader, err := a.ConvertAudioRequest(c, info, dto.AudioRequest{
		Input:    "hello",
		Metadata: json.RawMessage(`{"mp3_bitrate":64,"latency":"low"}`),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	body, _ := io.ReadAll(reader)
	var got TTSRequest
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("invalid JSON body: %v", err)
	}
	if got.MP3Bitrate != 64 {
		t.Fatalf("mp3_bitrate = %d, want 64", got.MP3Bitrate)
	}
	if got.Latency != "low" {
		t.Fatalf("latency = %q, want low", got.Latency)
	}
	// text must survive a metadata merge that does not set it
	if got.Text != "hello" {
		t.Fatalf("text = %q", got.Text)
	}
}

func TestConvertAudioRequestRejectsEmptyInput(t *testing.T) {
	a := &Adaptor{}
	info := &relaycommon.RelayInfo{RelayMode: constant.RelayModeAudioSpeech}
	c, _ := newGinContext()
	if _, err := a.ConvertAudioRequest(c, info, dto.AudioRequest{Input: "   "}); err == nil {
		t.Fatal("expected error for empty input")
	}
}

func TestConvertAudioRequestRejectsNonSpeechMode(t *testing.T) {
	a := &Adaptor{}
	info := &relaycommon.RelayInfo{RelayMode: constant.RelayModeAudioTranscription}
	c, _ := newGinContext()
	if _, err := a.ConvertAudioRequest(c, info, dto.AudioRequest{Input: "hi"}); err == nil {
		t.Fatal("expected error for non-speech mode")
	}
}

func TestHandleTTSResponseWritesAudio(t *testing.T) {
	c, rec := newGinContext()
	c.Set("response_format", "mp3")

	info := &relaycommon.RelayInfo{
		Request: &dto.AudioRequest{Input: "你好世界"},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("AUDIOBYTES")),
	}

	usageAny, apiErr := handleTTSResponse(c, resp, info)
	if apiErr != nil {
		t.Fatalf("unexpected error: %v", apiErr)
	}
	if rec.Body.String() != "AUDIOBYTES" {
		t.Fatalf("body = %q", rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "audio/mpeg" {
		t.Fatalf("content-type = %q", ct)
	}
	usage, ok := usageAny.(*dto.Usage)
	if !ok || usage == nil {
		t.Fatalf("usage = %#v", usageAny)
	}
	if usage.TotalTokens != 4 { // 4 runes in 你好世界
		t.Fatalf("total tokens = %d, want 4", usage.TotalTokens)
	}
}

func TestHandleTTSResponseRejectsEmptyBody(t *testing.T) {
	c, _ := newGinContext()
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("")),
	}
	if _, apiErr := handleTTSResponse(c, resp, &relaycommon.RelayInfo{}); apiErr == nil {
		t.Fatal("expected error for empty body")
	}
}
