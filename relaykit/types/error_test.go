package types

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type customTestError struct {
	Code int
}

func (e *customTestError) Error() string {
	return "custom test error"
}

func TestNewOpenAIError_PreservesUnderlyingError(t *testing.T) {
	orig := &customTestError{Code: 42}
	apiErr := NewOpenAIError(orig, ErrorCodeDoRequestFailed, http.StatusInternalServerError)
	require.NotNil(t, apiErr)

	var target *customTestError
	assert.True(t, errors.As(apiErr, &target), "errors.As should find underlying customTestError")
	assert.Equal(t, 42, target.Code)
	assert.True(t, errors.Is(apiErr, orig), "errors.Is should match original error")
}

func TestWithUpstreamErrorsPreserveEmptyTypeWhileDefaultingSerializedOutput(t *testing.T) {
	oaiErr := WithOpenAIError(OpenAIError{Message: "validation error"}, http.StatusUnprocessableEntity)
	require.NotNil(t, oaiErr)
	rawOAI, ok := oaiErr.RelayError.(OpenAIError)
	require.True(t, ok)
	assert.Empty(t, rawOAI.Type, "WithOpenAIError must not synthesize upstream_error into RelayError.Type")
	assert.Equal(t, ErrorCode("unknown_error"), oaiErr.GetErrorCode())
	assert.Equal(t, string(ErrorTypeUpstreamError), oaiErr.ToOpenAIError().Type)

	claudeErr := WithClaudeError(ClaudeError{Message: "invalid input"}, http.StatusBadRequest)
	require.NotNil(t, claudeErr)
	rawClaude, ok := claudeErr.RelayError.(ClaudeError)
	require.True(t, ok)
	assert.Empty(t, rawClaude.Type, "WithClaudeError must not synthesize upstream_error into RelayError.Type")
	assert.Equal(t, ErrorCode(ErrorTypeUpstreamError), claudeErr.GetErrorCode())
	assert.Equal(t, string(ErrorTypeUpstreamError), claudeErr.ToClaudeError().Type)
	assert.Equal(t, string(ErrorTypeUpstreamError), claudeErr.ToOpenAIError().Type)
}

// SetMessage 是控制器统一改写客户端错误正文的契约入口
//（controller/relay.go / responses_websocket.go 的 clientFacingRelayMessage）。
// 两个 To*Error 序列化器都必须尊重改写后的 e.Err，而不是回吐构造时
// RelayError 里存的原始上游文案 —— 否则改写对 ErrorTypeOpenAIError /
// ErrorTypeClaudeError 形态的错误静默失效。
func TestSetMessageOverridesSerializerMessage(t *testing.T) {
	t.Run("ToOpenAIError", func(t *testing.T) {
		apiErr := WithOpenAIError(OpenAIError{
			Message: "raw upstream message",
			Type:    "upstream_error",
			Code:    "some_code",
		}, http.StatusBadRequest)
		apiErr.SetMessage("client-facing message")

		out := apiErr.ToOpenAIError()
		assert.Equal(t, "client-facing message", out.Message)
		assert.Equal(t, "upstream_error", out.Type)
		assert.Equal(t, "some_code", out.Code)
	})

	t.Run("ToOpenAIError without SetMessage keeps upstream message", func(t *testing.T) {
		apiErr := WithOpenAIError(OpenAIError{
			Message: "raw upstream message",
			Type:    "upstream_error",
			Code:    "some_code",
		}, http.StatusBadRequest)

		assert.Equal(t, "raw upstream message", apiErr.ToOpenAIError().Message)
	})

	t.Run("ToClaudeError from OpenAI error", func(t *testing.T) {
		apiErr := WithOpenAIError(OpenAIError{
			Message: "raw upstream message",
			Type:    "upstream_error",
			Code:    "some_code",
		}, http.StatusBadRequest)
		apiErr.SetMessage("client-facing message")

		out := apiErr.ToClaudeError()
		assert.Equal(t, "client-facing message", out.Message)
	})

	t.Run("ToClaudeError from Claude error", func(t *testing.T) {
		apiErr := WithClaudeError(ClaudeError{
			Message: "raw upstream message",
			Type:    "upstream_error",
		}, http.StatusBadRequest)
		apiErr.SetMessage("client-facing message")

		out := apiErr.ToClaudeError()
		assert.Equal(t, "client-facing message", out.Message)
	})

	t.Run("ToClaudeError without SetMessage keeps upstream message", func(t *testing.T) {
		apiErr := WithClaudeError(ClaudeError{
			Message: "raw upstream message",
			Type:    "upstream_error",
		}, http.StatusBadRequest)

		assert.Equal(t, "raw upstream message", apiErr.ToClaudeError().Message)
	})
}
