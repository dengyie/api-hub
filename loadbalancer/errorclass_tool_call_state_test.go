package loadbalancer

import (
	"errors"
	"net/http"
	"testing"

	"github.com/dengyie/apihub/relaykit/types"
	"github.com/stretchr/testify/assert"
)

func TestIsUpstreamToolCallStateLostError(t *testing.T) {
	assert.False(t, IsUpstreamToolCallStateLostError(nil))

	for _, msg := range []string{
		"找不到可消费的工具调用状态：call_id=call_abc",
		"工具调用状态缺失, call_id=call_abc",
		"工具调用状态丢失, call_id=call_abc",
		"no consumable tool call state for call_id=call_abc",
		"tool call state not found",
		"No tool call state found for the given call_id",
		"unable to find tool call state",
		"Unknown Tool Call State: CALL_ID=call_abc",
	} {
		err := types.NewErrorWithStatusCode(errors.New(msg), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		assert.True(t, IsUpstreamToolCallStateLostError(err), "应当命中: %s", msg)
	}

	for _, msg := range []string{
		"The `reasoning_content` in the thinking mode must be passed back to the API.",
		`level "max" not supported, valid levels: low, medium, high`,
		"context_length_exceeded",
		"invalid json body",
		"",
		"工具调用状态校验失败：call_id 不能为空",
	} {
		err := types.NewErrorWithStatusCode(errors.New(msg), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		assert.False(t, IsUpstreamToolCallStateLostError(err), "不应命中: %s", msg)
	}

	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests} {
		err := types.NewErrorWithStatusCode(
			errors.New("找不到可消费的工具调用状态：call_id=call_abc"),
			types.ErrorCodeBadResponseStatusCode,
			code,
		)
		assert.False(t, IsUpstreamToolCallStateLostError(err), "状态码 %d 不应命中", code)
	}
}
