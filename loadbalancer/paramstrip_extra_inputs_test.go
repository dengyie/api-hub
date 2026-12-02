package loadbalancer

import (
	"errors"
	"net/http"
	"testing"

	"github.com/dengyie/apihub/relaykit/types"
)

// pydantic v2 措辞 "Extra inputs are not permitted"（v1 是 "extra fields not
// permitted"）。生产渠道 #477（2026-12-01～02）的真实报文全部是 v2 形态，旧判据
// 一条都不认，于是 thinking 从未被学会裁剪。
func TestIsParamNotSupportedError_PydanticV2ExtraInputs(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		msg       string
		wantParam string
		wantOK    bool
	}{
		{"top-level thinking", http.StatusBadRequest, "thinking: Extra inputs are not permitted", "thinking", true},
		{"top-level web_search_options", http.StatusBadRequest, "web_search_options: Extra inputs are not permitted", "web_search_options", true},
		{"body-prefixed loc", http.StatusBadRequest, "body.thinking: Extra inputs are not permitted", "thinking", true},
		{"422 strict path", http.StatusUnprocessableEntity, "thinking: Extra inputs are not permitted", "thinking", true},
		{"message name", http.StatusBadRequest, "messages.4.name: Extra inputs are not permitted", "message_name", true},
		{"message reasoning_content", http.StatusBadRequest, "messages.2.reasoning_content: Extra inputs are not permitted", "reasoning_content", true},
		{"content part cache_control", http.StatusBadRequest, "messages.3.content.0.cache_control: Extra inputs are not permitted", "cache_control", true},
		{"nested content part unknown field", http.StatusBadRequest, "messages.3.content.0.unknown_foo: Extra inputs are not permitted", "", false},
		// 嵌套字段不得被误认成同名顶层参数。
		{"nested name not top-level", http.StatusBadRequest, "tools.0.function.name: Extra inputs are not permitted", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := types.WithOpenAIError(types.OpenAIError{Message: tc.msg, Type: "invalid_request_error"}, tc.status)
			param, ok := IsParamNotSupportedError(err)
			if ok != tc.wantOK || param != tc.wantParam {
				t.Fatalf("IsParamNotSupportedError(%q) = (%q, %v), want (%q, %v)", tc.msg, param, ok, tc.wantParam, tc.wantOK)
			}
		})
	}
}

func TestIsParamNotSupportedError_ExtraInputsIgnoresUnrelated5xx(t *testing.T) {
	err := types.NewErrorWithStatusCode(errors.New("upstream crashed: connection reset"), types.ErrorCodeBadResponseStatusCode, http.StatusBadGateway)
	if param, ok := IsParamNotSupportedError(err); ok {
		t.Fatalf("unexpected param %q for unrelated 5xx", param)
	}
}
