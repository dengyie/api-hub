package openai

import (
	"testing"

	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 生产实证（2026-12-10，渠道 #78 cpa-kunyou）：kunyou 网关对无参 function 工具
// （parameters 缺失或 properties 为空）稳定回 400 "untagged enum ResponseInput"，
// 注入占位属性后稳定 200。ZCode / MCP 客户端的无参工具正是这种 schema。
func TestSanitizeEmptyToolParameters(t *testing.T) {
	kunyouInfo := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:      78,
			ChannelBaseUrl: "https://api.kunyou.asia",
		},
	}
	normalInfo := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:      518,
			ChannelBaseUrl: "https://api.lighthouse.link",
		},
	}

	t.Run("missing parameters padded on kunyou channel", func(t *testing.T) {
		req := &dto.GeneralOpenAIRequest{
			Tools: []dto.ToolCallRequest{
				{Type: "function", Function: dto.FunctionRequest{Name: "get_time"}},
			},
		}
		SanitizeEmptyToolParameters(req, kunyouInfo)
		params, ok := req.Tools[0].Function.Parameters.(map[string]any)
		require.True(t, ok)
		props, ok := params["properties"].(map[string]any)
		require.True(t, ok)
		assert.Len(t, props, 1)
	})

	t.Run("empty properties padded on kunyou channel", func(t *testing.T) {
		req := &dto.GeneralOpenAIRequest{
			Tools: []dto.ToolCallRequest{
				{Type: "function", Function: dto.FunctionRequest{
					Name:       "get_time",
					Parameters: map[string]any{"type": "object", "properties": map[string]any{}},
				}},
			},
		}
		SanitizeEmptyToolParameters(req, kunyouInfo)
		params := req.Tools[0].Function.Parameters.(map[string]any)
		props := params["properties"].(map[string]any)
		assert.Len(t, props, 1)
	})

	t.Run("non-empty properties untouched", func(t *testing.T) {
		original := map[string]any{"city": map[string]any{"type": "string"}}
		req := &dto.GeneralOpenAIRequest{
			Tools: []dto.ToolCallRequest{
				{Type: "function", Function: dto.FunctionRequest{
					Name:       "get_weather",
					Parameters: map[string]any{"type": "object", "properties": original},
				}},
			},
		}
		SanitizeEmptyToolParameters(req, kunyouInfo)
		params := req.Tools[0].Function.Parameters.(map[string]any)
		assert.Equal(t, original, params["properties"])
	})

	t.Run("no padding on non-kunyou channel", func(t *testing.T) {
		req := &dto.GeneralOpenAIRequest{
			Tools: []dto.ToolCallRequest{
				{Type: "function", Function: dto.FunctionRequest{Name: "get_time"}},
			},
		}
		SanitizeEmptyToolParameters(req, normalInfo)
		assert.Nil(t, req.Tools[0].Function.Parameters)
	})

	t.Run("non-map parameters (stringified schema) untouched", func(t *testing.T) {
		req := &dto.GeneralOpenAIRequest{
			Tools: []dto.ToolCallRequest{
				{Type: "function", Function: dto.FunctionRequest{
					Name:       "get_time",
					Parameters: `{"type":"object"}`,
				}},
			},
		}
		SanitizeEmptyToolParameters(req, kunyouInfo)
		assert.Equal(t, `{"type":"object"}`, req.Tools[0].Function.Parameters)
	})

	t.Run("custom tools untouched", func(t *testing.T) {
		req := &dto.GeneralOpenAIRequest{
			Tools: []dto.ToolCallRequest{
				{Type: "custom", Function: dto.FunctionRequest{Name: "freeform"}},
			},
		}
		SanitizeEmptyToolParameters(req, kunyouInfo)
		assert.Nil(t, req.Tools[0].Function.Parameters)
	})

	t.Run("channel name fingerprint matches", func(t *testing.T) {
		info := &relaycommon.RelayInfo{
			ChannelMeta: &relaycommon.ChannelMeta{
				ChannelName: "cpa-kunyou",
			},
		}
		assert.True(t, IsKunyouStyleResponsesRelay(info))
		assert.False(t, IsKunyouStyleResponsesRelay(normalInfo))
		assert.False(t, IsKunyouStyleResponsesRelay(nil))
	})

	t.Run("does not mutate caller shared Tools slice or Parameters map on retry", func(t *testing.T) {
		origEmptyProps := map[string]any{}
		origParams := map[string]any{"type": "object", "properties": origEmptyProps}
		sharedTools := []dto.ToolCallRequest{
			{Type: "function", Function: dto.FunctionRequest{
				Name:       "get_time",
				Parameters: origParams,
			}},
		}
		req := &dto.GeneralOpenAIRequest{Tools: sharedTools}
		SanitizeEmptyToolParameters(req, kunyouInfo)

		// 新切片必须带 _schema_padding
		sanitizedParams, ok := req.Tools[0].Function.Parameters.(map[string]any)
		require.True(t, ok)
		sanitizedProps, ok := sanitizedParams["properties"].(map[string]any)
		require.True(t, ok)
		assert.Contains(t, sanitizedProps, "_schema_padding")

		// 原始切片与原始 map 绝不可被就地污染（换渠道重试仍干净）
		rawOrigParams, ok := sharedTools[0].Function.Parameters.(map[string]any)
		require.True(t, ok)
		rawOrigProps, ok := rawOrigParams["properties"].(map[string]any)
		require.True(t, ok)
		assert.Empty(t, rawOrigProps)
		assert.Empty(t, origEmptyProps)
		assert.Equal(t, map[string]any{"type": "object", "properties": origEmptyProps}, origParams)
	})
}
