package openai

import (
	"fmt"
	"io"
	"net/http"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/logger"
	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/dengyie/apihub/relay/helper"
	"github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/service"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func OaiResponsesHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
	defer service.CloseResponseBodyGracefully(resp)

	// read response body
	var responsesResponse dto.OpenAIResponsesResponse
	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeReadResponseBodyFailed, http.StatusInternalServerError)
	}
	// 上游对非流式 Responses 请求同样可能回 SSE body（强转流式/哨兵），嗅探还原后再解析。
	restoredBody, apiErr := guardNonStreamUpstreamBody(c, responseBody, "responses")
	if apiErr != nil {
		return nil, apiErr
	}
	responseBody = restoredBody
	err = common.Unmarshal(responseBody, &responsesResponse)
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}
	if oaiError := responsesResponse.GetOpenAIError(); oaiError != nil && oaiError.Type != "" {
		return nil, types.WithOpenAIError(*oaiError, resp.StatusCode)
	}
	// 反滥用哨兵判别：Responses 形态的哨兵 id 同样带 freeipblk/freeblock 标记。
	if sentinelText := responsesAntiProbeSentinelText(&responsesResponse); sentinelText != "" {
		return nil, types.NewOpenAIError(fmt.Errorf("上游反滥用哨兵拦截: %s", sentinelText), types.ErrorCodeUpstreamSentinelBlocked, http.StatusBadGateway)
	}

	info.ObserveResponseModel(responsesResponse.Model)
	responseBody = rewriteSGLangResponsesCreatedAt(info, responseBody, "created_at", responsesResponse.CreatedAt)
	if info != nil && info.OriginModelName != "" {
		responseBody = helper.RewriteResponsesResponseModelBytes(info, responseBody)
	}

	// 写入新的 response body
	service.IOCopyBytesGracefully(c, resp, responseBody)

	// compute usage
	usage := &dto.Usage{}
	service.ApplyResponsesUsage(usage, responsesResponse.Usage)
	// Count actual tool invocations from Output (not tool declarations).
	for _, output := range responsesResponse.Output {
		switch output.Type {
		case dto.BuildInCallWebSearchCall:
			info.CountBillableToolCall(dto.BuildInCallWebSearchCall, "")
		case dto.BuildInCallFileSearchCall:
			info.CountBillableToolCall(dto.BuildInCallFileSearchCall, "")
		case dto.BuildInCallFunctionCall:
			info.CountBillableToolCall(dto.BuildInCallFunctionCall, output.Name)
		}
	}

	imageCounter := &relaycommon.ImageGenerationCallCounter{}
	if !relaycommon.IsNonBillableResponsesStatus(responsesResponse.Status) {
		for i := range responsesResponse.Output {
			idx := i
			imageCounter.Observe(&responsesResponse.Output[i], &idx)
		}
	}
	imageCounter.Commit(info)

	return usage, nil
}

func OaiResponsesStreamHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
	if resp == nil || resp.Body == nil {
		logger.LogError(c, "invalid response or response body")
		return nil, types.NewError(fmt.Errorf("invalid response"), types.ErrorCodeBadResponse)
	}

	defer service.CloseResponseBodyGracefully(resp)

	accumulator := service.NewResponsesUsageAccumulator(info)

	if info != nil {
		if info.StreamStatus == nil {
			info.StreamStatus = relaycommon.NewStreamStatus()
		}
		info.StreamStatus.RequireTerminal()
	}

	if streamErr := helper.ToNewAPIError(helper.StreamScannerHandler(c, resp, info, func(data string, sr *helper.StreamResult) {

		// 检查当前数据是否包含 completed 状态和 usage 信息
		var streamResponse dto.ResponsesStreamResponse
		if err := common.UnmarshalJsonStr(data, &streamResponse); err != nil {
			logger.LogError(c, "failed to unmarshal stream response: "+err.Error())
			if !accumulator.HasBillableOutput() {
				sr.Stop(err)
				return
			}
			sr.Error(err)
			return
		}
		if streamResponse.Type == "response.completed" || streamResponse.Type == "response.done" ||
			(streamResponse.Response != nil && relaycommon.IsResponsesTerminalStatus(streamResponse.Response.Status)) {
			// 收到终止帧 ≠ 正常完成：incomplete（撞 max_output_tokens / 内容过滤）、
			// failed、cancelled 同样是终止。markTerminal 是先到先得，这里一律
			// MarkCompleted 会把 incomplete 永久记成 completed —— 面板归因、
			// 成功率统计、熔断判读全部跟着错，而且不会有任何报错。
			service.ObserveResponsesOutcome(info, &streamResponse)
		}
		if streamResponse.Response != nil {
			data = string(rewriteSGLangResponsesCreatedAt(info, []byte(data), "response.created_at", streamResponse.Response.CreatedAt))
		}
		if info != nil && info.OriginModelName != "" {
			data = helper.RewriteResponsesResponseModelString(info, data)
		}
		sendResponsesStreamData(c, streamResponse, data)
		accumulator.Observe(&streamResponse)
	})); streamErr != nil {
		// 上游故障导致的流中断：客户端已经收到了中断前的部分输出。结算不能跟着
		// 错误一起被丢弃，否则每一次中断的流都是免费的（WebSocket 路径在空闲
		// 超时和客户端断开时都会结算同一份部分用量）。是否真的结算由 controller
		// 在整轮重试失败后决定，避免重试成功时同一次请求结算两次。
		if info != nil && accumulator.HasBillableOutput() {
			usage := accumulator.Finish()
			if accumulator.EstimatedLocally() {
				common.SetContextKey(c, constant.ContextKeyLocalCountTokens, true)
			}
			if usage != nil && (usage.TotalTokens > 0 || accumulator.HasBillableToolOrImageOutput()) {
				info.RecordInterruptedUsage(usage)
			}
		}
		return nil, streamErr
	}

	common.SetContextKey(c, constant.ContextKeyResponseStreamStatus, info.StreamStatus)
	usage := accumulator.Finish()
	if accumulator.EstimatedLocally() {
		common.SetContextKey(c, constant.ContextKeyLocalCountTokens, true)
	}
	return usage, nil
}

func rewriteSGLangResponsesCreatedAt(info *relaycommon.RelayInfo, payload []byte, path string, createdAt dto.IntValue) []byte {
	if info.GetChannelType() != constant.ChannelTypeSGLang {
		return payload
	}
	if !gjson.GetBytes(payload, path).Exists() {
		return payload
	}
	patched, err := sjson.SetBytes(payload, path, int(createdAt))
	if err != nil {
		return payload
	}
	return patched
}
