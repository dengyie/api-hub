package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/dto"
	"github.com/dengyie/apihub/loadbalancer"
	"github.com/dengyie/apihub/model"
	relaycommon "github.com/dengyie/apihub/relay/common"
	kitdto "github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/setting/system_setting"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestShouldRetryRelayErrorHonorsChannelPinOnChannelError(t *testing.T) {
	err := types.NewError(errors.New("channel failed"), types.ErrorCodeChannelNoAvailableKey)
	for _, test := range []struct {
		name      string
		pin       *dto.ChannelPin
		wantRetry bool
	}{
		{name: "unrestricted channel error", wantRetry: true},
		{
			name: "single attempt pin suppresses channel error retry",
			pin: &dto.ChannelPin{
				ChannelId: 1, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt,
			},
			wantRetry: false,
		},
		{
			name: "origin task pin permits retry on the same channel",
			pin: &dto.ChannelPin{
				ChannelId: 1, Source: dto.PinSourceOriginTask, Rank: dto.PinRankOriginTask, RetryMode: dto.PinRetrySameChannel,
			},
			wantRetry: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			if test.pin != nil {
				GetChannelConstraints(c).AddPin(*test.pin)
			}
			assert.Equal(t, test.wantRetry, ShouldRetryRelayError(c, err, 1))
		})
	}
}

func TestProcessChannelErrorMasksDisableReasonAndNotification(t *testing.T) {
	previousDB, previousType := model.DB, common.MainDatabaseType()
	previousCache, previousRedis := common.MemoryCacheEnabled, common.RedisEnabled
	previousAutoDisable, previousErrorLog := common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled
	previousNotifyLimit := constant.NotifyLimitCount
	previousClient, previousWorker := httpClient, system_setting.WorkerUrl
	fetch := system_setting.GetFetchSetting()
	previousFetch := *fetch
	t.Cleanup(func() {
		model.DB = previousDB
		common.SetMainDatabaseType(previousType)
		common.MemoryCacheEnabled, common.RedisEnabled = previousCache, previousRedis
		common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = previousAutoDisable, previousErrorLog
		constant.NotifyLimitCount = previousNotifyLimit
		httpClient, system_setting.WorkerUrl = previousClient, previousWorker
		*fetch = previousFetch
	})
	database, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := database.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, database.AutoMigrate(&model.Channel{}, &model.Ability{}, &model.User{}))
	model.DB = database
	common.SetMainDatabaseType(common.DatabaseTypeSQLite)
	common.MemoryCacheEnabled, common.RedisEnabled = false, false
	common.AutomaticDisableChannelEnabled, constant.ErrorLogEnabled = true, false
	constant.NotifyLimitCount = 10
	channel := &model.Channel{Name: "relay-review", Key: "fixture-key", Type: 1, Status: common.ChannelStatusEnabled, Group: "default", Models: "test-model"}
	require.NoError(t, channel.Insert())
	notifications := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		notifications <- body
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	httpClient, system_setting.WorkerUrl = server.Client(), ""
	fetch.EnableSSRFProtection = false
	settings, err := common.Marshal(kitdto.UserSetting{NotifyType: kitdto.NotifyTypeWebhook, WebhookUrl: server.URL})
	require.NoError(t, err)
	root := &model.User{Username: "notification-test-root", Role: common.RoleRootUser, Status: common.UserStatusEnabled, Setting: string(settings)}
	require.NoError(t, database.Create(root).Error)
	notifyKey := fmt.Sprintf("%d:%s:%s", root.Id, formatNotifyType(channel.Id, common.ChannelStatusAutoDisabled), time.Now().Format("2006010215"))
	notifyLimitStore.Delete(notifyKey)
	t.Cleanup(func() { notifyLimitStore.Delete(notifyKey) })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	apiErr := types.NewErrorWithStatusCode(errors.New("upstream https://private.example.com/path?token=review-token api_key:review-secret"), types.ErrorCodeChannelNoAvailableKey, http.StatusUnauthorized)
	ProcessChannelError(c, types.ChannelError{ChannelId: channel.Id, ChannelName: channel.Name, AutoBan: true}, apiErr, nil)
	var notification WebhookPayload
	select {
	case payload := <-notifications:
		require.NoError(t, common.Unmarshal(payload, &notification))
	case <-time.After(5 * time.Second):
		t.Fatal("automatic channel-disable notification was not delivered")
	}
	loaded, err := model.GetChannelById(channel.Id, true)
	require.NoError(t, err)
	assert.Equal(t, common.ChannelStatusAutoDisabled, loaded.Status)
	wantReason := "status_code=401, upstream https://***.com/***?token=*** api_key:***"
	assert.Equal(t, wantReason, loaded.GetOtherInfo()["status_reason"])
	assert.Contains(t, notification.Content, wantReason)
	assert.NotContains(t, notification.Content, "review-token")
	assert.NotContains(t, notification.Content, "review-secret")
	assert.Equal(t, http.StatusUnauthorized, apiErr.StatusCode)
}

func TestDecideRelayRetryReasons(t *testing.T) {
	upstream := func(status int) *types.NewAPIError {
		return types.NewOpenAIError(errors.New("upstream"), types.ErrorCodeBadResponseStatusCode, status)
	}
	for _, tc := range []struct {
		name    string
		err     *types.NewAPIError
		retries int
		setup   func(*gin.Context)
		want    PolicyDecision
	}{
		{name: "retry status matched", err: upstream(http.StatusTooManyRequests), retries: 1, want: PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}},
		{name: "status outside retry rules", err: upstream(http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "stop", Reason: "status_not_retryable", Source: "global"}},
		{name: "generic 422 does not retry by default", err: upstreamError(http.StatusUnprocessableEntity, "invalid schema for response_format"), retries: 1, want: PolicyDecision{Action: "stop", Reason: "status_not_retryable", Source: "global"}},
		{name: "422 rate limit still retries via heuristic", err: upstreamError(http.StatusUnprocessableEntity, "rate limit exceeded (RPM)"), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_rate_limited", Source: "loadbalancer"}},
		{name: "unsupported param 400 retries", err: types.NewOpenAIError(errors.New("unsupported parameter: thinking"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "bad_request_retry", Source: "loadbalancer"}},
		{name: "stream broken retries", err: types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{ChannelID: 1, Reason: "scanner error"}, types.ErrorCodeBadResponseBody, http.StatusBadGateway), retries: 1, want: PolicyDecision{Action: "retry", Reason: "stream_broken", Source: "loadbalancer"}},
		{name: "upstream quota exhausted 400 retries", err: types.NewOpenAIError(errors.New("credit insufficient balance: balance=0 required=9952"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_quota_exhausted", Source: "loadbalancer"}},
		{name: "upstream session routing missing 400 retries", err: types.NewOpenAIError(errors.New("Request is missing x-opencode-session and cannot be routed efficiently."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_routing_error", Source: "loadbalancer"}},
		{name: "upstream permission denied 403 retries", err: types.NewOpenAIError(errors.New("无权访问 按量分组 分组"), types.ErrorCodeBadResponseStatusCode, http.StatusForbidden), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_permission_denied", Source: "loadbalancer"}},
		{name: "upstream tokenplan model unsupported 404 retries", err: types.NewOpenAIError(errors.New("deepseek-v4-flash is not supported by TokenPlan"), types.ErrorCodeBadResponseStatusCode, http.StatusNotFound), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_permission_denied", Source: "loadbalancer"}},
		{name: "upstream relay bad response status code 400 retries", err: types.NewOpenAIError(errors.New("来自上游渠道的报错: bad response status code 400 (request id: 202609281247566269176407PebRmdX)"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}},
		{name: "upstream thinking mode history reasoning_content 400 retries", err: types.NewOpenAIError(errors.New("The `reasoning_content` in the thinking mode must be passed back to the API. (request_id: 3392e26e-fd8c-4a6d-ba03-2982501fdef1)"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "thinking_history_incompatible", Source: "loadbalancer"}},
		{name: "upstream concurrency limit 400 retries", err: types.NewOpenAIError(errors.New("您已达到并发请求数限制：最多同时处理1个请求"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_rate_limited", Source: "loadbalancer"}},
		{name: "capacity error retries without skip retry", err: types.NewOpenAIError(errors.New("Selected model is at capacity. Please try a different model."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_rate_limited", Source: "loadbalancer"}},
		{name: "capacity error with skip retry stops", err: types.NewOpenAIError(errors.New("Selected model is at capacity. Please try a different model."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest, types.ErrOptionWithSkipRetry()), retries: 1, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		{name: "structured server overloaded with skip retry stops", err: types.WithOpenAIError(types.OpenAIError{Code: "server_overloaded", Message: "The server is overloaded."}, http.StatusBadRequest, types.ErrOptionWithSkipRetry()), retries: 1, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		{name: "local capacity wording with skip retry stops", err: types.NewErrorWithStatusCode(errors.New("request capacity exceeded by local policy"), types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry()), retries: 1, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		{name: "capacity error respects retry budget", err: types.NewOpenAIError(errors.New("Selected model is at capacity. Please try a different model."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 0, want: PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}},
		{name: "attempt budget exhausted", err: upstream(http.StatusTooManyRequests), retries: 0, want: PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}},
		// 504/524 曾在 always-skip 清单里永不重试；现放开为常规可重试（见
		// status_code_ranges.go 的注释）：慢上游网关超时改为换渠道故障转移。
		{name: "upstream gateway timeout 504 retries", err: upstream(http.StatusGatewayTimeout), retries: 1, want: PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}},
		{name: "success status never retries", err: upstream(http.StatusOK), retries: 1, want: PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}},
		// 哨兵拦截（200 + 伪正常回复）携带专属错误码：必须先于 2xx 排除与
		// alwaysSkipCodes 闸门换渠道重试（哨兵形态同时满足两种拦截，闸门后即死代码）。
		{name: "upstream sentinel blocked on 200 retries", err: types.NewOpenAIError(errors.New("上游反滥用哨兵拦截: 当前网络的请求存在异常，已被临时限制访问"), types.ErrorCodeUpstreamSentinelBlocked, http.StatusBadGateway), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_sentinel_blocked", Source: "loadbalancer"}},
		{name: "upstream sentinel blocked respects budget", err: types.NewOpenAIError(errors.New("上游反滥用哨兵拦截"), types.ErrorCodeUpstreamSentinelBlocked, http.StatusBadGateway), retries: 0, want: PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}},
		{name: "skip retry error", err: types.NewErrorWithStatusCode(errors.New("local"), types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry()), retries: 1, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		// 本地计费错误（用户自身欠费 403）带 skipRetry 标记，必须先于权限
		// 启发式：否则 "403 即上游权限错误" 会把本地 403 反复换渠道重试，
		// 烧完整轮预算还把客户端错误伪装成可重试故障。
		{name: "local insufficient quota 403 never retries", err: types.NewErrorWithStatusCode(fmt.Errorf("用户额度不足, 剩余额度: ＄0.000001"), types.ErrorCodeInsufficientUserQuota, http.StatusForbidden, types.ErrOptionWithSkipRetry()), retries: 3, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		// 上游订阅失效（2026-11-15 渠道 #365 火山 CodingPlan 生产故障形状，
		// HTTP 400 + 订阅过期描述）归入权限分类，同请求内换渠道重试。
		{name: "upstream invalid subscription 400 retries", err: types.NewOpenAIError(errors.New("Your account (2130009832) does not have a valid CodingPlan subscription, or your subscription has expired."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 3, want: PolicyDecision{Action: "retry", Reason: "upstream_permission_denied", Source: "loadbalancer"}},
		{name: "upstream invalid subscription structured code retries", err: types.WithOpenAIError(types.OpenAIError{Code: "InvalidSubscription", Message: "subscription unavailable"}, http.StatusBadRequest), retries: 3, want: PolicyDecision{Action: "retry", Reason: "upstream_permission_denied", Source: "loadbalancer"}},
		{name: "channel error retries", err: types.NewError(errors.New("no key"), types.ErrorCodeChannelNoAvailableKey), retries: 1, want: PolicyDecision{Action: "retry", Reason: "channel_error", Source: "system"}},
		// "channel:" 前缀错误曾经无条件换渠道重试，绕过了上面两道闸门。
		{name: "channel error respects budget", err: types.NewError(errors.New("no key"), types.ErrorCodeChannelNoAvailableKey), retries: 0, want: PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}},
		{name: "channel error respects skip retry", err: types.NewError(errors.New("local override rejected"), types.ErrorCodeChannelParamOverrideInvalid, types.ErrOptionWithSkipRetry()), retries: 1, want: PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}},
		// TTFT 超时的错误码就是 channel:response_time_exceeded（IsChannelError 判前缀），
		// 它此前被 channel_error 分支抢先命中，导致 ttft_timeout 永不可达。
		{name: "ttft timeout reports its own reason", err: types.NewErrorWithStatusCode(&loadbalancer.TTFTTimeoutError{ChannelID: 1, TimeoutMs: 30000}, types.ErrorCodeChannelResponseTimeExceeded, http.StatusGatewayTimeout), retries: 2, want: PolicyDecision{Action: "retry", Reason: "ttft_timeout", Source: "loadbalancer"}},
		{name: "ttft timeout respects budget", err: types.NewErrorWithStatusCode(&loadbalancer.TTFTTimeoutError{ChannelID: 1, TimeoutMs: 30000}, types.ErrorCodeChannelResponseTimeExceeded, http.StatusGatewayTimeout), retries: 0, want: PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}},
		{name: "single attempt pin", err: upstream(http.StatusTooManyRequests), retries: 1, setup: func(c *gin.Context) {
			GetChannelConstraints(c).AddPin(dto.ChannelPin{ChannelId: 1, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt})
		}, want: PolicyDecision{Action: "stop", Reason: "pinned_channel", Source: "channel_constraint"}},
		{name: "strict session", err: upstream(http.StatusTooManyRequests), retries: 1, setup: func(c *gin.Context) {
			c.Set(ginKeyChannelAffinitySkipRetry, true)
			RequestPolicy(c).SessionModeSource = "global"
		}, want: PolicyDecision{Action: "stop", Reason: "strict_session", Source: "global"}},
		{name: "nil error", retries: 1, want: PolicyDecision{Action: "stop", Reason: "request_completed", Source: "system"}},
		{name: "client aborted never retries", err: types.NewClientAbortedError(context.Canceled), retries: 3, want: PolicyDecision{Action: "stop", Reason: "client_aborted", Source: "local"}},
		{name: "response committed never retries", err: upstream(http.StatusBadGateway), retries: 2, setup: func(c *gin.Context) {
			_, _ = c.Writer.Write([]byte("data: partial response\n\n"))
		}, want: PolicyDecision{Action: "stop", Reason: "response_committed", Source: "system"}},
		{name: "stream ping keepalive written without content still retries", err: upstream(http.StatusBadGateway), retries: 2, setup: func(c *gin.Context) {
			common.SetContextKey(c, constant.ContextKeyRelayInfo, &relaycommon.RelayInfo{
				IsStream:              true,
				ReceivedResponseCount: 0,
				ReceivedContentBytes:  0,
			})
			_, _ = c.Writer.Write([]byte(": PING\n\n"))
		}, want: PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}},
		{name: "stream content delivered never retries", err: upstream(http.StatusBadGateway), retries: 2, setup: func(c *gin.Context) {
			common.SetContextKey(c, constant.ContextKeyRelayInfo, &relaycommon.RelayInfo{
				IsStream:                    true,
				ReceivedResponseCount:       1,
				ReceivedContentBytes:        25,
				ReceivedVisibleContentBytes: 25,
			})
			_, _ = c.Writer.Write([]byte("data: {\"choices\":[...]}\n\n"))
		}, want: PolicyDecision{Action: "stop", Reason: "response_committed", Source: "system"}},
		// 只写出结构帧（role-only delta、typed 状态事件）就断流：客户端画面上
		// 仍是空白，不能因为 Written() 已置位就放弃换渠道，否则用户只看到 502 断流。
		{name: "stream structural frame only still retries", err: upstream(http.StatusBadGateway), retries: 2, setup: func(c *gin.Context) {
			common.SetContextKey(c, constant.ContextKeyRelayInfo, &relaycommon.RelayInfo{
				IsStream:              true,
				ReceivedResponseCount: 1,
				ReceivedContentBytes:  38,
			})
			_, _ = c.Writer.Write([]byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n"))
		}, want: PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}},
		{name: "upstream model disabled on gateway 400 retries", err: types.NewOpenAIError(errors.New("model is disabled on this gateway: deepseek/deepseek-v4.1-flash"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "model_unavailable_retry", Source: "loadbalancer"}},
		{name: "coarena model_off 400 retries", err: types.NewOpenAIError(errors.New("MiniMax M3.1 Flash (minimax-m3-1-flash) is turned off on the Coarena Model API right now. Pick another model, or try again later."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "model_unavailable_retry", Source: "loadbalancer"}},
		{name: "upstream russian model temporarily unavailable 400 retries", err: types.NewOpenAIError(errors.New("Модель glm-5.3-flash сейчас недоступна. Открой список моделей и выбери другую."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "model_unavailable_retry", Source: "loadbalancer"}},
		{name: "upstream model temporarily unavailable 400 retries", err: types.NewOpenAIError(errors.New("模型 'deepseek-v4-pro-free' 暂不可用，请稍后重试。"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}},
		{name: "upstream user type restriction 400 retries", err: types.NewOpenAIError(errors.New("model glm-5.3 is not allowed for user type personal_free_user"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest), retries: 1, want: PolicyDecision{Action: "retry", Reason: "upstream_permission_denied", Source: "loadbalancer"}},
		{name: "empty stream budget exhausted never retries", err: types.NewErrorWithStatusCode(&loadbalancer.EmptyStreamBudgetError{ChannelID: 1}, types.ErrorCodeEmptyStreamBudgetExhausted, http.StatusBadGateway, types.ErrOptionWithSkipRetry()), retries: 3, want: PolicyDecision{Action: "stop", Reason: "empty_stream_budget_exhausted", Source: "loadbalancer"}},
		{name: "retry safety deadline exceeded never retries", err: types.NewErrorWithStatusCode(&loadbalancer.RetryDeadlineError{ChannelID: 1}, types.ErrorCodeRetryDeadlineExceeded, http.StatusGatewayTimeout, types.ErrOptionWithSkipRetry()), retries: 3, want: PolicyDecision{Action: "stop", Reason: "retry_deadline_exceeded", Source: "loadbalancer"}},
		{name: "empty stream still retries", err: types.NewErrorWithStatusCode(&loadbalancer.EmptyStreamError{ChannelID: 1}, types.ErrorCodeBadResponseBody, http.StatusBadGateway), retries: 2, want: PolicyDecision{Action: "retry", Reason: "empty_stream", Source: "loadbalancer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			if tc.setup != nil {
				tc.setup(c)
			}
			decision := DecideRelayRetry(c, tc.err, tc.retries)
			assert.Equal(t, tc.want, decision)
			assert.Equal(t, tc.want.Action == "retry", ShouldRetryRelayError(c, tc.err, tc.retries))
		})
	}
}

func TestRequestPolicyEventsReachLogAdminInfo(t *testing.T) {
	previousAutoDisable := common.AutomaticDisableChannelEnabled
	common.AutomaticDisableChannelEnabled = true
	t.Cleanup(func() { common.AutomaticDisableChannelEnabled = previousAutoDisable })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	c.Set("auto_ban", true)
	c.Set("channel_id", 7)
	state := RequestPolicy(c)
	state.BeginAttempt(&model.Channel{Id: 7}, "default")
	apiErr := types.NewOpenAIError(errors.New("invalid credential"), types.ErrorCodeBadResponseStatusCode, http.StatusUnauthorized)
	RecordPolicyFailure(c, 7, apiErr, DecideRelayRetry(c, apiErr, 0))

	failed := model.NewLogOther()
	AppendRelayLogAdminInfo(c, nil, failed)
	events, ok := failed.Snapshot()["admin_info"].(map[string]any)["request_policy"].([]PolicyEvent)
	require.True(t, ok, "a failed relay exposes its decision events to administrators")
	require.Len(t, events, 3)
	assert.Equal(t, PolicyDecision{Action: "attempt", Reason: "channel_selected", Source: "routing"}, events[0].Decision)
	assert.Equal(t, "default", events[0].Group)
	assert.Equal(t, PolicyDecision{Action: "failure", Reason: "upstream_failure", Source: "upstream"}, events[1].Decision)
	assert.Equal(t, http.StatusUnauthorized, events[1].Status)
	assert.Equal(t, PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}, events[2].Decision)
	assert.Equal(t, "channel_disable_requested", events[2].Health, "the health entry follows the automatic disable rules")
	common.SetContextKey(c, constant.ContextKeyChannelIsMultiKey, true)
	RecordPolicyFailure(c, 7, apiErr, DecideRelayRetry(c, apiErr, 0))
	assert.Equal(t, "key_disable_requested", state.Events()[4].Health)

	state.BeginAttempt(&model.Channel{Id: 8}, "default")
	c.Set("channel_id", 8)
	MarkRequestPolicySuccess(c, nil)
	MarkRequestPolicySuccess(c, nil)
	succeeded := model.NewLogOther()
	AppendRelayLogAdminInfo(c, nil, succeeded)
	events, ok = succeeded.Snapshot()["admin_info"].(map[string]any)["request_policy"].([]PolicyEvent)
	require.True(t, ok, "a successful relay exposes its decision events to administrators")
	require.Len(t, events, 7, "the outcome is recorded once")
	assert.Equal(t, PolicyDecision{Action: "success", Reason: "request_completed", Source: "upstream"}, events[6].Decision)
	assert.Equal(t, 8, events[6].ChannelID)
	assert.Equal(t, 2, events[6].Attempt)
	assert.True(t, state.Successful)

	untouched, _ := gin.CreateTestContext(httptest.NewRecorder())
	other := model.NewLogOther()
	AppendRelayLogAdminInfo(untouched, nil, other)
	assert.NotContains(t, other.Snapshot()["admin_info"], "request_policy", "requests without decisions do not carry an empty record")
}

func TestIsClientAbortUsesRequestFacts(t *testing.T) {
	gin.SetMode(gin.TestMode)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(canceled)
	assert.True(t, IsClientAbort(c, nil, types.NewError(errors.New("do request failed"), types.ErrorCodeDoRequestFailed)))

	timedOut, timeoutCancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer timeoutCancel()
	<-timedOut.Done()
	c2, _ := gin.CreateTestContext(httptest.NewRecorder())
	c2.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(timedOut)
	assert.False(t, IsClientAbort(c2, nil, types.NewError(errors.New("deadline"), types.ErrorCodeDoRequestFailed)))

	status := relaycommon.NewStreamStatus()
	status.SetEndReason(relaycommon.StreamEndReasonClientGone, context.Canceled)
	assert.True(t, IsClientAbort(nil, &relaycommon.RelayInfo{StreamStatus: status}, nil))

	assert.True(t, IsClientAbort(nil, nil, types.NewClientAbortedError(context.Canceled)))
}

func TestShouldDisableChannelSkipsClientAbortAndEmptyStream(t *testing.T) {
	previous := common.AutomaticDisableChannelEnabled
	common.AutomaticDisableChannelEnabled = true
	t.Cleanup(func() { common.AutomaticDisableChannelEnabled = previous })

	assert.False(t, ShouldDisableChannel(0, types.NewClientAbortedError(context.Canceled)))
	assert.False(t, ShouldDisableChannel(0, types.NewErrorWithStatusCode(
		&loadbalancer.EmptyStreamError{ChannelID: 1},
		types.ErrorCodeBadResponseBody,
		http.StatusBadGateway,
	)))
	assert.False(t, ShouldDisableChannel(0, types.NewErrorWithStatusCode(
		&loadbalancer.EmptyStreamBudgetError{ChannelID: 1},
		types.ErrorCodeEmptyStreamBudgetExhausted,
		http.StatusBadGateway,
		types.ErrOptionWithSkipRetry(),
	)))
	assert.False(t, ShouldDisableChannel(0, types.NewErrorWithStatusCode(
		&loadbalancer.RetryDeadlineError{ChannelID: 1},
		types.ErrorCodeRetryDeadlineExceeded,
		http.StatusGatewayTimeout,
		types.ErrOptionWithSkipRetry(),
	)))
}

// upstreamError 造一条生产原样的错误：上游报文经
// relay/channel/openai/relay-openai.go:314 的 types.WithOpenAIError 转成
// NewAPIError，错误码取自上游报文自己的 code 字段。
//
// **不要**换成 types.NewErrorWithStatusCode(err, types.ErrorCodeBadResponseBody, ...)
// 来"简化"这个构造：ErrorCodeBadResponseBody 在 alwaysSkipCodes 的默认名单里，
// DecideRelayRetry 会在到达参数分支之前就 system_retry_exclusion 停掉，
// 断言随之变成永远成立、什么也证明不了。生产里这类错误的码来自上游报文，
// 缺省是 unknown_error。
func upstreamError(statusCode int, msg string) *types.NewAPIError {
	return types.WithOpenAIError(types.OpenAIError{Message: msg}, statusCode)
}

// TestDecideRelayRetryTreatsParamErrorAsRequestShape pins the reason string for
// a parameter rejection no matter which status code the upstream wrapped it in.
//
// 为什么值得钉：controller 的重试循环是
// 「processChannelError（标记裁剪）→ 继续下一次尝试」，而下一轮
// ConvertOpenAIRequest 出站前就会用刚学到的参数裁剪，请求当场成功。
// 所以参数错误必须走「换渠道重试」这条路，reason 也必须是 bad_request_retry
// —— 原因字符串会进日志明细，排障时要能一眼看出这是裁剪生效而不是上游故障。
//
// v29.32 之前 5xx 在参数识别里被硬门槛挡住，于是同一条报文会掉到
// IsUpstreamRelayError 变成 upstream_relay_error：重试路径倒还对（不至于
// 直接把 500 回给客户端），但 reason 是错的，而且它同时会喂给熔断判据，
// 把一条好渠道按「上游中继故障」熔掉。
func TestDecideRelayRetryTreatsParamErrorAsRequestShape(t *testing.T) {
	const wrappedParamMsg = "Validation: Unsupported parameter(s): `enable_thinking`"

	for _, test := range []struct {
		name       string
		statusCode int
		msg        string
		wantReason string
		wantAction string
	}{
		{
			name:       "400 param error retries for param strip",
			statusCode: http.StatusBadRequest,
			msg:        wrappedParamMsg,
			wantReason: "bad_request_retry",
			wantAction: "retry",
		},
		{
			name:       "422 param error retries for param strip",
			statusCode: http.StatusUnprocessableEntity,
			msg:        wrappedParamMsg,
			wantReason: "bad_request_retry",
			wantAction: "retry",
		},
		{
			// 生产实测渠道 #238：中转层把同一条校验报文包在自己的 500 里。
			name:       "500 wrapped param error retries for param strip",
			statusCode: http.StatusInternalServerError,
			msg:        wrappedParamMsg,
			wantReason: "bad_request_retry",
			wantAction: "retry",
		},
		{
			name:       "400 invalid codex request retries for codex validation error",
			statusCode: http.StatusBadRequest,
			msg:        `{"error":{"message":"invalid codex request","type":"new_api_error","code":"invalid_responses_request"}}`,
			wantReason: "codex_validation_error",
			wantAction: "retry",
		},
		{
			name:       "500 without param wording stays an upstream fault",
			statusCode: http.StatusInternalServerError,
			msg:        "upstream request failed",
			wantReason: "upstream_relay_error",
			wantAction: "retry",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			got := DecideRelayRetry(c, upstreamError(test.statusCode, test.msg), 1)
			assert.Equal(t, test.wantReason, got.Reason)
			assert.Equal(t, test.wantAction, got.Action)
		})
	}
}

// TestIsUpstreamRelayErrorExcludesParamErrorAcross5xx 是上面那条的熔断侧断言。
//
// IsUpstreamRelayError 是熔断判据：命中就 TripBreaker。参数不支持是请求形状
// 问题、渠道本身完全健康，裁掉参数重发即可，把它算作中继故障等于用一次
// 误判把好渠道熔掉。400 上这条豁免早在 v29.19 就存在，放宽识别到 5xx 之后
// 它必须自动跟着覆盖 5xx —— 判据共用 IsParamNotSupportedError，不该有第二份。
func TestIsUpstreamRelayErrorExcludesParamErrorAcross5xx(t *testing.T) {
	const wrappedParamMsg = "Validation: Unsupported parameter(s): `enable_thinking`"

	assert.False(t, loadbalancer.IsUpstreamRelayError(upstreamError(
		http.StatusBadRequest, wrappedParamMsg)),
		"400 参数错误不得计入中继失效熔断")
	assert.False(t, loadbalancer.IsUpstreamRelayError(upstreamError(
		http.StatusInternalServerError, wrappedParamMsg)),
		"5xx 包着的参数错误同样不得计入中继失效熔断")
	assert.True(t, loadbalancer.IsUpstreamRelayError(upstreamError(
		http.StatusInternalServerError, "upstream request failed")),
		"普通的 500 仍然是中继故障 —— 豁免只能窄化到参数措辞，不能把 5xx 一刀切")
}

func TestDecideRelayRetryReasoningHydrationError(t *testing.T) {
	const hydrationMsg = "The encrypted content for item rs_01fd could not be verified. Reason: reasoning hydration failed: Encrypted content could not be decrypted or parsed."
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	got := DecideRelayRetry(c, upstreamError(http.StatusBadRequest, hydrationMsg), 2)
	assert.Equal(t, "retry", got.Action)
	assert.Equal(t, "reasoning_hydration_failed", got.Reason)
}

// TestDecideRelayRetryHydrationByErrorCode 钉住「信号只在 code 里」的形态。
//
// 2026-11-12 生产实测（anyrouter #154）：上游返回的 message 是中继包装后的
// 不透明文案 "bad response status code 400 (request id: ...)"，只有
// code=invalid_encrypted_content 能说明这是跨账号密文不可解密。按 message 判定
// 会漏掉整类失败——重试不打 StripResponsesReasoning（下一次照样 400），
// 且健康渠道被判成中继代理异常、软降级 5 分钟。
func TestDecideRelayRetryHydrationByErrorCode(t *testing.T) {
	err := types.WithOpenAIError(types.OpenAIError{
		Message: "bad response status code 400 (request id: 20261112184914474766441miWVrB88)",
		Type:    "invalid_request_error",
		Code:    "invalid_encrypted_content",
	}, http.StatusBadRequest)
	require.True(t, loadbalancer.IsReasoningHydrationError(err))

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	got := EvaluateRelayFailure(c, err, 2)

	assert.Equal(t, "retry", got.PolicyDecision.Action)
	assert.Equal(t, "reasoning_hydration_failed", got.PolicyDecision.Reason)
	assert.True(t, got.StripResponsesReasoning, "下一次尝试必须剥离跨账号密文，否则同一个 400 会重复")
	assert.Equal(t, BreakerNone, got.BreakerEffect, "跨账号密文不兼容不是渠道故障，不得降级/熔断健康渠道")
}

func TestEvaluateRelayFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("nil error gives request_completed and breaker_none", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		decision := EvaluateRelayFailure(c, nil, 3)
		assert.Equal(t, "stop", decision.PolicyDecision.Action)
		assert.Equal(t, "request_completed", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
	})

	t.Run("rate limit 429 produces breaker_rate_limit and retry", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("rate limit reached"), types.ErrorCodeBadResponseStatusCode, http.StatusTooManyRequests)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, BreakerRateLimit, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT, "rate limit is not treated as pre-stream non-TTFT failure")
	})

	t.Run("model at capacity 400 produces breaker_rate_limit and retry", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("Selected model is at capacity. Please try a different model."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "upstream_rate_limited", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerRateLimit, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT, "model at capacity is treated as rate limit and excluded from pre-stream non-TTFT failure")
	})

	t.Run("model capacity exceeded via openai error code produces breaker_rate_limit and retry", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.WithOpenAIError(types.OpenAIError{
			Message: "The server is temporarily overloaded.",
			Type:    "server_error",
			Code:    "model_capacity_exceeded",
		}, http.StatusServiceUnavailable)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, BreakerRateLimit, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT)
	})

	t.Run("claude overloaded error produces breaker_rate_limit and retry", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.WithClaudeError(types.ClaudeError{
			Type:    "overloaded_error",
			Message: "Overloaded",
		}, http.StatusInternalServerError)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "upstream_rate_limited", decision.PolicyDecision.Reason)
		assert.Equal(t, "loadbalancer", decision.PolicyDecision.Source)
		assert.Equal(t, BreakerRateLimit, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT)
	})

	t.Run("curfew 403 sets BreakerCurfew and CurfewUntil", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("system_curfew: 00:00-8:00 账号宵禁"), types.ErrorCodeBadResponseStatusCode, http.StatusForbidden)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "curfew_retry", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerCurfew, decision.BreakerEffect)
		assert.False(t, decision.CurfewUntil.IsZero())
		assert.False(t, decision.IsPreStreamNonTTFT, "宵禁走定时熔断，不得污染硬失败与退避计数")
	})

	t.Run("#319 callable window curfew 403 sets curfew_retry and dynamic wake-up", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("当前分组本时段不可调用，可调用时段为：09:00~18:00"), types.ErrorCodeBadResponseStatusCode, http.StatusForbidden)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "curfew_retry", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerCurfew, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT, "宵禁走定时熔断，不得污染硬失败与退避计数")
		loc, _ := time.LoadLocation("Asia/Shanghai")
		if loc == nil {
			loc = time.FixedZone("CST", 8*3600)
		}
		assert.Equal(t, 9, decision.CurfewUntil.In(loc).Hour())
	})

	t.Run("unsupported param extracts learned param and retries", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("unsupported parameter: reasoning_effort"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "reasoning_effort", decision.LearnedParam)
		assert.False(t, decision.IsPreStreamNonTTFT, "400 is excluded from pre-stream non-TTFT failure")
	})

	t.Run("max completion tokens limit extracts learned limit", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("max_completion_tokens is too large: 384000. This model supports at most 262144 completion tokens."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "max_completion_tokens_clamped", decision.PolicyDecision.Reason)
		assert.Equal(t, uint(262144), decision.LearnedLimit)
	})

	t.Run("max tokens too large without limit retries on another channel", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("Слишком большой max_tokens для этой модели. Уменьши значение и повтори."), types.ErrorCodeBadResponseBody, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "max_tokens_too_large", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerNone, decision.BreakerEffect, "渠道级参数上限不是渠道故障")
		assert.Zero(t, decision.LearnedLimit)
	})

	t.Run("unrelated 400 is still not retried", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("messages: field required"), types.ErrorCodeBadResponseBody, http.StatusBadRequest)
		assert.Equal(t, "stop", EvaluateRelayFailure(c, err, 2).PolicyDecision.Action)
	})

	t.Run("reasoning hydration error flags StripResponsesReasoning", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("reasoning hydration failed: Encrypted content could not be decrypted"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.True(t, decision.StripResponsesReasoning)
	})

	t.Run("stream broken sets BreakerStreamBroken and IsPreStreamNonTTFT false", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{ChannelID: 10, Reason: "connection reset"}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, BreakerStreamBroken, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT)
	})

	t.Run("stream broken due to unsupported parameter sets BreakerNone and bad_request_retry", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		brokenMsg := `loadbalancer: upstream stream broken: reason=handler_stop end_error="Unexpected reasoning effort high. Supported types are xhigh (default), medium, and low." soft_errors=1: Unexpected reasoning effort high. Supported types are xhigh (default), medium, and low.`
		err := types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{
			ChannelID: 10,
			Reason:    brokenMsg,
			Err:       errors.New(brokenMsg),
		}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "bad_request_retry", decision.PolicyDecision.Reason, "参数不支持引发的流中断应当判定为参数自愈重试")
		assert.Equal(t, BreakerNone, decision.BreakerEffect, "参数不支持引发的流中断绝不应触发熔断")
		assert.Equal(t, "reasoning_effort", decision.LearnedParam, "应当正确提取待裁剪参数")
		assert.False(t, decision.IsPreStreamNonTTFT)
	})

	t.Run("upstream quota exhausted sets BreakerQuota", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("credit insufficient balance: balance=0"), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, BreakerQuota, decision.BreakerEffect)
	})

	t.Run("422 unsupported param retries with BreakerNone and extracts learned param", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := upstreamError(http.StatusUnprocessableEntity, "Validation: Unsupported parameter(s): `enable_thinking`")
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "bad_request_retry", decision.PolicyDecision.Reason)
		assert.Equal(t, "loadbalancer", decision.PolicyDecision.Source)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
		assert.Equal(t, "enable_thinking", decision.LearnedParam)
	})

	t.Run("generic 422 stops without tripping breaker", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := upstreamError(http.StatusUnprocessableEntity, "validation error: messages field required")
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "stop", decision.PolicyDecision.Action)
		assert.Equal(t, "status_not_retryable", decision.PolicyDecision.Reason)
		assert.Equal(t, "global", decision.PolicyDecision.Source)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
	})

	t.Run("relay error handler 422 JSON without type stops without tripping breaker", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		resp := &http.Response{
			StatusCode: http.StatusUnprocessableEntity,
			Body:       io.NopCloser(bytes.NewBufferString(`{"error":{"message":"validation error: messages field required"}}`)),
		}
		err := RelayErrorHandler(context.Background(), resp, false)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "stop", decision.PolicyDecision.Action)
		assert.Equal(t, "status_not_retryable", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
		assert.Equal(t, "upstream_error", err.ToOpenAIError().Type)
	})

	t.Run("relay error handler explicit upstream_error type still retries", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		resp := &http.Response{
			StatusCode: http.StatusBadGateway,
			Body:       io.NopCloser(bytes.NewBufferString(`{"error":{"message":"fixture upstream failure","type":"upstream_error"}}`)),
		}
		err := RelayErrorHandler(context.Background(), resp, false)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "upstream_relay_error", decision.PolicyDecision.Reason)
	})

	t.Run("pre-stream non-TTFT 502 correctly identified", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewOpenAIError(errors.New("upstream gateway crashed"), types.ErrorCodeBadResponseStatusCode, http.StatusBadGateway)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.True(t, decision.IsPreStreamNonTTFT)
	})
}

func TestDecideTaskRetry(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())

	assert.Equal(t, "request_completed", DecideTaskRetry(c, nil, 3).Reason)
	assert.Equal(t, "task_accepted", DecideTaskRetry(c, &dto.TaskError{NoRetry: true}, 3).Reason)
	assert.Equal(t, "retry", DecideTaskRetry(c, &dto.TaskError{StatusCode: http.StatusTooManyRequests}, 3).Action)
	assert.Equal(t, "retry", DecideTaskRetry(c, &dto.TaskError{StatusCode: http.StatusBadGateway}, 3).Action)
	for _, code := range []int{http.StatusBadRequest, http.StatusRequestTimeout, http.StatusUnprocessableEntity} {
		decision := DecideTaskRetry(c, &dto.TaskError{StatusCode: code}, 3)
		assert.Equal(t, "stop", decision.Action)
		assert.Equal(t, "status_not_retryable", decision.Reason)
	}
	assert.Equal(t, "curfew_retry", DecideTaskRetry(c, &dto.TaskError{StatusCode: http.StatusForbidden, Message: "system_curfew"}, 3).Reason)
	assert.Equal(t, "curfew_retry", DecideTaskRetry(c, &dto.TaskError{StatusCode: http.StatusForbidden, Message: "当前分组本时段不可调用，可调用时段为：09:00~18:00"}, 3).Reason)
	assert.Equal(t, "attempt_budget_exhausted", DecideTaskRetry(c, &dto.TaskError{StatusCode: http.StatusForbidden, Message: "system_curfew"}, 0).Reason)
}

// TestContextualReasoningHydrationOpaque400 钉住 2026-11-12 生产缺陷：
// anyrouter（#154）把上游跨账号密文导致的 400 重新包装成完全无信息量的
// "bad response status code 400 (request id: ...)"，code 为空。此时
// IsReasoningHydrationError 无从识别，健康渠道被判 BreakerRelay 并软降级 5 分钟。
// 修复判据：只要请求原始 input 里带 reasoning/encrypted_content 历史，这类不透明
// 4xx 就按水合失败处理——换渠道重试 + 剥离密文，且不计渠道故障。
func TestContextualReasoningHydrationOpaque400(t *testing.T) {
	gin.SetMode(gin.TestMode)
	newErr := func() *types.NewAPIError {
		resp := &http.Response{
			StatusCode: http.StatusBadRequest,
			Body: io.NopCloser(bytes.NewBufferString(
				`{"error":{"message":"bad response status code 400 (request id: 20261112192231623021725EgWvoz6E)","type":"invalid_request_error","param":"","code":""}}`)),
		}
		return RelayErrorHandler(context.Background(), resp, false)
	}

	t.Run("没有密文历史时仍按上游中继故障计（不误豁免）", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		decision := EvaluateRelayFailure(c, newErr(), 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "upstream_relay_error", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerRelay, decision.BreakerEffect)
		assert.False(t, decision.StripResponsesReasoning)
	})

	t.Run("请求带密文历史时降为水合失败：不计故障且剥离重试", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		decision := EvaluateRelayFailure(c, newErr(), 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "reasoning_hydration_failed", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
		assert.True(t, decision.StripResponsesReasoning)
	})

	t.Run("5xx 不套用该类豁免", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		err := types.NewOpenAIError(errors.New("bad response status code 502"), types.ErrorCodeBadResponseStatusCode, http.StatusBadGateway)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.False(t, IsContextualReasoningHydration(c, err), "5xx 不属于不透明 400 水合族")
		assert.False(t, decision.StripResponsesReasoning)
	})

	t.Run("403/402 等其它 4xx 不被劫持为水合失败", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		// 生产实测（19:45 链 #379）：请求带密文历史时，同链后续渠道的额度/订阅
		// 403 若也落进该判据，会打出误导性的「推理水合失败」日志。
		err := types.NewOpenAIError(errors.New("The available quota is insufficient for this request."), types.ErrorCodeInsufficientUserQuota, http.StatusForbidden)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.False(t, IsContextualReasoningHydration(c, err))
		assert.False(t, decision.StripResponsesReasoning)
		assert.Equal(t, BreakerQuota, decision.BreakerEffect)
		assert.Equal(t, "upstream_quota_exhausted", decision.PolicyDecision.Reason)
	})

	t.Run("#455 模型不受当前账号模式支持 400 不被劫持为水合失败，且正确记 BreakerModelUnavailable", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		err := types.NewOpenAIError(errors.New("The 'gpt-6.1-sol' model is not supported when using Codex with a ChatGPT account."), types.ErrorCodeBadResponseStatusCode, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.False(t, IsContextualReasoningHydration(c, err))
		assert.False(t, decision.StripResponsesReasoning)
		assert.False(t, decision.ClearChannelAffinity)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "model_unavailable_retry", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerModelUnavailable, decision.BreakerEffect)
	})

	t.Run("#410 会话轮数上限 400 不触发熔断并标记解绑亲和（带推理历史时同步标记剥离）", func(t *testing.T) {
		cPlain, _ := gin.CreateTestContext(httptest.NewRecorder())
		turnErr := types.WithOpenAIError(types.OpenAIError{
			Code:    "session_turn_limit_exceeded",
			Message: "当前会话模型已回复 100 轮，达到上限。",
		}, http.StatusBadRequest)
		plainDecision := EvaluateRelayFailure(cPlain, turnErr, 2)
		assert.Equal(t, "retry", plainDecision.PolicyDecision.Action)
		assert.Equal(t, "session_turn_limit_exceeded", plainDecision.PolicyDecision.Reason)
		assert.Equal(t, BreakerNone, plainDecision.BreakerEffect)
		assert.True(t, plainDecision.ClearChannelAffinity)
		assert.False(t, plainDecision.StripResponsesReasoning)

		cReasoning, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(cReasoning, constant.ContextKeyResponsesHadReasoning, true)
		reasoningDecision := EvaluateRelayFailure(cReasoning, turnErr, 2)
		assert.False(t, IsContextualReasoningHydration(cReasoning, turnErr))
		assert.Equal(t, BreakerNone, reasoningDecision.BreakerEffect)
		assert.True(t, reasoningDecision.ClearChannelAffinity)
		assert.True(t, reasoningDecision.StripResponsesReasoning, "跨出原亲和渠道且带推理历史时需主动剥离密文")
	})

	t.Run("#152 结构化 model_not_found 触发 BreakerModelUnavailable 软降级", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.WithOpenAIError(types.OpenAIError{
			Code:    "model_not_found",
			Message: `Model "gpt-6.1-sol" is not available for this group`,
		}, http.StatusNotFound)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "model_unavailable_retry", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerModelUnavailable, decision.BreakerEffect)
	})

	t.Run("#382 503 buffering capacity exhausted with code model_not_found routes to BreakerRateLimit", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.WithOpenAIError(types.OpenAIError{
			Code:    "model_not_found",
			Message: "Request body buffering capacity is exhausted; retry later",
		}, http.StatusServiceUnavailable)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "upstream_rate_limited", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerRateLimit, decision.BreakerEffect)
	})

	t.Run("#445 503 group_daily_usage_authorization_unavailable retries via upstream_relay_error", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.WithOpenAIError(types.OpenAIError{
			Code:    "group_daily_usage_authorization_unavailable",
			Message: "The group daily usage authorization service is temporarily unavailable.",
		}, http.StatusServiceUnavailable)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, BreakerRelay, decision.BreakerEffect)
	})

	t.Run("local proxy dial failure retries without tripping upstream channel breaker", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewError(&loadbalancer.ProxyDialError{
			ChannelID: 428,
			ProxyHost: "127.0.0.1:9101",
		}, types.ErrorCodeDoRequestFailed)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, "proxy_dial_failed", decision.PolicyDecision.Reason)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT)
		assert.False(t, loadbalancer.IsUpstreamRelayError(err))
	})

	t.Run("#486 pre-content SSE refreshticket login expiry routes to BreakerPermission", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewErrorWithStatusCode(&loadbalancer.StreamBrokenError{
			ChannelID: 486,
			Reason:    `upstream_error_frame: {"error":{"message":"refreshticket errcode=40030（登录态失效，请重新打开做个小工具登录）","type":"minitool_error"}}`,
		}, types.ErrorCodeBadResponseBody, http.StatusBadGateway)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, "retry", decision.PolicyDecision.Action)
		assert.Equal(t, BreakerPermission, decision.BreakerEffect)
	})

	t.Run("#279 and #248 routing exhaustion route to BreakerRelay and upstream_relay_error", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		ch279 := types.WithOpenAIError(types.OpenAIError{
			Code:    "insufficient_user_quota",
			Message: "no channel is currently available",
		}, http.StatusForbidden)
		d279 := EvaluateRelayFailure(c, ch279, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, d279.PolicyDecision)
		assert.Equal(t, BreakerRelay, d279.BreakerEffect)

		for _, status := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
			ch248 := types.WithOpenAIError(types.OpenAIError{
				Code:    "get_channel_failed",
				Message: "可用渠道不存在",
			}, status)
			d248 := EvaluateRelayFailure(c, ch248, 2)
			assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, d248.PolicyDecision)
			assert.Equal(t, BreakerRelay, d248.BreakerEffect)
		}
	})

	t.Run("#369 中文模型接口不受支持 400 不得被水合失败劫持，保持 BreakerRelay 正常熔断", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		err := types.WithOpenAIError(types.OpenAIError{
			Type:    "new_api_error",
			Code:    "relay_request_failed",
			Message: "请求参数或模型接口不受支持，请核对模型与接口",
		}, http.StatusBadRequest)
		assert.False(t, IsContextualReasoningHydration(c, err))
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerRelay, decision.BreakerEffect)
		assert.False(t, decision.StripResponsesReasoning)
		assert.False(t, decision.ClearChannelAffinity)
	})

	t.Run("#90 超上下文窗 400 允许换更大窗口渠道重试，绝不触发熔断", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		err := types.WithOpenAIError(types.OpenAIError{
			Type:    "new_api_error",
			Code:    "context_window_exceeded",
			Message: "The input exceeds the model's context window: DeepSeek-V4.1-Flash: 164221 > 128000",
		}, http.StatusBadRequest)
		assert.False(t, IsContextualReasoningHydration(c, err))
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "context_window_exceeded", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT)
		assert.False(t, decision.StripResponsesReasoning)
	})

	t.Run("#65/#125 ResourcePoolNoMatchingBinding routes to model_unavailable_retry + BreakerModelUnavailable", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		for _, err := range []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{Code: "9", Message: "ResourcePoolNoMatchingBinding"}, http.StatusBadRequest),
			types.NewErrorWithStatusCode(errors.New("ResourcePoolNoMatchingBinding"), types.ErrorCodeBadResponseBody, http.StatusBadRequest),
		} {
			decision := EvaluateRelayFailure(c, err, 2)
			assert.Equal(t, PolicyDecision{Action: "retry", Reason: "model_unavailable_retry", Source: "loadbalancer"}, decision.PolicyDecision)
			assert.Equal(t, BreakerModelUnavailable, decision.BreakerEffect)
		}
	})

	t.Run("#515/#516 opaque unsupported field retries with BreakerRelay and is not hijacked by hydration", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		err := types.NewErrorWithStatusCode(
			errors.New("The request contains an unsupported or invalid field"),
			types.ErrorCodeBadResponseBody,
			http.StatusBadRequest,
		)
		assert.False(t, IsContextualReasoningHydration(c, err))
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_unsupported_field_opaque", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerRelay, decision.BreakerEffect)
		assert.False(t, decision.StripResponsesReasoning)
		assert.Empty(t, decision.LearnedParam)
	})

	t.Run("#525 402 insufficient credit retries via upstream_quota_exhausted + BreakerQuota", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.NewErrorWithStatusCode(errors.New("insufficient credit"), types.ErrorCodeBadResponseBody, http.StatusPaymentRequired)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_quota_exhausted", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerQuota, decision.BreakerEffect)
	})

	t.Run("#154 upstream retry summary wrapper routes to upstream_relay_error without learning param", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		for _, err := range []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{
				Code:    "get_channel_failed",
				Message: "重试渠道均失败（共 3 次尝试）: Unknown parameter: 'enable_thinking'.",
			}, http.StatusBadRequest),
			types.NewErrorWithStatusCode(
				errors.New("重试渠道均失败（共 3 次尝试）: Unknown parameter: 'enable_thinking'."),
				types.ErrorCodeBadResponseBody,
				http.StatusBadRequest,
			),
			types.NewErrorWithStatusCode(
				errors.New("重试渠道均失败（共 3 次尝试）: Unknown parameter: 'enable_thinking'."),
				types.ErrorCodeBadResponseBody,
				http.StatusServiceUnavailable,
			),
		} {
			decision := EvaluateRelayFailure(c, err, 2)
			assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, decision.PolicyDecision)
			assert.Equal(t, BreakerRelay, decision.BreakerEffect)
			assert.Empty(t, decision.LearnedParam)
		}
	})

	t.Run("#78 deserialization 400 with reasoning flag uses BreakerRelay and never hijacked as hydration", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)
		err := types.NewErrorWithStatusCode(
			errors.New("Invalid JSON data: Failed to deserialize the JSON body into the target type: input: data did not match any variant of untagged enum ResponseInput"),
			types.ErrorCodeBadResponseBody,
			http.StatusBadRequest,
		)
		assert.False(t, IsContextualReasoningHydration(c, err))
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_deserialization_error", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerRelay, decision.BreakerEffect)
		assert.False(t, decision.StripResponsesReasoning)
	})

	t.Run("#36 402 no credits vs #440 subscription 402", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err36 := types.NewErrorWithStatusCode(
			errors.New("Hi! You don't have any credits yet. Buy credits or choose a plan to get started at https://example.com"),
			types.ErrorCodeBadResponseBody,
			http.StatusPaymentRequired,
		)
		d36 := EvaluateRelayFailure(c, err36, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_quota_exhausted", Source: "loadbalancer"}, d36.PolicyDecision)
		assert.Equal(t, BreakerQuota, d36.BreakerEffect)

		err440 := types.NewErrorWithStatusCode(
			errors.New("Your organization has no active subscription. Choose a plan to send requests, or contact support."),
			types.ErrorCodeBadResponseBody,
			http.StatusPaymentRequired,
		)
		d440 := EvaluateRelayFailure(c, err440, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_permission_denied", Source: "loadbalancer"}, d440.PolicyDecision)
		assert.Equal(t, BreakerPermission, d440.BreakerEffect)
	})

	t.Run("#318 and #11 routing exhausted route to upstream_relay_error + BreakerRelay", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		for _, err := range []*types.NewAPIError{
			types.WithOpenAIError(types.OpenAIError{
				Code:    "no_healthy_account",
				Message: "all accounts are temporarily unavailable, please retry later",
			}, http.StatusServiceUnavailable),
			types.WithOpenAIError(types.OpenAIError{
				Code:    "all_channels_disabled",
				Message: `Model "evomap-deepseek-v4-flash" is temporarily unroutable (all_channels_disabled); please retry shortly.`,
			}, http.StatusConflict),
		} {
			decision := EvaluateRelayFailure(c, err, 2)
			assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, decision.PolicyDecision)
			assert.Equal(t, BreakerRelay, decision.BreakerEffect)
		}
	})

	t.Run("#90 full message with requested max_tokens keeps context_window_exceeded", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err := types.WithOpenAIError(types.OpenAIError{
			Code:    "context_window_exceeded",
			Message: "The input exceeds the model's context window: DeepSeek-V4.1-Flash: 135202 > 128000 (includes upstream context baseline) (requested max_tokens 20000, not counted)",
		}, http.StatusBadRequest)
		decision := EvaluateRelayFailure(c, err, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "context_window_exceeded", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
	})

	t.Run("#154 wrapped max_completion_tokens and model not found route to upstream_relay_error + BreakerRelay", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		wrappedLimit := types.NewErrorWithStatusCode(
			errors.New("重试渠道均失败（共 3 次尝试）: max_completion_tokens is too large: 65536. This model supports at most 4096 completion tokens."),
			types.ErrorCodeBadResponseBody,
			http.StatusBadRequest,
		)
		dLimit := EvaluateRelayFailure(c, wrappedLimit, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, dLimit.PolicyDecision)
		assert.Equal(t, BreakerRelay, dLimit.BreakerEffect)
		assert.Zero(t, dLimit.LearnedLimit)

		for _, wrappedModel := range []*types.NewAPIError{
			types.NewErrorWithStatusCode(errors.New("重试渠道均失败（共 3 次尝试）: model not found"), types.ErrorCodeBadResponseBody, http.StatusBadRequest),
			types.NewErrorWithStatusCode(errors.New("重试渠道均失败（共 3 次尝试）: 模型不存在"), types.ErrorCodeBadResponseBody, http.StatusNotFound),
			types.NewErrorWithStatusCode(errors.New("重试渠道均失败（共 3 次尝试）: model not found"), types.ErrorCodeBadResponseBody, http.StatusServiceUnavailable),
		} {
			dModel := EvaluateRelayFailure(c, wrappedModel, 2)
			assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, dModel.PolicyDecision)
			assert.Equal(t, BreakerRelay, dModel.BreakerEffect)
		}
	})

	t.Run("#86 upstream unsupported response_format retries with BreakerNone and non-hard failure", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		common.SetContextKey(c, constant.ContextKeyResponsesHadReasoning, true)

		err86 := types.NewErrorWithStatusCode(
			errors.New("站点用户 API 目前仅支持 response_format=url"),
			types.ErrorCodeBadResponseBody,
			http.StatusBadRequest,
		)
		assert.False(t, IsContextualReasoningHydration(c, err86))
		decision := EvaluateRelayFailure(c, err86, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_response_format_unsupported", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerNone, decision.BreakerEffect)
		assert.False(t, decision.IsPreStreamNonTTFT)
		assert.Empty(t, decision.LearnedParam)

		// 带 skip_retry 的本地校验错仍停止重试
		localSkip := types.NewErrorWithStatusCode(
			errors.New("站点用户 API 目前仅支持 response_format=url"),
			types.ErrorCodeInvalidRequest,
			http.StatusBadRequest,
			types.ErrOptionWithSkipRetry(),
		)
		dSkip := DecideRelayRetry(c, localSkip, 2)
		assert.Equal(t, "stop", dSkip.Action)
		assert.Equal(t, "non_retryable_error", dSkip.Reason)

		// 非法客户端枚举值不得重试
		clientBadEnum := types.NewErrorWithStatusCode(
			errors.New("response_format must be url or b64_json"),
			types.ErrorCodeBadResponseBody,
			http.StatusBadRequest,
		)
		dBadEnum := DecideRelayRetry(c, clientBadEnum, 2)
		assert.Equal(t, "stop", dBadEnum.Action)
		assert.Equal(t, "system_retry_exclusion", dBadEnum.Reason)

		clientBadEnumRaw := types.WithOpenAIError(types.OpenAIError{
			Code:    "bad_request",
			Type:    "invalid_request_error",
			Message: "response_format must be url or b64_json",
		}, http.StatusBadRequest)
		dBadEnumRaw := DecideRelayRetry(c, clientBadEnumRaw, 2)
		assert.Equal(t, "stop", dBadEnumRaw.Action)
		assert.Equal(t, "status_not_retryable", dBadEnumRaw.Reason)
	})

	t.Run("#343 upstream wrapped 500 EOF routes to upstream_relay_error + BreakerRelay", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		err343 := types.WithOpenAIError(types.OpenAIError{
			Code:    "internal_server_error",
			Type:    "api_error",
			Message: `Post "https://cli-chat-proxy.grok.com/v1/responses": EOF`,
		}, http.StatusInternalServerError)
		decision := EvaluateRelayFailure(c, err343, 2)
		assert.Equal(t, PolicyDecision{Action: "retry", Reason: "upstream_relay_error", Source: "loadbalancer"}, decision.PolicyDecision)
		assert.Equal(t, BreakerRelay, decision.BreakerEffect)
	})
}
