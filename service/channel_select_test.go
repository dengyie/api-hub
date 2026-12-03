package service

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/dto"
	"github.com/dengyie/apihub/loadbalancer"
	"github.com/dengyie/apihub/model"
	"github.com/dengyie/apihub/pkg/jsplugin"
	kitdto "github.com/dengyie/apihub/relaykit/dto"
	"github.com/dengyie/apihub/setting"
	"github.com/dengyie/apihub/setting/ratio_setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestPinnedTaskPluginChannelTypesUsesPinnedGenerationIndex(t *testing.T) {
	registry := jsplugin.NewRegistry()
	plugin, err := registry.Register(channelSelectTaskPluginSource("legacy-select", constant.ChannelTypeKling), jsplugin.Options{})
	require.NoError(t, err)

	c, _ := gin.CreateTestContext(nil)
	c.Set(jsplugin.ContextKeyPinnedPlugin, jsplugin.PinnedPlugin{
		Generation: registry.Generation(),
		Plugin:     plugin,
	})

	types, keys := pinnedTaskPluginIdentities(c, "legacy-select")
	assert.Equal(t, []int{constant.ChannelTypeKling}, types)
	assert.Equal(t, []string{"legacy-select"}, keys)
	types, keys = pinnedTaskPluginIdentities(c, "another-plugin")
	assert.Empty(t, types)
	assert.Empty(t, keys)
	types, keys = pinnedTaskPluginIdentities(nil, "legacy-select")
	assert.Empty(t, types)
	assert.Empty(t, keys)
}

func TestPinnedTaskPluginChannelTypesLeavesGenericChannelsKeyed(t *testing.T) {
	registry := jsplugin.NewRegistry()
	plugin, err := registry.Register(channelSelectTaskPluginSource("generic-select", constant.ChannelTypeTaskPlugin), jsplugin.Options{})
	require.NoError(t, err)

	c, _ := gin.CreateTestContext(nil)
	c.Set(jsplugin.ContextKeyPinnedPlugin, jsplugin.PinnedPlugin{
		Generation: registry.Generation(),
		Plugin:     plugin,
	})

	types, keys := pinnedTaskPluginIdentities(c, "generic-select")
	assert.Empty(t, types)
	assert.Equal(t, []string{"generic-select"}, keys)
}

func TestPinnedTaskPluginChannelTypesIncludesSharedEndpointProviders(t *testing.T) {
	registry := jsplugin.NewRegistry()
	_, err := registry.Register(channelSelectEndpointPluginSource("gemini-select", constant.ChannelTypeGemini), jsplugin.Options{})
	require.NoError(t, err)
	_, err = registry.Register(channelSelectEndpointPluginSource("vertex-select", constant.ChannelTypeVertexAi), jsplugin.Options{})
	require.NoError(t, err)
	candidates := registry.Generation().LookupEndpointCandidates("POST", "/v1/responses", "task-model")
	require.Len(t, candidates, 2)

	c, _ := gin.CreateTestContext(nil)
	c.Set(jsplugin.ContextKeyPinnedPlugin, jsplugin.PinnedPlugin{
		Generation: registry.Generation(),
		Plugin:     candidates[0].Plugin,
	})
	c.Set(jsplugin.ContextKeyPinnedEndpoint, jsplugin.PinnedEndpoint{
		Generation: registry.Generation(),
		Plugin:     candidates[0].Plugin,
		Protocol:   candidates[0].Protocol,
		Operation:  candidates[0].Operation,
		Model:      "task-model",
		Candidates: candidates,
	})

	AppendTaskPluginIdentityFilter(c, candidates[0].Plugin.Meta.Key)
	filters := GetChannelConstraints(c).Filters
	require.Len(t, filters, 1)
	assert.Equal(t, []int{constant.ChannelTypeGemini, constant.ChannelTypeVertexAi}, filters[0].TaskPluginChannelTypes)
	assert.Equal(t, []string{"gemini-select", "vertex-select"}, filters[0].TaskPluginKeys)
}

func channelSelectTaskPluginSource(key string, channelType int) string {
	return fmt.Sprintf(`
export const meta = {
  apiVersion: 1,
  key: %q,
  name: %q,
  version: "1.0.0",
  author: {name: "Test"},
  %s
  models: ["task-model"],
  fetchMode: "per_task",
};
export function buildSubmitRequest() { return {}; }
export function parseSubmitResponse() { return {taskId: "task"}; }
export function buildQueryRequest() { return {}; }
export function parseTaskResult() { return {status: "SUCCESS"}; }
`, key, key, channelSelectChannelTypesField(channelType))
}

func channelSelectEndpointPluginSource(key string, channelType int) string {
	return fmt.Sprintf(`
export const meta = {
  apiVersion: 1,
  key: %q,
  name: %q,
  version: "1.0.0",
  author: {name: "Test"},
  %s
  models: ["task-model"],
  fetchMode: "per_task",
  protocols: [{name: "openai_responses", supports: ["stream", "sync", "background"]}],
};
export function buildSubmitRequest() { return {}; }
export function parseSubmitResponse() { return {taskId: "task"}; }
export function buildQueryRequest() { return {}; }
export function parseTaskResult() { return {status: "SUCCESS"}; }
export const protocols = {openai_responses: {
  decodeRequest: function(ctx) { return {kind: "submit", model: "task-model", requestBody: ctx.body.value}; },
  renderEvents: function() { return {events: [], state: null, done: false}; },
  renderFinal: function() { return {output: []}; },
}};
`, key, key, channelSelectChannelTypesField(channelType))
}

func channelSelectChannelTypesField(channelType int) string {
	if channelType <= 0 || channelType == constant.ChannelTypeTaskPlugin {
		return ""
	}
	return fmt.Sprintf("channelTypes: [%d],", channelType)
}

func TestPinnedTaskPluginChannelTypesIncludesCompatibleTypes(t *testing.T) {
	registry := jsplugin.NewRegistry()
	plugin, err := registry.Register(channelSelectCompatiblePluginSource("sora-select", constant.ChannelTypeSora, constant.ChannelTypeOpenAI), jsplugin.Options{})
	require.NoError(t, err)

	c, _ := gin.CreateTestContext(nil)
	c.Set(jsplugin.ContextKeyPinnedPlugin, jsplugin.PinnedPlugin{
		Generation: registry.Generation(),
		Plugin:     plugin,
	})

	types, keys := pinnedTaskPluginIdentities(c, "sora-select")
	assert.Equal(t, []int{constant.ChannelTypeSora, constant.ChannelTypeOpenAI}, types)
	assert.Equal(t, []string{"sora-select"}, keys)
}

func channelSelectCompatiblePluginSource(key string, channelType, compatibleType int) string {
	return fmt.Sprintf(`
export const meta = {
  apiVersion: 1,
  key: %q,
  name: %q,
  version: "1.0.0",
  author: {name: "Test"},
  channelTypes: [%d, %d],
  models: ["task-model"],
  fetchMode: "per_task",
};
export function buildSubmitRequest() { return {}; }
export function parseSubmitResponse() { return {taskId: "task"}; }
export function buildQueryRequest() { return {}; }
export function parseTaskResult() { return {status: "SUCCESS"}; }
`, key, key, channelType, compatibleType)
}

func TestSharedType61IdentityFilterContainsAllCandidateKeys(t *testing.T) {
	registry := jsplugin.NewRegistry()
	for _, key := range []string{"alpha", "beta"} {
		_, err := registry.Register(channelSelectEndpointPluginSource(key, 0), jsplugin.Options{})
		require.NoError(t, err)
	}
	generation := registry.Generation()
	candidates := generation.LookupEndpointCandidates("POST", "/v1/responses", "task-model")
	require.Len(t, candidates, 2)
	c, _ := gin.CreateTestContext(nil)
	c.Set(jsplugin.ContextKeyPinnedEndpoint, jsplugin.PinnedEndpoint{Generation: generation, Plugin: candidates[0].Plugin, Candidates: candidates})
	AppendTaskPluginIdentityFilter(c, "alpha")
	filters := GetChannelConstraints(c).Filters
	require.Len(t, filters, 1)
	assert.Equal(t, "alpha", filters[0].TaskPluginKey)
	assert.Equal(t, []string{"alpha", "beta"}, filters[0].TaskPluginKeys)
	assert.Empty(t, filters[0].TaskPluginChannelTypes)
}

// setupChannelSelectTest gives a selection test its own SQLite database.
//
// 这里曾经需要显式调一次 model.InitCol()：保留字列名（`group` / `key`）当时是
// 全局变量，必须有人记得在建连后初始化一次，漏调的唯一表现是运行时拼出错的
// SQL。列名改成按当前方言现算的函数后，「忘记初始化」在语法上就不存在了，
// 这个测试也不再需要为它开一个后门。
func setupChannelSelectTest(t *testing.T) *gorm.DB {
	t.Helper()

	originalDB := model.DB
	originalMemoryCacheEnabled := common.MemoryCacheEnabled
	originalAutoGroups := setting.AutoGroups2JsonString()
	originalUsableGroups := setting.UserUsableGroups2JSONString()
	originalGroupRatios := ratio_setting.GroupRatio2JSONString()
	originalMaxTokenAutoGroups := setting.GetMaxTokenAutoGroups()

	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"))
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.Ability{}))
	model.DB = db
	common.MemoryCacheEnabled = true
	common.SetRetryTimesOverride(0)

	require.NoError(t, setting.UpdateAutoGroupsByJsonString(`[]`))
	require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(`{"default":"Default","vip":"VIP"}`))
	require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1, "vip":2}`))
	require.NoError(t, setting.UpdateMaxTokenAutoGroups("2"))

	t.Cleanup(func() {
		model.DB = originalDB
		common.MemoryCacheEnabled = originalMemoryCacheEnabled
		common.SetRetryTimesOverride(-1)
		require.NoError(t, setting.UpdateAutoGroupsByJsonString(originalAutoGroups))
		require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(originalUsableGroups))
		require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(originalGroupRatios))
		require.NoError(t, setting.UpdateMaxTokenAutoGroups(fmt.Sprintf("%d", originalMaxTokenAutoGroups)))

		if originalMemoryCacheEnabled && originalDB != nil &&
			originalDB.Migrator().HasTable(&model.Channel{}) && originalDB.Migrator().HasTable(&model.Ability{}) {
			model.InitChannelCache()
		}
		sqlDB, err := db.DB()
		if err == nil {
			require.NoError(t, sqlDB.Close())
		}
	})

	return db
}

func createTestChannelForSelect(t *testing.T, db *gorm.DB, id int, group, modelName string) {
	t.Helper()
	priority := int64(0)
	weight := uint(100)
	require.NoError(t, db.Create(&model.Channel{
		Id:       id,
		Type:     constant.ChannelTypeOpenAI,
		Key:      fmt.Sprintf("key-%d", id),
		Status:   common.ChannelStatusEnabled,
		Name:     fmt.Sprintf("channel-%d", id),
		Weight:   &weight,
		Models:   modelName,
		Group:    group,
		Priority: &priority,
	}).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group:     group,
		Model:     modelName,
		ChannelId: id,
		Enabled:   true,
		Priority:  &priority,
		Weight:    weight,
	}).Error)
}

func newSelectRetryParam(modelName string, excluded map[int]struct{}) (*gin.Context, *RetryParam) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	return c, &RetryParam{
		Ctx:         c,
		TokenGroup:  "default",
		ModelName:   modelName,
		RequestPath: "/v1/chat/completions",
		Retry:       common.GetPointer(0),
		ExcludedIDs: excluded,
	}
}

func TestSelectChannelForRequestOverloadedFallback(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-overload-fallback-model"

	const chID1, chID2 = 7001, 7002
	createTestChannelForSelect(t, db, chID1, "default", modelName)
	createTestChannelForSelect(t, db, chID2, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 1,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	// Both channels reach max_inflight; chID2 is further past it. Selection
	// must fall back to the least loaded one instead of failing with 503.
	tr := loadbalancer.GlobalTracker()
	handles := []*loadbalancer.RequestHandle{tr.Begin(chID1, testModel), tr.Begin(chID2, testModel), tr.Begin(chID2, testModel), tr.Begin(chID2, testModel)}
	t.Cleanup(func() {
		for _, h := range handles {
			h.End(false, false)
		}
	})

	c, retry := newSelectRetryParam(modelName, nil)
	selected, selectGroup, err := SelectChannelForRequest(c, modelName, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, "default", selectGroup)
	assert.Equal(t, chID1, selected.Id, "should pick the least loaded overloaded channel")
}

func TestSelectChannelForRequestPrefersOverloadedOverDegradedFallback(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-degraded-vs-overloaded-model"

	const overloadedID, degradedID = 7051, 7052
	createTestChannelForSelect(t, db, overloadedID, "default", modelName)
	createTestChannelForSelect(t, db, degradedID, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 1,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 99, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	tr := loadbalancer.GlobalTracker()
	inflight := tr.Begin(overloadedID, testModel)
	t.Cleanup(func() { inflight.End(false, false) })
	// Three consecutive slow attempts mark the channel as degraded: usable, but
	// only as a last resort.
	for range 3 {
		tr.Begin(degradedID, testModel).End(true, false)
	}
	require.True(t, tr.IsDegraded(degradedID, testModel))

	c, retry := newSelectRetryParam(modelName, nil)
	selected, _, err := SelectChannelForRequest(c, modelName, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, overloadedID, selected.Id, "an overloaded channel beats a proven-slow one")
}

func TestSelectChannelForRequestDatabaseModeExcludedFilters(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-db-mode-excluded-model"

	const chID1, chID2 = 7101, 7102
	createTestChannelForSelect(t, db, chID1, "default", modelName)
	createTestChannelForSelect(t, db, chID2, "default", modelName)

	c, retry := newSelectRetryParam(modelName, map[int]struct{}{chID1: {}})
	selected, _, err := SelectChannelForRequest(c, modelName, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, chID2, selected.Id, "must select a non-excluded channel in database mode")
}

func TestSelectChannelForRequestExhaustsCandidates(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-many-channels-model"

	all := make([]int, 0, 8)
	for i := 1; i <= 8; i++ {
		createTestChannelForSelect(t, db, 7200+i, "default", modelName)
		all = append(all, 7200+i)
	}
	// Six of the eight are already known bad; the remaining two must stay
	// reachable however many skips precede them.
	excluded := make(map[int]struct{}, 6)
	for _, id := range all[:6] {
		excluded[id] = struct{}{}
	}

	c, retry := newSelectRetryParam(modelName, excluded)
	selected, _, err := SelectChannelForRequest(c, modelName, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Contains(t, []int{7207, 7208}, selected.Id)

	// Excluding every candidate is exhaustion, reported as "no available
	// channel" rather than as a database failure.
	for _, id := range all[6:] {
		excluded[id] = struct{}{}
	}
	c2, retry2 := newSelectRetryParam(modelName, excluded)
	selected, _, err = SelectChannelForRequest(c2, modelName, retry2)
	assert.Nil(t, selected)
	require.NotNil(t, err)
	assert.True(t, err.NoAvailableChannel)
}

// The candidate set must be resolved once, not once per skipped channel: the
// old per-attempt resolution issued two queries per skip and reached 150
// statements on a 57-channel model.
func TestSelectChannelForRequestResolvesCandidatesOnce(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-query-count-model"

	for i := 1; i <= 20; i++ {
		createTestChannelForSelect(t, db, 7300+i, "default", modelName)
	}
	excluded := make(map[int]struct{}, 19)
	for i := 1; i < 20; i++ {
		excluded[7300+i] = struct{}{}
	}

	queries := 0
	name := "test:count_queries"
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register(name, func(*gorm.DB) { queries++ }))
	t.Cleanup(func() { _ = db.Callback().Query().Remove(name) })

	c, retry := newSelectRetryParam(modelName, excluded)
	selected, _, err := SelectChannelForRequest(c, modelName, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, 7320, selected.Id)
	assert.LessOrEqual(t, queries, 4, "the candidate set must be resolved once, not per skipped channel")
}

// A model name that carries a thought-level modifier routes to the abilities
// of its normalized base name, so a request for "gpt-4o-mini-high" still finds
// the channels registered for "gpt-4o-mini".
func TestSelectChannelForRequestFallsBackToNormalizedModelName(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const requested = "gpt-4o-mini-high"
	const registered = "gpt-4o-mini"
	require.Equal(t, registered, ratio_setting.RoutingMatchModelName(requested))

	createTestChannelForSelect(t, db, 7401, "default", registered)

	c, retry := newSelectRetryParam(requested, nil)
	selected, _, err := SelectChannelForRequest(c, requested, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, 7401, selected.Id)
}

func TestSelectChannelForRequestFallsBackToCaseInsensitiveModelName(t *testing.T) {
	db := setupChannelSelectTest(t)
	oldMemoryCache := common.MemoryCacheEnabled
	defer func() {
		common.MemoryCacheEnabled = oldMemoryCache
	}()

	const requested = "space-bunny"
	const registered = "Space-Bunny"

	// 1. Database mode
	common.MemoryCacheEnabled = false
	createTestChannelForSelect(t, db, 7402, "default", registered)

	c, retry := newSelectRetryParam(requested, nil)
	selected, _, err := SelectChannelForRequest(c, requested, retry)
	require.Nil(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, 7402, selected.Id)

	// 2. Memory cache mode
	common.MemoryCacheEnabled = true
	model.InitChannelCache()

	c2, retry2 := newSelectRetryParam(requested, nil)
	selected2, _, err := SelectChannelForRequest(c2, requested, retry2)
	require.Nil(t, err)
	require.NotNil(t, selected2)
	assert.Equal(t, 7402, selected2.Id)
}

// The retry path is what "fail over to another channel" actually means, and it
// used to run the bare CacheGetRandomSatisfiedChannel. That helper only resolves
// by group/priority/weight: it never read use_channel and never consulted the
// loadbalancer. So the channel that had just failed stayed in the running, and
// with sticky routing on — the production default for chat traffic — the same
// StickyKey deterministically selected it again, burning the whole retry budget
// on one known-bad channel.
func TestSelectRetryChannelLeavesTheFailedChannel(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-retry-not-sticky-model"

	const chID1, chID2 = 7301, 7302
	createTestChannelForSelect(t, db, chID1, "default", modelName)
	createTestChannelForSelect(t, db, chID2, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	// A sticky key landing on the first channel of the tier, so a retry that
	// wrongly reuses sticky routing visibly returns the channel that failed.
	stickyKey := ""
	for i := 0; i < 1000 && stickyKey == ""; i++ {
		if key := fmt.Sprintf("prompt-%d", i); loadbalancer.StickyIndex(key, 2) == 0 {
			stickyKey = key
		}
	}
	require.NotEmpty(t, stickyKey)

	c, retry := newSelectRetryParam(modelName, nil)
	retry.StickyKey = stickyKey
	// use_channel is the authoritative record of what this request already
	// tried: the first attempt appended its channel through
	// SetupContextForSelectedChannel.
	c.Set("use_channel", []string{fmt.Sprintf("%d", chID1)})
	retry.SetRetry(1)

	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, chID2, selected.Id, "a retry must not land on the channel that just failed")
	assert.Contains(t, retry.ExcludedIDs, chID1, "a failed channel stays excluded for the remaining attempts")
}

// The retry path has to honour the breaker too. Without it a channel whose
// breaker is open is still eligible, so the very next attempt can be spent on
// the channel that was just confirmed unhealthy.
func TestSelectRetryChannelSkipsUnhealthyChannels(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-retry-skips-breaker-model"

	const chID1, chID2, chID3 = 7311, 7312, 7313
	createTestChannelForSelect(t, db, chID1, "default", modelName)
	createTestChannelForSelect(t, db, chID2, "default", modelName)
	createTestChannelForSelect(t, db, chID3, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 3600, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	tracker := loadbalancer.GlobalTracker()
	tracker.TripBreaker(chID1, testModel)
	tracker.TripBreaker(chID2, testModel)

	_, retry := newSelectRetryParam(modelName, nil)
	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, chID3, selected.Id, "a retry must not spend an attempt on a channel whose breaker is open")

	// With every candidate tripped there is nothing left to try. Returning nil
	// is what lets the caller stop cleanly instead of calling a known-bad
	// channel one more time.
	tracker.TripBreaker(chID3, testModel)
	_, retry2 := newSelectRetryParam(modelName, nil)
	selected, _, err = SelectRetryChannel(retry2)
	require.NoError(t, err)
	assert.Nil(t, selected, "an all-unhealthy pool must report exhaustion, not a channel")
}

// A retry round must keep the first round's fallbacks: when every remaining
// candidate is merely overloaded (or proven slow) the request still gets a
// channel, instead of a 503 that hides the previous attempt's real error.
func TestSelectRetryChannelFallsBackWhenPoolIsBusy(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-retry-busy-fallback-model"

	const failedID, busyID, busierID, slowID = 7321, 7322, 7323, 7324
	for _, id := range []int{failedID, busyID, busierID, slowID} {
		createTestChannelForSelect(t, db, id, "default", modelName)
	}

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 1,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 99, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	tr := loadbalancer.GlobalTracker()
	handles := []*loadbalancer.RequestHandle{tr.Begin(busyID, testModel), tr.Begin(busierID, testModel), tr.Begin(busierID, testModel)}
	t.Cleanup(func() {
		for _, h := range handles {
			h.End(false, false)
		}
	})
	for range 3 {
		tr.Begin(slowID, testModel).End(true, false)
	}
	require.True(t, tr.IsDegraded(slowID, testModel))

	c, retry := newSelectRetryParam(modelName, nil)
	c.Set("use_channel", []string{fmt.Sprintf("%d", failedID)})
	retry.SetRetry(1)
	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	require.NotNil(t, selected, "a busy pool must not turn a retry into a 503")
	assert.Equal(t, busyID, selected.Id, "least-loaded overloaded channel beats a busier one and a proven-slow one")

	// Once the overloaded channels have been tried too, the degraded channel is
	// the last resort.
	c2, retry2 := newSelectRetryParam(modelName, nil)
	c2.Set("use_channel", []string{fmt.Sprintf("%d", failedID), fmt.Sprintf("%d", busyID), fmt.Sprintf("%d", busierID)})
	retry2.SetRetry(3)
	selected, _, err = SelectRetryChannel(retry2)
	require.NoError(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, slowID, selected.Id)
}

// Mutex groups pin a request to one channel of the pair: once either side is
// excluded (failed attempt, breaker trip, sticky collision), the other side
// must never be picked for the same request. This is what prevents Responses
// API stateful calls from leaking across Azure resources that do not
// recognize each other's previous_response_id.
func TestSelectRetryChannelMutexExcludesSibling(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-mutex-model"

	// Hardcoded mutex triple used in production: agentrouter-1, anyrouter, agentrouter-2.
	const chID151, chID154, chID274 = 151, 154, 274
	createTestChannelForSelect(t, db, chID151, "default", modelName)
	createTestChannelForSelect(t, db, chID154, "default", modelName)
	createTestChannelForSelect(t, db, chID274, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	// First attempt landed on 151 and failed; the retry must not pick 154 or 274.
	c, retry := newSelectRetryParam(modelName, nil)
	c.Set("use_channel", []string{"151"})
	retry.SetRetry(1)

	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	assert.Nil(t, selected, "mutex siblings must not be picked after one side failed")
	assert.Contains(t, retry.ExcludedIDs, chID151, "the failed channel stays excluded")
	assert.Contains(t, retry.ExcludedIDs, chID154, "the mutex sibling is excluded as well")
	assert.Contains(t, retry.ExcludedIDs, chID274, "the mutex sibling is excluded as well")
}

// The reverse direction works the same way: 154 first (the anyrouter channel
// that actually serves gpt-6-astra / gpt-6.1-sol), then 151 and 274 are locked
// out. This is the failover pair production logs showed (重试：154->274) that
// triggered the three-way expansion.
func TestSelectRetryChannelMutexExcludesSiblingReverse(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-mutex-reverse-model"

	const chID151, chID154, chID274 = 151, 154, 274
	createTestChannelForSelect(t, db, chID151, "default", modelName)
	createTestChannelForSelect(t, db, chID154, "default", modelName)
	createTestChannelForSelect(t, db, chID274, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	c, retry := newSelectRetryParam(modelName, nil)
	c.Set("use_channel", []string{"154"})
	retry.SetRetry(1)

	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	assert.Nil(t, selected, "mutex siblings must not be picked after one side failed")
	assert.Contains(t, retry.ExcludedIDs, chID154, "the failed channel stays excluded")
	assert.Contains(t, retry.ExcludedIDs, chID151, "the mutex sibling is excluded as well")
	assert.Contains(t, retry.ExcludedIDs, chID274, "the mutex sibling is excluded as well")
}

// Channels outside the mutex group are not affected.
func TestSelectRetryChannelMutexLeavesOtherChannelsAlone(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-mutex-others-model"

	const chID151, chID154, chID274, chID999 = 151, 154, 274, 999
	createTestChannelForSelect(t, db, chID151, "default", modelName)
	createTestChannelForSelect(t, db, chID154, "default", modelName)
	createTestChannelForSelect(t, db, chID274, "default", modelName)
	createTestChannelForSelect(t, db, chID999, "default", modelName)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	c, retry := newSelectRetryParam(modelName, nil)
	c.Set("use_channel", []string{"151"})
	retry.SetRetry(1)

	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	require.NotNil(t, selected, "non-mutex channels remain eligible")
	assert.Equal(t, chID999, selected.Id, "the retry must land on the only non-mutex channel left")
	assert.Contains(t, retry.ExcludedIDs, chID151, "the failed channel stays excluded")
	assert.Contains(t, retry.ExcludedIDs, chID154, "the mutex sibling is excluded")
	assert.Contains(t, retry.ExcludedIDs, chID274, "the mutex sibling is excluded")
	assert.NotContains(t, retry.ExcludedIDs, chID999, "non-mutex channels are not excluded")
}

// The mutex expansion is an invariant of the excluded set, not a one-time entry
// step: when the tracker (breaker/inflight) skips 151 INSIDE the retry loop,
// that exclusion happens after the entry-time expansion ran, so the sibling 274
// must be excluded before the next resolve. Regression: this used to return 274
// in the same call, exactly the "breaker trip" leak the mutex groups exist to
// prevent.
func TestSelectRetryChannelMutexCoversBreakerTripWithinCall(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-mutex-breaker-trip-model"

	const chID151, chID274, chIDStale = 151, 274, 888
	zeroWeight := uint(0)
	heavyWeight := uint(1000)
	createTestChannelForSelectWeighted(t, db, chID151, "default", modelName, heavyWeight)
	createTestChannelForSelectWeighted(t, db, chID274, "default", modelName, zeroWeight)

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

	// 151 is breaker-tripped but NOT excluded at entry (previous attempt was on
	// an unrelated channel), so the entry-time mutex expansion is a no-op. The
	// loop must apply it again after the tracker skip.
	loadbalancer.GlobalTracker().TripBreaker(chID151, modelName)

	c, retry := newSelectRetryParam(modelName, nil)
	c.Set("use_channel", []string{fmt.Sprintf("%d", chIDStale)})
	retry.SetRetry(1)

	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	assert.Nil(t, selected, "with 151 tripped and 274 mutex-excluded, the pair must be exhausted")
	assert.Contains(t, retry.ExcludedIDs, chIDStale, "the unrelated previous channel stays excluded")
	assert.Contains(t, retry.ExcludedIDs, chID151, "the breaker-tripped channel is excluded")
	assert.Contains(t, retry.ExcludedIDs, chID274, "the mutex sibling is excluded by the in-loop re-application")
}

// createTestChannelForSelectWeighted is createTestChannelForSelect with an
// explicit weight: the weighted-random Pick needs channel 151 to dominate the
// tier (weight 1000 vs 0) so the breaker-trip path above is deterministic
// instead of a coin flip between the mutex siblings.
func createTestChannelForSelectWeighted(t *testing.T, db *gorm.DB, id int, group, modelName string, weight uint) {
	t.Helper()
	priority := int64(0)
	require.NoError(t, db.Create(&model.Channel{
		Id:       id,
		Type:     constant.ChannelTypeOpenAI,
		Key:      fmt.Sprintf("key-%d", id),
		Status:   common.ChannelStatusEnabled,
		Name:     fmt.Sprintf("channel-%d", id),
		Weight:   &weight,
		Models:   modelName,
		Group:    group,
		Priority: &priority,
	}).Error)
	require.NoError(t, db.Create(&model.Ability{
		Group:     group,
		Model:     modelName,
		ChannelId: id,
		Enabled:   true,
		Priority:  &priority,
		Weight:    weight,
	}).Error)
}

// testModel 测试里统一用的模型名。per_model 默认关闭，模型名会被 scopeKey
// 折叠成渠道级，所以这些用例的语义与 v29.10 一致。
const testModel = "gpt-4o"

func TestSelectChannelForRequestSkipsAndRejectsPinnedQuotaExhaustedChannel(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	prevUnit := common.QuotaPerUnit
	common.QuotaPerUnit = 500_000
	model.ResetAllChannelQuotaCapStates()
	t.Cleanup(func() {
		common.QuotaPerUnit = prevUnit
		model.ResetAllChannelQuotaCapStates()
	})

	const modelName = "gemini-4-neon"
	createTestChannelForSelect(t, db, 501, "default", modelName)
	createTestChannelForSelect(t, db, 502, "default", modelName)

	// Cap channel 501 at $90 and mark $90.10 already consumed
	var ch501 model.Channel
	require.NoError(t, db.First(&ch501, 501).Error)
	ch501.SetSetting(kitdto.ChannelSettings{MaxQuotaUSD: 90})
	ch501.UsedQuota = 45_050_000
	require.NoError(t, db.Model(&ch501).Updates(map[string]any{
		"setting":    ch501.Setting,
		"used_quota": ch501.UsedQuota,
	}).Error)

	// 1. Normal routing must skip 501 and pick 502
	c, retry := newSelectRetryParam(modelName, nil)
	selected, _, selErr := SelectChannelForRequest(c, modelName, retry)
	require.Nil(t, selErr)
	require.NotNil(t, selected)
	assert.Equal(t, 502, selected.Id)

	// 2. Pinned request to 501 must also be rejected (403 Forbidden)
	cPin, retryPin := newSelectRetryParam(modelName, nil)
	GetChannelConstraints(cPin).AddPin(dto.ChannelPin{
		ChannelId: 501,
		Source:    dto.PinSourceToken,
		Rank:      dto.PinRankToken,
		RetryMode: dto.PinRetrySingleAttempt,
	})
	pinnedSelected, _, pinErr := SelectChannelForRequest(cPin, modelName, retryPin)
	assert.Nil(t, pinnedSelected)
	require.NotNil(t, pinErr)
	assert.Equal(t, 403, pinErr.StatusCode)
}

func TestSelectRetryChannelReusedParamPreservesBusyAndDegradedFallbacks(t *testing.T) {
	t.Run("reused RetryParam keeps unattempted overloaded and degraded fallbacks", func(t *testing.T) {
		db := setupChannelSelectTest(t)
		common.MemoryCacheEnabled = false
		const modelName = "test-reused-param-fallback-model"

		const failedID, busyID, degradedID, healthyID = 7331, 7332, 7334, 7333
		createTestChannelForSelectWeighted(t, db, failedID, "default", modelName, 0)
		createTestChannelForSelectWeighted(t, db, busyID, "default", modelName, 1000)
		createTestChannelForSelectWeighted(t, db, degradedID, "default", modelName, 1000)
		createTestChannelForSelectWeighted(t, db, healthyID, "default", modelName, 0)

		perModel := true
		loadbalancer.SetPolicy(&loadbalancer.Policy{
			Enabled: true,
			Default: loadbalancer.ChannelPolicy{
				MaxInflight: 1,
				Breaker:     loadbalancer.BreakerPolicy{PerModel: &perModel, FailureThreshold: 5, CooldownSeconds: 300, HalfOpenProbes: 1},
			},
		})
		t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

		tr := loadbalancer.GlobalTracker()
		busyHandle := tr.Begin(busyID, modelName)
		t.Cleanup(func() { busyHandle.End(false, false) })
		require.Greater(t, tr.DegradeChannelForFault(degradedID, modelName), time.Duration(0))

		c, retry := newSelectRetryParam(modelName, nil)
		c.Set("use_channel", []string{fmt.Sprintf("%d", failedID)})
		retry.SetRetry(1)

		// 第 1 轮重试：busyID/degradedID 权重最高，必先被扫到并短暂跳过，然后选中 healthyID。
		selected, _, err := SelectRetryChannel(retry)
		require.NoError(t, err)
		require.NotNil(t, selected)
		assert.Equal(t, healthyID, selected.Id)
		assert.NotContains(t, retry.ExcludedIDs, busyID, "未实际尝试的 overloaded 渠道不得被永久写入 ExcludedIDs")
		assert.NotContains(t, retry.ExcludedIDs, degradedID, "未实际尝试的 degraded 渠道不得被永久写入 ExcludedIDs")

		// 第 2 轮重试复用同一个 *RetryParam：healthyID 失败后仍应兜底回 overloaded 的 busyID。
		c.Set("use_channel", []string{fmt.Sprintf("%d", failedID), fmt.Sprintf("%d", healthyID)})
		retry.SetRetry(2)
		selected, _, err = SelectRetryChannel(retry)
		require.NoError(t, err)
		require.NotNil(t, selected, "复用 RetryParam 后不得误报无可用渠道，应回退到 overloaded 渠道")
		assert.Equal(t, busyID, selected.Id)

		// 第 3 轮重试复用同一个 *RetryParam：busyID 也失败后仍应兜底回 degraded 的 degradedID。
		c.Set("use_channel", []string{fmt.Sprintf("%d", failedID), fmt.Sprintf("%d", healthyID), fmt.Sprintf("%d", busyID)})
		retry.SetRetry(3)
		selected, _, err = SelectRetryChannel(retry)
		require.NoError(t, err)
		require.NotNil(t, selected, "复用 RetryParam 后仍应保留 degraded 兜底渠道")
		assert.Equal(t, degradedID, selected.Id)
	})

	t.Run("degraded mutex member 154 does not lock healthy siblings 151 or 274", func(t *testing.T) {
		db := setupChannelSelectTest(t)
		common.MemoryCacheEnabled = false
		const modelName = "test-degraded-mutex-no-lockout-model"

		const failedID, degraded154, sibling151, sibling274 = 7335, 154, 151, 274
		createTestChannelForSelectWeighted(t, db, failedID, "default", modelName, 0)
		createTestChannelForSelectWeighted(t, db, degraded154, "default", modelName, 1000)
		createTestChannelForSelectWeighted(t, db, sibling151, "default", modelName, 0)

		perModel := true
		loadbalancer.SetPolicy(&loadbalancer.Policy{
			Enabled: true,
			Default: loadbalancer.ChannelPolicy{
				MaxInflight: 8,
				Breaker:     loadbalancer.BreakerPolicy{PerModel: &perModel, FailureThreshold: 5, CooldownSeconds: 300, HalfOpenProbes: 1},
			},
			Channels: map[int]loadbalancer.ChannelPolicy{
				degraded154: {
					BreakerExempt: true,
					MaxInflight:   8,
					Breaker:       loadbalancer.BreakerPolicy{PerModel: &perModel, FailureThreshold: 5, CooldownSeconds: 300, HalfOpenProbes: 1},
				},
			},
		})
		t.Cleanup(func() { loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false}) })

		tr := loadbalancer.GlobalTracker()
		tr.ResetChannelBreakers(degraded154)
		tr.ResetChannelBreakers(sibling151)
		tr.ResetChannelBreakers(sibling274)
		t.Cleanup(func() {
			tr.ResetChannelBreakers(degraded154)
			tr.ResetChannelBreakers(sibling151)
			tr.ResetChannelBreakers(sibling274)
		})
		require.Greater(t, tr.DegradeChannelForFault(degraded154, modelName), time.Duration(0))

		c, retry := newSelectRetryParam(modelName, nil)
		c.Set("use_channel", []string{fmt.Sprintf("%d", failedID)})
		retry.SetRetry(1)

		selected, _, err := SelectRetryChannel(retry)
		require.NoError(t, err)
		require.NotNil(t, selected, "降级但未熔断且未尝试的 #154 不得在扫描阶段锁死健康兄弟 #151")
		assert.Equal(t, sibling151, selected.Id)
		assert.NotContains(t, retry.ExcludedIDs, degraded154)
		assert.NotContains(t, retry.ExcludedIDs, sibling274)
	})
}

func TestSelectRetryChannelDeprioritizesFailedProxyHostAndFallsBack(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-failed-proxy-reroute-model"

	const failedID, siblingProxyID, directHealthyID = 7401, 7402, 7403
	createTestChannelForSelectWeighted(t, db, failedID, "default", modelName, 1000)
	createTestChannelForSelectWeighted(t, db, siblingProxyID, "default", modelName, 1000)
	createTestChannelForSelectWeighted(t, db, directHealthyID, "default", modelName, 0)

	setProxy := func(id int, proxy string) {
		var ch model.Channel
		require.NoError(t, db.First(&ch, id).Error)
		ch.SetSetting(kitdto.ChannelSettings{Proxy: proxy})
		require.NoError(t, db.Model(&ch).Update("setting", ch.Setting).Error)
	}
	setProxy(failedID, "http://mangoapi-ch7401:pw@127.0.0.1:9101")
	setProxy(siblingProxyID, "http://mangoapi-ch7402:pw@127.0.0.1:9101")

	c, retry := newSelectRetryParam(modelName, nil)
	c.Set("use_channel", []string{fmt.Sprintf("%d", failedID)})
	retry.SetRetry(1)
	retry.RecordFailedProxyHost("127.0.0.1:9101")

	// 同代理渠道 siblingProxyID 虽权重极高，但本轮应优先绕开直接切往直连渠道 directHealthyID。
	selected, _, err := SelectRetryChannel(retry)
	require.NoError(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, directHealthyID, selected.Id)
	assert.NotContains(t, retry.ExcludedIDs, siblingProxyID, "暂时绕开的同代理渠道不得被永久写脏到 ExcludedIDs")

	// 若直连渠道也失败且再无其他渠道，仍兜底回 siblingProxyID，而不是直接 503。
	c.Set("use_channel", []string{fmt.Sprintf("%d", failedID), fmt.Sprintf("%d", directHealthyID)})
	retry.SetRetry(2)
	selected, _, err = SelectRetryChannel(retry)
	require.NoError(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, siblingProxyID, selected.Id)
}

func TestSelectChannelForRequestSkipsGloballyCooledProxyAndRecoversOnClear(t *testing.T) {
	db := setupChannelSelectTest(t)
	common.MemoryCacheEnabled = false
	const modelName = "test-global-proxy-cooldown-model"

	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{
			MaxInflight: 8,
			Breaker:     loadbalancer.BreakerPolicy{FailureThreshold: 5, CooldownSeconds: 60, HalfOpenProbes: 1},
		},
	})
	loadbalancer.GlobalTracker().ResetProxyCooldowns()
	t.Cleanup(func() {
		loadbalancer.GlobalTracker().ResetProxyCooldowns()
		loadbalancer.SetPolicy(&loadbalancer.Policy{Enabled: false})
	})

	const proxyHighID, directLowID = 7411, 7412
	createTestChannelForSelectWeighted(t, db, proxyHighID, "default", modelName, 1000)
	createTestChannelForSelectWeighted(t, db, directLowID, "default", modelName, 0)

	var ch model.Channel
	require.NoError(t, db.First(&ch, proxyHighID).Error)
	ch.SetSetting(kitdto.ChannelSettings{Proxy: "socks5://user:pass@127.0.0.1:9101"})
	require.NoError(t, db.Model(&ch).Update("setting", ch.Setting).Error)

	// 标记 127.0.0.1:9101 全局不可达后，全新请求（FailedProxyHosts 为空）应直接绕开高优代理渠道。
	loadbalancer.GlobalTracker().MarkProxyUnreachableFor("127.0.0.1:9101", 5*time.Second)

	cFresh, retryFresh := newSelectRetryParam(modelName, nil)
	selected, _, selErr := SelectChannelForRequest(cFresh, modelName, retryFresh)
	require.Nil(t, selErr)
	require.NotNil(t, selected)
	assert.Equal(t, directLowID, selected.Id, "全局代理冷却期间新请求应优先直选直连渠道")

	// 若直连渠道不可用，仍兜底回 proxyHighID 探活而非误报无可用渠道。
	cRetry, retryOnlyProxy := newSelectRetryParam(modelName, nil)
	cRetry.Set("use_channel", []string{fmt.Sprintf("%d", directLowID)})
	retryOnlyProxy.SetRetry(1)
	selected, _, err := SelectRetryChannel(retryOnlyProxy)
	require.NoError(t, err)
	require.NotNil(t, selected)
	assert.Equal(t, proxyHighID, selected.Id)

	// 一旦恢复成功清除冷却，后续新请求立即恢复选中高优代理渠道。
	loadbalancer.GlobalTracker().ClearProxyUnreachable("127.0.0.1:9101")
	cAfterClear, retryAfterClear := newSelectRetryParam(modelName, nil)
	selected, _, selErr = SelectChannelForRequest(cAfterClear, modelName, retryAfterClear)
	require.Nil(t, selErr)
	require.NotNil(t, selected)
	assert.Equal(t, proxyHighID, selected.Id)
}
