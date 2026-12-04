package controller

import (
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/model"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestNormalizeModelNameKey(t *testing.T) {
	assert.Equal(t, normalizeModelNameKey("minimax-m3.1-flash"), normalizeModelNameKey("minimax-m3-1-flash"))
	assert.Equal(t, normalizeModelNameKey("claude-opus-5-5"), normalizeModelNameKey("claude-opus-5.5"))
	assert.Equal(t, normalizeModelNameKey("hy4-flash"), normalizeModelNameKey("hy4flash"))
	assert.Equal(t, normalizeModelNameKey("minimax-h3"), normalizeModelNameKey("MiniMax-H3"))
	assert.Equal(t, normalizeModelNameKey("gpt-6.1-sol"), normalizeModelNameKey("gpt-61-sol"))

	assert.NotEqual(t, normalizeModelNameKey("gpt-6.1-sol"), normalizeModelNameKey("gpt-6.2-sol"))
	assert.NotEqual(t, normalizeModelNameKey("fal-ai/veo3.1"), normalizeModelNameKey("fal-ai/veo3.1/image-to-video"))
}

func TestValidateChannelModelsAndMapping(t *testing.T) {
	canonical := map[string]string{
		normalizeModelNameKey("minimax-m3.1-flash"): "minimax-m3.1-flash",
		normalizeModelNameKey("claude-opus-5-5"):    "claude-opus-5-5",
		normalizeModelNameKey("hy4-flash"):          "hy4-flash",
		normalizeModelNameKey("minimax-h3"):         "minimax-h3",
	}

	t.Run("exact canonical models pass", func(t *testing.T) {
		mapping := `{"minimax-m3.1-flash":"minimax-m3-1-flash","orphan-key":"upstream-x"}`
		err := validateChannelModelsAndMapping("minimax-m3.1-flash,claude-opus-5-5,brand-new-model", &mapping, 0, canonical)
		assert.NoError(t, err)
	})

	t.Run("empty models allowed for partial update", func(t *testing.T) {
		assert.NoError(t, validateChannelModelsAndMapping("", nil, 401, canonical))
		assert.NoError(t, validateChannelModelsAndMapping("   ", nil, 401, canonical))
	})

	t.Run("rejects hyphen dot case and missing hyphen collisions", func(t *testing.T) {
		for _, bad := range []struct {
			raw       string
			wantCanon string
		}{
			{"minimax-m3-1-flash", "minimax-m3.1-flash"},
			{"claude-opus-5.5", "claude-opus-5-5"},
			{"hy4flash", "hy4-flash"},
			{"MiniMax-H3", "minimax-h3"},
		} {
			err := validateChannelModelsAndMapping(bad.raw, nil, 0, canonical)
			require.Error(t, err)
			assert.Contains(t, err.Error(), bad.wantCanon)
			assert.Contains(t, err.Error(), "model_mapping")
		}
	})

	t.Run("rejects whitespace and intra-channel duplicates", func(t *testing.T) {
		err := validateChannelModelsAndMapping(" minimax-m3.1-flash ", nil, 0, canonical)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "空白")

		err = validateChannelModelsAndMapping("glm-5.3,glm-5.3", nil, 0, canonical)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "重复")

		err = validateChannelModelsAndMapping("custom-a.1,custom-a-1", nil, 0, canonical)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "仅存在大小写或标点差异")
	})

	t.Run("rejects mapping key only differing by punctuation or case", func(t *testing.T) {
		badMap := `{"minimax-m3-1-flash":"upstream-x"}`
		err := validateChannelModelsAndMapping("minimax-m3.1-flash", &badMap, 0, canonical)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "model_mapping")
		assert.Contains(t, err.Error(), "minimax-m3.1-flash")
	})
}

func TestLoadCanonicalChannelModelsDBAndValidateChannel(t *testing.T) {
	originalDB := model.DB
	database, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := database.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, database.AutoMigrate(&model.Model{}, &model.Ability{}, &model.Channel{}))
	model.DB = database
	t.Cleanup(func() {
		model.DB = originalDB
	})

	// 1. models 表中仅 active & 未软删条目生效；软删旧行 (claude-sonnet-5.5) 与禁用行不产生误报。
	require.NoError(t, database.Create(&model.Model{ModelName: "claude-sonnet-5-5", Status: 1}).Error)
	require.NoError(t, database.Create(&model.Model{
		ModelName: "claude-sonnet-5.5",
		Status:    1,
		DeletedAt: gorm.DeletedAt{Time: time.Now(), Valid: true},
	}).Error)
	require.NoError(t, database.Create(&model.Model{ModelName: "Disabled-Only", Status: 2}).Error)

	// 2. abilities 中其它启用渠道汇总（#401 是被编辑对象自身，带错误拼写）。
	require.NoError(t, database.Create(&model.Ability{Group: "default", Model: "minimax-m3.1-flash", ChannelId: 90, Enabled: true}).Error)
	require.NoError(t, database.Create(&model.Ability{Group: "default", Model: "minimax-m3.1-flash", ChannelId: 131, Enabled: true}).Error)
	require.NoError(t, database.Create(&model.Ability{Group: "default", Model: "minimax-m3-1-flash", ChannelId: 401, Enabled: true}).Error)

	canonForAdd := loadCanonicalChannelModels(0)
	assert.Equal(t, "claude-sonnet-5-5", canonForAdd[normalizeModelNameKey("claude-sonnet-5.5")])
	assert.NotContains(t, canonForAdd, normalizeModelNameKey("Disabled-Only"))
	assert.Equal(t, "minimax-m3.1-flash", canonForAdd[normalizeModelNameKey("minimax-m3-1-flash")])

	// 新增渠道携带错拼被拒绝
	badAdd := &model.Channel{Models: "minimax-m3-1-flash"}
	err = validateChannel(badAdd, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "minimax-m3.1-flash")

	// 编辑 #401 改为标准名 + model_mapping 通过
	fixedMap := `{"minimax-m3.1-flash":"minimax-m3-1-flash"}`
	goodUpdate := &model.Channel{
		Id:           401,
		Models:       "minimax-m3.1-flash,disabled-only",
		ModelMapping: common.GetPointer(fixedMap),
	}
	assert.NoError(t, validateChannel(goodUpdate, false))

	// 编辑 #401 若仍保留错误拼写被拒绝（因 #90/#131 已确立规范名）
	badUpdate := &model.Channel{Id: 401, Models: "minimax-m3-1-flash"}
	assert.Error(t, validateChannel(badUpdate, false))
}
