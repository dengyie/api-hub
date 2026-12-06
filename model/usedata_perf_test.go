package model

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/dengyie/apihub/common"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type legacyQuotaDataSchema struct {
	Id        int    `gorm:"primaryKey"`
	UserID    int    `gorm:"index"`
	Username  string `gorm:"index:idx_qdt_model_user_name,priority:2;size:64;default:''"`
	ModelName string `gorm:"index:idx_qdt_model_user_name,priority:1;size:64;default:''"`
	CreatedAt int64  `gorm:"bigint;index:idx_qdt_created_at,priority:2"`
	UseGroup  string `gorm:"index;size:64;default:''"`
	TokenID   int    `gorm:"index;default:0"`
	ChannelID int    `gorm:"index;default:0"`
	NodeName  string `gorm:"index;size:64;default:''"`
	TokenUsed int    `gorm:"default:0"`
	Count     int    `gorm:"default:0"`
	Quota     int    `gorm:"default:0"`
}

func (legacyQuotaDataSchema) TableName() string {
	return "quota_data"
}

func TestQuotaDataMigrationAddsCompositeIndexWithoutTableRebuild(t *testing.T) {
	recorder := &migrationSQLRecorder{}
	db, err := gorm.Open(sqlite.Open(t.TempDir()+"/quota_mig.db?"+common.SQLiteConcurrencyParams), &gorm.Config{
		Logger: recorder,
	})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })

	require.NoError(t, db.AutoMigrate(&legacyQuotaDataSchema{}))
	recorder.reset()

	require.NoError(t, db.AutoMigrate(&QuotaData{}))
	mutations := recorder.schemaMutations()
	require.NotEmpty(t, mutations)
	for _, stmt := range mutations {
		upper := strings.ToUpper(strings.TrimSpace(stmt))
		assert.True(t, strings.HasPrefix(upper, "CREATE INDEX") || strings.HasPrefix(upper, "CREATE UNIQUE INDEX"),
			"expected only CREATE INDEX without table rebuild, got: %s", stmt)
	}
	assert.Contains(t, strings.Join(mutations, "\n"), "idx_qdt_user_created_bucket")
}

func TestQuotaDataQueryPlanUsesCompositeIndex(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(t.TempDir()+"/quota_plan.db?"+common.SQLiteConcurrencyParams), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&QuotaData{}))

	seed := make([]QuotaData, 0, 500)
	for i := 0; i < 500; i++ {
		seed = append(seed, QuotaData{
			UserID:    1,
			Username:  "root",
			ModelName: fmt.Sprintf("model-%d", i%10),
			CreatedAt: int64(1700000000 + (i/10)*3600),
			UseGroup:  "default",
			TokenID:   1 + (i % 5),
			ChannelID: 100 + (i % 7),
			NodeName:  "mesh-tebi",
			Count:     1,
			Quota:     10,
			TokenUsed: 100,
		})
	}
	require.NoError(t, db.CreateInBatches(&seed, 100).Error)

	type planRow struct {
		Detail string `gorm:"column:detail"`
	}

	var lookupPlan []planRow
	require.NoError(t, db.Raw(
		"EXPLAIN QUERY PLAN SELECT * FROM quota_data WHERE user_id = ? AND username = ? AND model_name = ? AND created_at = ? AND use_group = ? AND token_id = ? AND channel_id = ? AND node_name = ? LIMIT 1",
		1, "root", "model-1", int64(1700003600), "default", 2, 101, "mesh-tebi",
	).Scan(&lookupPlan).Error)
	var lookupDetails strings.Builder
	for _, r := range lookupPlan {
		lookupDetails.WriteString(r.Detail)
		lookupDetails.WriteByte('\n')
	}
	assert.Contains(t, lookupDetails.String(), "idx_qdt_user_created_bucket")

	var rangePlan []planRow
	require.NoError(t, db.Raw(
		"EXPLAIN QUERY PLAN SELECT user_id, username, model_name, created_at, sum(count), sum(quota), sum(token_used) FROM quota_data WHERE user_id = ? AND created_at >= ? AND created_at <= ? GROUP BY user_id, username, model_name, created_at",
		1, int64(1700000000), int64(1700036000),
	).Scan(&rangePlan).Error)
	var rangeDetails strings.Builder
	for _, r := range rangePlan {
		rangeDetails.WriteString(r.Detail)
		rangeDetails.WriteByte('\n')
	}
	assert.Contains(t, rangeDetails.String(), "idx_qdt_user_created_bucket")
}

func TestSaveQuotaDataCacheUpsertsAndConcurrentLogQuotaData(t *testing.T) {
	truncateTables(t)
	CacheQuotaDataLock.Lock()
	CacheQuotaData = make(map[string]*QuotaData)
	CacheQuotaDataLock.Unlock()
	t.Cleanup(func() {
		CacheQuotaDataLock.Lock()
		CacheQuotaData = make(map[string]*QuotaData)
		CacheQuotaDataLock.Unlock()
	})

	// Empty flush should be a safe no-op.
	SaveQuotaDataCache()

	// First flush inserts; second flush increments the existing row cleanly.
	params := QuotaDataLogParams{
		UserID:    1,
		Username:  "alice",
		ModelName: "gpt-4o",
		CreatedAt: 7205,
		UseGroup:  "default",
		TokenID:   10,
		ChannelID: 20,
		NodeName:  "node-1",
		Quota:     100,
		TokenUsed: 50,
	}
	LogQuotaData(params)
	SaveQuotaDataCache()

	LogQuotaData(params)
	LogQuotaData(params)
	SaveQuotaDataCache()

	var rows []QuotaData
	require.NoError(t, DB.Where("user_id = ? AND model_name = ?", 1, "gpt-4o").Find(&rows).Error)
	require.Len(t, rows, 1)
	assert.Equal(t, 3, rows[0].Count)
	assert.Equal(t, 300, rows[0].Quota)
	assert.Equal(t, 150, rows[0].TokenUsed)

	// Concurrent writers and flushers under -race must conserve every sample.
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				LogQuotaData(QuotaDataLogParams{
					UserID:    2,
					Username:  "bob",
					ModelName: fmt.Sprintf("m-%d", worker%3),
					CreatedAt: 10800,
					UseGroup:  "default",
					TokenID:   1,
					ChannelID: 1,
					NodeName:  "node-1",
					Quota:     10,
					TokenUsed: 5,
				})
				if i%5 == 0 {
					SaveQuotaDataCache()
				}
			}
		}(w)
	}
	wg.Wait()
	SaveQuotaDataCache()

	var bobCount int64
	var bobQuota int64
	require.NoError(t, DB.Table("quota_data").Select("COALESCE(SUM(count),0)").Where("user_id = ?", 2).Scan(&bobCount).Error)
	require.NoError(t, DB.Table("quota_data").Select("COALESCE(SUM(quota),0)").Where("user_id = ?", 2).Scan(&bobQuota).Error)
	assert.Equal(t, int64(200), bobCount)
	assert.Equal(t, int64(2000), bobQuota)

	// Failed transaction must re-merge entries back into CacheQuotaData with Id == 0.
	failCb := "test_fail_quota_create"
	require.NoError(t, DB.Callback().Create().Before("gorm:create").Register(failCb, func(tx *gorm.DB) {
		if tx.Statement.Table == "quota_data" {
			tx.AddError(errors.New("injected write error"))
		}
	}))
	LogQuotaData(QuotaDataLogParams{
		UserID:    3,
		Username:  "carol",
		ModelName: "claude-opus-4-6",
		CreatedAt: 14400,
		UseGroup:  "default",
		TokenID:   99,
		ChannelID: 88,
		NodeName:  "node-1",
		Quota:     77,
		TokenUsed: 33,
	})
	SaveQuotaDataCache()
	require.NoError(t, DB.Callback().Create().Remove(failCb))

	CacheQuotaDataLock.Lock()
	require.Len(t, CacheQuotaData, 1)
	for _, pending := range CacheQuotaData {
		assert.Equal(t, 0, pending.Id)
	}
	CacheQuotaDataLock.Unlock()

	SaveQuotaDataCache()
	var carolRows []QuotaData
	require.NoError(t, DB.Where("user_id = ?", 3).Find(&carolRows).Error)
	require.Len(t, carolRows, 1)
	assert.Equal(t, 77, carolRows[0].Quota)
}

func BenchmarkSaveQuotaDataCache(b *testing.B) {
	prevDB := DB
	prevCache := CacheQuotaData
	b.Cleanup(func() {
		DB = prevDB
		CacheQuotaDataLock.Lock()
		CacheQuotaData = prevCache
		CacheQuotaDataLock.Unlock()
	})

	db, err := gorm.Open(sqlite.Open(b.TempDir()+"/quota_bench.db?"+common.SQLiteConcurrencyParams), &gorm.Config{})
	if err != nil {
		b.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		b.Fatal(err)
	}
	configureSQLPool(sqlDB, common.DatabaseTypeSQLite)
	b.Cleanup(func() { _ = sqlDB.Close() })
	if err := db.AutoMigrate(&QuotaData{}); err != nil {
		b.Fatal(err)
	}
	DB = db

	seed := make([]QuotaData, 0, 5000)
	for i := 0; i < 5000; i++ {
		seed = append(seed, QuotaData{
			UserID:    1,
			Username:  "root",
			ModelName: fmt.Sprintf("model-%d", i%30),
			CreatedAt: int64(1700000000 + (i/30)*3600),
			UseGroup:  "default",
			TokenID:   1,
			ChannelID: 100 + (i % 5),
			NodeName:  "mesh-tebi",
			Count:     1,
			Quota:     10,
			TokenUsed: 100,
		})
	}
	if err := db.CreateInBatches(&seed, 200).Error; err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		for m := 0; m < 30; m++ {
			LogQuotaData(QuotaDataLogParams{
				UserID:    1,
				Username:  "root",
				ModelName: fmt.Sprintf("model-%d", m),
				CreatedAt: 1700000000 + int64(m/30)*3600,
				UseGroup:  "default",
				TokenID:   1,
				ChannelID: 100 + (m % 5),
				NodeName:  "mesh-tebi",
				Quota:     10,
				TokenUsed: 100,
			})
		}
		b.StartTimer()
		SaveQuotaDataCache()
	}
}
