package model

import (
	"maps"
	"testing"

	"github.com/dengyie/apihub/common"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSyncOptionsFromDatabaseSkipsNoOpAndAppliesExternalDBEdits(t *testing.T) {
	previousDB := DB
	previousType := common.MainDatabaseType()
	common.OptionMapRWMutex.RLock()
	previousOptions := maps.Clone(common.OptionMap)
	common.OptionMapRWMutex.RUnlock()
	requestPolicyOptionMutex.Lock()
	previousLastSynced := maps.Clone(lastSyncedOptions)
	lastSyncedOptions = nil
	requestPolicyOptionMutex.Unlock()

	db, err := gorm.Open(sqlite.Open(t.TempDir()+"/option_sync.db?"+common.SQLiteConcurrencyParams), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&Option{}))

	DB = db
	common.SetMainDatabaseType(common.DatabaseTypeSQLite)
	common.OptionMapRWMutex.Lock()
	common.OptionMap = make(map[string]string)
	common.OptionMapRWMutex.Unlock()

	t.Cleanup(func() {
		requestPolicyOptionMutex.Lock()
		lastSyncedOptions = previousLastSynced
		requestPolicyOptionMutex.Unlock()
		common.OptionMapRWMutex.Lock()
		common.OptionMap = previousOptions
		common.OptionMapRWMutex.Unlock()
		DB = previousDB
		common.SetMainDatabaseType(previousType)
		_ = refreshRequestPolicySnapshot()
		require.NoError(t, sqlDB.Close())
	})

	require.NoError(t, db.Create(&Option{Key: "RetryTimes", Value: "3"}).Error)
	require.NoError(t, db.Create(&Option{Key: "SystemName", Value: "APIHub-Test"}).Error)

	// Initial forced sync applies all seeded rows.
	assert.Equal(t, 2, syncOptionsFromDatabase(true))
	assert.Equal(t, 3, common.RetryTimes())
	assert.Equal(t, "APIHub-Test", common.SystemName)

	// No DB change -> incremental sync returns 0 immediately.
	assert.Equal(t, 0, syncOptionsFromDatabase(false))

	// Direct SQL UPDATE (zero-restart governance edit) -> incremental sync applies only 1 row.
	require.NoError(t, db.Exec("UPDATE options SET value = ? WHERE key = ?", "5", "RetryTimes").Error)
	assert.Equal(t, 1, syncOptionsFromDatabase(false))
	assert.Equal(t, 5, common.RetryTimes())

	// Subsequent unchanged tick returns 0 again.
	assert.Equal(t, 0, syncOptionsFromDatabase(false))

	// Direct SQL DELETE of a request-policy option is also detected and refreshes the snapshot.
	require.NoError(t, db.Exec("DELETE FROM options WHERE key = ?", "RetryTimes").Error)
	assert.Equal(t, 1, syncOptionsFromDatabase(false))
}
