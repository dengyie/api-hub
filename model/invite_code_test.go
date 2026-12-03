package model

import (
	"sync"
	"testing"

	"github.com/dengyie/apihub/common"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func resetInviteCodes(t *testing.T) {
	t.Helper()
	previousDB := DB
	previousType := common.MainDatabaseType()
	db, err := gorm.Open(sqlite.Open(t.TempDir()+"/invite_codes.db"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&InviteCode{}))
	DB = db
	common.SetMainDatabaseType(common.DatabaseTypeSQLite)
	t.Cleanup(func() {
		DB = previousDB
		common.SetMainDatabaseType(previousType)
	})
}

func TestInviteCodeReserveIsAtomicUnderConcurrency(t *testing.T) {
	resetInviteCodes(t)

	ic := InviteCode{Code: "ONETIMECODE0000000000001", Status: InviteCodeStatusUnused}
	require.NoError(t, DB.Create(&ic).Error)

	const n = 16
	results := make(chan string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := ReserveInviteCode(ic.Code)
			if err != nil {
				results <- ""
				return
			}
			results <- tok
		}()
	}
	wg.Wait()
	close(results)

	winners := 0
	for tok := range results {
		if tok != "" {
			winners++
		}
	}
	assert.Equal(t, 1, winners, "exactly one concurrent caller must reserve the code")

	var stored InviteCode
	require.NoError(t, DB.First(&stored, "code = ?", ic.Code).Error)
	assert.Equal(t, InviteCodeStatusReserved, stored.Status)
}

func TestInviteCodeReserveReleaseConfirm(t *testing.T) {
	resetInviteCodes(t)

	codes, err := CreateInviteCodes(1, "test batch")
	require.NoError(t, err)
	require.Len(t, codes, 1)
	code := codes[0]
	assert.Len(t, code, 24, "codes must be long")

	tok, err := ReserveInviteCode(code)
	require.NoError(t, err)
	require.NotEmpty(t, tok)

	_, err = ReserveInviteCode(code)
	assert.ErrorIs(t, err, ErrInviteCodeInvalid, "reserved code cannot be reserved twice")

	ReleaseInviteCode(code, tok)
	tok2, err := ReserveInviteCode(code)
	require.NoError(t, err, "released code can be reserved again")
	assert.NotEqual(t, tok, tok2, "new reservation gets a fresh token")

	ConfirmInviteCode(code, tok2, 42)

	var stored InviteCode
	require.NoError(t, DB.First(&stored, "code = ?", code).Error)
	assert.Equal(t, InviteCodeStatusUsed, stored.Status)
	assert.Equal(t, 42, stored.UsedUserId)
	_, err = ReserveInviteCode(code)
	assert.ErrorIs(t, err, ErrInviteCodeInvalid, "used code is rejected")
}

func TestInviteCodesEnabledAndDisable(t *testing.T) {
	resetInviteCodes(t)
	assert.False(t, InviteCodesEnabled())

	codes, err := CreateInviteCodes(2, "batch")
	require.NoError(t, err)
	require.Len(t, codes, 2)
	assert.True(t, InviteCodesEnabled())

	tok, err := ReserveInviteCode(codes[0])
	require.NoError(t, err)
	ConfirmInviteCode(codes[0], tok, 1)

	var first InviteCode
	require.NoError(t, DB.First(&first, "code = ?", codes[0]).Error)
	require.NoError(t, DisableInviteCode(first.Id))
	_, err = ReserveInviteCode(codes[0])
	assert.ErrorIs(t, err, ErrInviteCodeInvalid)
	_, err = ReserveInviteCode(codes[1])
	assert.NoError(t, err, "other code remains usable")
}
