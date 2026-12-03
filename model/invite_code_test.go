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

	require.NoError(t, ConfirmInviteCode(code, tok2, 42))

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
	require.NoError(t, ConfirmInviteCode(codes[0], tok, 1))

	// Used codes are inherently non-reservable; disabling them is now rejected.
	_, err = ReserveInviteCode(codes[0])
	assert.ErrorIs(t, err, ErrInviteCodeInvalid)
	var first InviteCode
	require.NoError(t, DB.First(&first, "code = ?", codes[0]).Error)
	require.Error(t, DisableInviteCode(first.Id), "used codes are immutable")

	// The still-unused code can be disabled and then cannot be reserved.
	var second InviteCode
	require.NoError(t, DB.First(&second, "code = ?", codes[1]).Error)
	require.NoError(t, DisableInviteCode(second.Id))
	_, err = ReserveInviteCode(codes[1])
	assert.ErrorIs(t, err, ErrInviteCodeInvalid, "disabled code cannot be reserved")
}

func TestConfirmInviteCodeRejectsStaleToken(t *testing.T) {
	resetInviteCodes(t)

	codes, err := CreateInviteCodes(1, "confirm-guard")
	require.NoError(t, err)
	code := codes[0]

	tok, err := ReserveInviteCode(code)
	require.NoError(t, err)

	// Confirm with a stale token must fail and leave the code reserved.
	require.ErrorIs(t, ConfirmInviteCode(code, "stale-token", 7), ErrInviteCodeInvalid)
	var mid InviteCode
	require.NoError(t, DB.First(&mid, "code = ?", code).Error)
	assert.Equal(t, InviteCodeStatusReserved, mid.Status, "stale confirm must not consume the code")

	require.NoError(t, ConfirmInviteCode(code, tok, 7))
	// Double confirm must fail.
	require.ErrorIs(t, ConfirmInviteCode(code, tok, 7), ErrInviteCodeInvalid)
	var end InviteCode
	require.NoError(t, DB.First(&end, "code = ?", code).Error)
	assert.Equal(t, InviteCodeStatusUsed, end.Status)
	assert.Equal(t, 7, end.UsedUserId)
}

func TestDisableInviteCodeOnlyDisablesUnused(t *testing.T) {
	resetInviteCodes(t)

	codes, err := CreateInviteCodes(3, "disable-guard")
	require.NoError(t, err)

	// Reserved code cannot be disabled (would race with a pending registration).
	tok, err := ReserveInviteCode(codes[0])
	require.NoError(t, err)
	var reserved InviteCode
	require.NoError(t, DB.First(&reserved, "code = ?", codes[0]).Error)
	require.Error(t, DisableInviteCode(reserved.Id))
	require.NoError(t, DB.First(&reserved, "code = ?", codes[0]).Error)
	assert.Equal(t, InviteCodeStatusReserved, reserved.Status, "reserved code status must be immutable")

	// Used code cannot be disabled (would destroy audit trail).
	ReleaseInviteCode(codes[0], tok)
	tok2, err := ReserveInviteCode(codes[1])
	require.NoError(t, err)
	require.NoError(t, ConfirmInviteCode(codes[1], tok2, 42))
	var used InviteCode
	require.NoError(t, DB.First(&used, "code = ?", codes[1]).Error)
	require.Error(t, DisableInviteCode(used.Id))
	require.NoError(t, DB.First(&used, "code = ?", codes[1]).Error)
	assert.Equal(t, InviteCodeStatusUsed, used.Status, "used code status must be immutable")
	assert.Equal(t, 42, used.UsedUserId, "audit trail must survive a disable attempt")

	// An unused code can still be disabled.
	var unused InviteCode
	require.NoError(t, DB.First(&unused, "code = ?", codes[2]).Error)
	require.NoError(t, DisableInviteCode(unused.Id))
	require.NoError(t, DB.First(&unused, "code = ?", codes[2]).Error)
	assert.Equal(t, InviteCodeStatusDisabled, unused.Status)
}
