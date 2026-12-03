package model

import (
	"errors"
	"strings"

	"github.com/dengyie/apihub/common"

	"gorm.io/gorm"
)

// One-time invite codes. Unlike users.aff_code (permanent, 4 chars, reusable),
// these are long, single-use codes used to cap how many people may register.
// A non-empty invite_codes table means public registration is gated by them.

const (
	InviteCodeStatusDisabled = 0
	InviteCodeStatusUnused   = 1
	InviteCodeStatusReserved = 2
	InviteCodeStatusUsed     = 3
)

var (
	ErrInviteCodeRequired = errors.New("invitation code required")
	ErrInviteCodeInvalid  = errors.New("invitation code invalid or already used")
)

type InviteCode struct {
	Id            int    `json:"id"`
	Code          string `json:"code" gorm:"type:varchar(64);uniqueIndex;not null"`
	Status        int    `json:"status" gorm:"default:1;index"`
	Note          string `json:"note" gorm:"type:varchar(255)"`
	CreatedTime   int64  `json:"created_time" gorm:"bigint"`
	ReservedToken string `json:"-" gorm:"type:varchar(64);default:''"`
	UsedTime      int64  `json:"used_time" gorm:"bigint;default:0"`
	UsedUserId    int    `json:"used_user_id" gorm:"default:0"`
}

// ReserveInviteCode atomically reserves an unused code.
// Exactly one concurrent caller can win because the UPDATE is conditional on
// status=unused. The returned token must be echoed back to Release/Confirm.
func ReserveInviteCode(code string) (token string, err error) {
	code = strings.TrimSpace(code)
	if code == "" {
		return "", ErrInviteCodeRequired
	}
	var ic InviteCode
	if err = DB.First(&ic, "code = ?", code).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "", ErrInviteCodeInvalid
		}
		return "", err
	}
	if ic.Status != InviteCodeStatusUnused {
		return "", ErrInviteCodeInvalid
	}
	token = common.GetRandomString(32)
	result := DB.Model(&InviteCode{}).
		Where("code = ? AND status = ? AND reserved_token = ''", code, InviteCodeStatusUnused).
		Updates(map[string]any{"status": InviteCodeStatusReserved, "reserved_token": token})
	if result.Error != nil {
		return "", result.Error
	}
	if result.RowsAffected != 1 {
		return "", ErrInviteCodeInvalid
	}
	return token, nil
}

// ReleaseInviteCode returns a reserved code to the unused pool (registration failed).
func ReleaseInviteCode(code string, token string) {
	if code == "" || token == "" {
		return
	}
	DB.Model(&InviteCode{}).
		Where("code = ? AND status = ? AND reserved_token = ?", code, InviteCodeStatusReserved, token).
		Updates(map[string]any{"status": InviteCodeStatusUnused, "reserved_token": ""})
}

// ConfirmInviteCode permanently consumes a reserved code (registration succeeded).
// Returns an error if the code was not in reserved state or the write failed, so
// the caller can fall back to releasing the code instead of leaking a slot.
func ConfirmInviteCode(code string, token string, userID int) error {
	if code == "" || token == "" {
		return ErrInviteCodeInvalid
	}
	result := DB.Model(&InviteCode{}).
		Where("code = ? AND status = ? AND reserved_token = ?", code, InviteCodeStatusReserved, token).
		Updates(map[string]any{
			"status":         InviteCodeStatusUsed,
			"used_time":      common.GetTimestamp(),
			"used_user_id":   userID,
			"reserved_token": "",
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrInviteCodeInvalid
	}
	return nil
}

// InviteCodesEnabled reports whether any invite code exists. Once the admin
// generates codes, public registration is gated by them.
func InviteCodesEnabled() bool {
	var count int64
	if err := DB.Model(&InviteCode{}).Count(&count).Error; err != nil {
		return false
	}
	return count > 0
}

// CreateInviteCodes generates count long single-use codes. Cap at 1000 per call.
func CreateInviteCodes(count int, note string) ([]string, error) {
	if count <= 0 || count > 1000 {
		return nil, errors.New("count must be between 1 and 1000")
	}
	codes := make([]string, 0, count)
	seen := make(map[string]bool, count)
	err := DB.Transaction(func(tx *gorm.DB) error {
		for len(codes) < count {
			code := common.GetRandomString(24)
			if seen[code] {
				continue
			}
			seen[code] = true
			ic := InviteCode{
				Code:        code,
				Status:      InviteCodeStatusUnused,
				Note:        note,
				CreatedTime: common.GetTimestamp(),
			}
			if err := tx.Create(&ic).Error; err != nil {
				return err
			}
			codes = append(codes, code)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return codes, nil
}

func GetAllInviteCodes() ([]*InviteCode, error) {
	var codes []*InviteCode
	err := DB.Order("id desc").Find(&codes).Error
	return codes, err
}

// DisableInviteCode revokes an UNUSED code. Reserved/used codes are immutable:
// disabling them would either race with a pending registration or destroy the
// used_user_id audit trail. Disabling an already-disabled code is a no-op.
func DisableInviteCode(id int) error {
	result := DB.Model(&InviteCode{}).
		Where("id = ? AND status = ?", id, InviteCodeStatusUnused).
		Updates(map[string]any{"status": InviteCodeStatusDisabled})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		// Distinguish "not found" from "not unused" for the admin caller.
		var ic InviteCode
		if err := DB.First(&ic, "id = ?", id).Error; err != nil {
			return err
		}
		return errors.New("only unused invite codes can be disabled")
	}
	return nil
}
