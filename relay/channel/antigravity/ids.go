package antigravity

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// newID：UUIDv4 形状的随机串（信封 requestId / cascade_id 用，大小写与真机一致全小写）。
// consumerProject 常量在 constants.go（与伪装身份常量同源）。
func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func timeNowUnixMilli() int64 {
	return time.Now().UnixMilli()
}
