package antigravity

import (
	"github.com/dengyie/apihub/common"
)

// commonUnmarshal：包内薄封装，保持与 codex/oauth_key.go 相同的错误语义。
func commonUnmarshal(data []byte, v any) error {
	return common.Unmarshal(data, v)
}
