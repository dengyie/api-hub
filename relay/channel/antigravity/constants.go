package antigravity

// ModelList：agy consumer 账号可用的模型（抓包 fetchAvailableModels 响应中的
// 可用主体 + settings.json 实测值）。上游按模型名路由，名字不匹配会 404。
// 后续扩模型：用 agy 抓 fetchAvailableModels 的 208KB 响应对照增补。
var ModelList = []string{
	"gemini-4-hydrogen-high",
	"gemini-4-hydrogen-medium",
	"gemini-4-hydrogen-low",
	"gemini-3-pro-high",
	"gemini-3-pro-low",
	"claude-opus-4-6",
	"gpt-oss-120b-medium",
}

const ChannelName = "antigravity"

// 伪装身份常量归拢：agy 升级抓包后只改本文件。
//   cliVersion / clientChangelist —— UA "antigravity/cli/<ver> (…cl=<cl>…)"
//   streamAction / nonStreamAction —— 上游 :action 端点（抓包仅实测流式）
//   consumerProject —— 信封 project 字段与 service 侧 ProjectID 默认值同源
const (
	cliVersion       = "1.5.18"
	clientChangelist = "1030252320" // 真机抓包 UA cl=1030252320

	streamAction    = "v1internal:streamGenerateContent?alt=sse"
	nonStreamAction = "v1internal:generateContent"
)

// consumerProject：consumer OAuth 账号恒为 aicode-consumers（抓包）。
const consumerProject = "aicode-consumers"
