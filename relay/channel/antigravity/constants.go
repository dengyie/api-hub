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
