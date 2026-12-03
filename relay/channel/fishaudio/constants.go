package fishaudio

import "strings"

// Fish Audio OpenAPI v1: https://docs.fish.audio/api-reference/endpoint/openapi-v1/text-to-speech
//
// The model is selected with the HTTP header `model`, not a JSON body field.
// Omitting it (or sending an unrecognised value) silently falls back to the
// *paid* s3-pro on the upstream side, which spends the account's one-off
// trial credit. Everything in this package is built around never letting that
// happen.

const ChannelName = "fishaudio"

const DefaultBaseURL = "https://api.fish.audio"

// DefaultFreeModel is the zero-credit model recommended by the official docs.
const DefaultFreeModel = "s3-pro-free"

// PublicModel is the only model name exposed to API clients. It is a stable
// alias of the zero-credit upstream model so callers never see the internal
// "*-free" naming, and so the channel can follow a newer free model later
// without breaking clients.
const PublicModel = "s3-pro"

// ModelList only exposes the public alias. Paid models (s1, s2-pro, s2.1-pro,
// drama-3, s3-pro) intentionally stay out: they consume the one-off trial
// credit and return 402 once it is gone.
var ModelList = []string{PublicModel}

var freeModels = map[string]bool{
	"s3-pro-free":   true,
	"s2.1-pro-free": true,
}

// ResolveModel pins every request to a zero-credit model.
//
// A request for an unknown or empty model must never reach the upstream
// default, so it degrades to DefaultFreeModel instead of failing or billing.
// PublicModel resolves to DefaultFreeModel as well.
func ResolveModel(name string) string {
	name = strings.TrimSpace(name)
	if freeModels[name] {
		return name
	}
	return DefaultFreeModel
}

func isFreeModel(name string) bool {
	return freeModels[strings.TrimSpace(name)]
}
