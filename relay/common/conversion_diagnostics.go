package common

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dengyie/apihub/logger"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/gin-gonic/gin"
)

const (
	maxConversionDiagnostics            = 32
	conversionDiagnosticWarnWindow      = 5 * time.Minute
	maxConversionDiagnosticThrottleKeys = 1024
)

type conversionDiagnosticKey struct {
	code     string
	path     string
	severity types.ConversionDiagnosticSeverity
	from     types.RelayFormat
	to       types.RelayFormat
}

type conversionDiagThrottleEntry struct {
	lastWarn   time.Time
	suppressed uint64
}

var (
	conversionDiagLogMu     sync.Mutex
	conversionDiagWarnState = make(map[conversionDiagnosticKey]*conversionDiagThrottleEntry)
	conversionDiagNow       = time.Now
)

func shouldLogConversionDiagnosticWarn(key conversionDiagnosticKey) (emit bool, suppressed uint64) {
	conversionDiagLogMu.Lock()
	defer conversionDiagLogMu.Unlock()

	now := conversionDiagNow()
	if entry, ok := conversionDiagWarnState[key]; ok {
		if now.Sub(entry.lastWarn) < conversionDiagnosticWarnWindow {
			entry.suppressed++
			return false, 0
		}
		suppressed = entry.suppressed
		entry.lastWarn = now
		entry.suppressed = 0
		return true, suppressed
	}

	if len(conversionDiagWarnState) >= maxConversionDiagnosticThrottleKeys {
		for k, e := range conversionDiagWarnState {
			if now.Sub(e.lastWarn) >= conversionDiagnosticWarnWindow {
				delete(conversionDiagWarnState, k)
			}
		}
		if len(conversionDiagWarnState) >= maxConversionDiagnosticThrottleKeys {
			return true, 0
		}
	}

	conversionDiagWarnState[key] = &conversionDiagThrottleEntry{lastWarn: now}
	return true, 0
}

func resetConversionDiagnosticWarnThrottleForTest() {
	conversionDiagLogMu.Lock()
	conversionDiagWarnState = make(map[conversionDiagnosticKey]*conversionDiagThrottleEntry)
	conversionDiagNow = time.Now
	conversionDiagLogMu.Unlock()
}

// RecordConversionDiagnostics retains conversion losses for the consume log
// and emits throttled request-correlated warnings per distinct diagnostic key
// (while emitting suppressed occurrences at debug level). The cap prevents
// malformed streams from growing request state without bound.
func (info *RelayInfo) RecordConversionDiagnostics(ctx context.Context, diagnostics []types.ConversionDiagnostic) {
	if info == nil || len(diagnostics) == 0 {
		return
	}
	if ginCtx, ok := ctx.(*gin.Context); ok && ginCtx == nil {
		ctx = nil
	}
	if info.conversionDiagnosticKeys == nil {
		info.conversionDiagnosticKeys = make(map[conversionDiagnosticKey]struct{})
	}
	for _, diagnostic := range diagnostics {
		key := conversionDiagnosticKey{
			code:     diagnostic.Code,
			path:     diagnostic.Path,
			severity: diagnostic.Severity,
			from:     diagnostic.From,
			to:       diagnostic.To,
		}
		if _, exists := info.conversionDiagnosticKeys[key]; exists {
			continue
		}
		if len(info.conversionDiagnostics) >= maxConversionDiagnostics {
			if !info.conversionDiagnosticsTruncated {
				info.conversionDiagnosticsTruncated = true
				logger.LogWarn(ctx, fmt.Sprintf("conversion diagnostics truncated after %d distinct entries", maxConversionDiagnostics))
			}
			continue
		}
		info.conversionDiagnosticKeys[key] = struct{}{}
		info.conversionDiagnostics = append(info.conversionDiagnostics, diagnostic)
		msg := fmt.Sprintf(
			"conversion diagnostic: code=%q severity=%q from=%q to=%q path=%q message=%q",
			diagnostic.Code, diagnostic.Severity, diagnostic.From, diagnostic.To, diagnostic.Path, diagnostic.Message,
		)
		if emit, suppressed := shouldLogConversionDiagnosticWarn(key); emit {
			if suppressed > 0 {
				msg = fmt.Sprintf("%s suppressed=%d", msg, suppressed)
			}
			logger.LogWarn(ctx, msg)
		} else {
			logger.LogDebug(ctx, "%s", msg)
		}
	}
}

func (info *RelayInfo) ConversionDiagnostics() []types.ConversionDiagnostic {
	if info == nil || len(info.conversionDiagnostics) == 0 {
		return nil
	}
	return append([]types.ConversionDiagnostic(nil), info.conversionDiagnostics...)
}

func (info *RelayInfo) ConversionDiagnosticsTruncated() bool {
	return info != nil && info.conversionDiagnosticsTruncated
}
