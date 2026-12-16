package common

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func captureWarnWriter(t *testing.T) *syncBuffer {
	t.Helper()
	sb := &syncBuffer{}
	common.LogWriterMu.Lock()
	origErrWriter := gin.DefaultErrorWriter
	gin.DefaultErrorWriter = sb
	common.LogWriterMu.Unlock()
	t.Cleanup(func() {
		common.LogWriterMu.Lock()
		gin.DefaultErrorWriter = origErrWriter
		common.LogWriterMu.Unlock()
	})
	return sb
}

func TestRecordConversionDiagnosticsWarnThrottle(t *testing.T) {
	resetConversionDiagnosticWarnThrottleForTest()
	t.Cleanup(resetConversionDiagnosticWarnThrottleForTest)

	buf := captureWarnWriter(t)
	now := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	conversionDiagLogMu.Lock()
	conversionDiagNow = func() time.Time { return now }
	conversionDiagLogMu.Unlock()

	diag := []types.ConversionDiagnostic{{
		Code:     "explicit_fields_conflict",
		Path:     "reasoning",
		Message:  `model "glm-5.3-flash": reasoning efforts "high" and "max" differ; keeping "high"`,
		Severity: types.ConversionDiagnosticWarning,
		From:     types.RelayFormatOpenAI,
		To:       "",
	}}

	// Repeated requests within 5m retain full diagnostics on each RelayInfo,
	// emit only 1 [WARN], and record suppressed count after window elapses.
	for i := 0; i < 4; i++ {
		info := &RelayInfo{}
		info.RecordConversionDiagnostics(context.Background(), diag)
		require.Len(t, info.ConversionDiagnostics(), 1)
	}
	assert.Equal(t, 1, strings.Count(buf.String(), "[WARN]"))

	// Advance clock by 4m59s: still throttled
	conversionDiagLogMu.Lock()
	now = now.Add(4*time.Minute + 59*time.Second)
	conversionDiagLogMu.Unlock()
	info2 := &RelayInfo{}
	info2.RecordConversionDiagnostics(context.Background(), diag)
	require.Len(t, info2.ConversionDiagnostics(), 1)
	assert.Equal(t, 1, strings.Count(buf.String(), "[WARN]"))

	// Different diagnostic key is throttled independently
	otherDiag := []types.ConversionDiagnostic{{
		Code:     "unsupported_search_limit",
		Path:     "web_search",
		Message:  "ignored max_uses",
		Severity: types.ConversionDiagnosticWarning,
		From:     types.RelayFormatClaude,
		To:       types.RelayFormatOpenAI,
	}}
	infoOther := &RelayInfo{}
	infoOther.RecordConversionDiagnostics(context.Background(), otherDiag)
	assert.Equal(t, 2, strings.Count(buf.String(), "[WARN]"))

	// Advance past 5m window: re-emits with suppressed=4
	conversionDiagLogMu.Lock()
	now = now.Add(2 * time.Second)
	conversionDiagLogMu.Unlock()
	info3 := &RelayInfo{}
	info3.RecordConversionDiagnostics(context.Background(), diag)
	assert.Equal(t, 3, strings.Count(buf.String(), "[WARN]"))
	assert.Contains(t, buf.String(), "suppressed=4")
}

func TestRecordConversionDiagnosticsWarnThrottleConcurrent(t *testing.T) {
	resetConversionDiagnosticWarnThrottleForTest()
	t.Cleanup(resetConversionDiagnosticWarnThrottleForTest)

	_ = captureWarnWriter(t)
	diag := []types.ConversionDiagnostic{{
		Code:     "explicit_fields_conflict",
		Path:     "reasoning",
		Message:  "concurrent test",
		Severity: types.ConversionDiagnosticWarning,
		From:     types.RelayFormatOpenAI,
		To:       "",
	}}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				info := &RelayInfo{}
				info.RecordConversionDiagnostics(context.Background(), diag)
				assert.Len(t, info.ConversionDiagnostics(), 1)
			}
		}()
	}
	wg.Wait()
}
