package helper

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	relaycommon "github.com/dengyie/apihub/relay/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildMixedClaudeSSEBody(n int, largePayload string) string {
	var b strings.Builder
	b.WriteString(": ping\n\n")
	for i := range n {
		fmt.Fprintf(&b, "event: content_block_delta\n")
		fmt.Fprintf(&b, "data: {\"type\":\"content_block_delta\",\"index\":%d,\"delta\":{\"type\":\"text_delta\",\"text\":\"tok_%d\"}}\n\n", i, i)
	}
	if largePayload != "" {
		fmt.Fprintf(&b, "data: {\"type\":\"large\",\"blob\":%q}\n\n", largePayload)
	}
	b.WriteString("[DONE]\n")
	return b.String()
}

func TestStreamScannerHandler_PooledScannerMixedAndOversizedLines(t *testing.T) {
	largeBlob := strings.Repeat("a", 120<<10)
	body := buildMixedClaudeSSEBody(12, largeBlob)

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			c, resp, info := setupStreamTest(t, strings.NewReader(body))
			var frames []string
			err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
				frames = append(frames, data)
			})
			require.NoError(t, err, "worker %d", worker)
			require.Len(t, frames, 13)
			assert.Contains(t, frames[0], `"tok_0"`)
			assert.Contains(t, frames[12], largeBlob)
			assert.Equal(t, relaycommon.StreamEndReasonDone, info.StreamStatus.EndReasonValue())
		}(g)
	}
	wg.Wait()
}

func BenchmarkStreamScannerHandler(b *testing.B) {
	body := buildMixedClaudeSSEBody(200, "")
	reader := strings.NewReader(body)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		reader.Reset(body)
		c, resp, info := setupStreamTest(b, reader)
		err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})
		if err != nil {
			b.Fatal(err)
		}
	}
}
