package helper

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/loadbalancer"
	relaycommon "github.com/dengyie/apihub/relay/common"
	relayconstant "github.com/dengyie/apihub/relay/constant"
	"github.com/dengyie/apihub/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	gin.SetMode(gin.TestMode)
	if constant.StreamingTimeout == 0 {
		constant.StreamingTimeout = 30
	}
}

func setupStreamTest(t testing.TB, body io.Reader) (*gin.Context, *http.Response, *relaycommon.RelayInfo) {
	t.Helper()

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	resp := &http.Response{
		Body: io.NopCloser(body),
	}

	info := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{},
	}

	return c, resp, info
}

func buildSSEBody(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "data: {\"id\":%d,\"choices\":[{\"delta\":{\"content\":\"token_%d\"}}]}\n", i, i)
	}
	b.WriteString("data: [DONE]\n")
	return b.String()
}

// ---------- Basic correctness ----------

func TestStreamScannerHandler_NilInputs(t *testing.T) {
	t.Parallel()

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)

	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{}}

	StreamScannerHandler(c, nil, info, func(data string, sr *StreamResult) {})
	StreamScannerHandler(c, &http.Response{Body: io.NopCloser(strings.NewReader(""))}, info, nil)
}

func TestNewStreamScanner_AllowsLargeStreamLine(t *testing.T) {
	oldBufferMB := constant.StreamScannerMaxBufferMB
	constant.StreamScannerMaxBufferMB = 1
	t.Cleanup(func() {
		constant.StreamScannerMaxBufferMB = oldBufferMB
	})

	payload := strings.Repeat("x", 128<<10)
	scanner := NewStreamScanner(strings.NewReader("data: " + payload + "\n"))
	scanner.Split(bufio.ScanLines)

	require.True(t, scanner.Scan())
	assert.Equal(t, "data: "+payload, scanner.Text())
	require.NoError(t, scanner.Err())
}

func TestStreamScannerHandler_EmptyBody(t *testing.T) {
	t.Parallel()

	c, resp, info := setupStreamTest(t, strings.NewReader(""))

	var called atomic.Bool
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		called.Store(true)
	})

	assert.False(t, called.Load(), "handler should not be called for empty body")
}

func TestStreamScannerHandler_1000Chunks(t *testing.T) {
	t.Parallel()

	const numChunks = 1000
	body := buildSSEBody(numChunks)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		count.Add(1)
	})

	assert.Equal(t, int64(numChunks), count.Load())
	assert.Equal(t, numChunks, info.ReceivedResponseCount)
}

func TestStreamScannerHandler_OrderPreserved(t *testing.T) {
	t.Parallel()

	const numChunks = 500
	body := buildSSEBody(numChunks)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	received := make([]string, 0, numChunks)

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		received = append(received, data)
		mu.Unlock()
	})

	require.Equal(t, numChunks, len(received))
	for i := range numChunks {
		expected := fmt.Sprintf("{\"id\":%d,\"choices\":[{\"delta\":{\"content\":\"token_%d\"}}]}", i, i)
		assert.Equal(t, expected, received[i], "chunk %d out of order", i)
	}
}

func TestStreamScannerHandler_DoneStopsScanner(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(50) + "data: should_not_appear\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		count.Add(1)
	})

	assert.Equal(t, int64(50), count.Load(), "data after [DONE] must not be processed")
}

func TestStreamScannerHandler_StopStopsStream(t *testing.T) {
	t.Parallel()

	const numChunks = 200
	body := buildSSEBody(numChunks)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	const stopAt int64 = 50
	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		n := count.Add(1)
		if n >= stopAt {
			sr.Stop(fmt.Errorf("fatal at %d", n))
		}
	})

	assert.Equal(t, stopAt, count.Load())
	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonHandlerStop, info.StreamStatus.EndReason)
}

func TestStreamScannerHandler_SkipsNonDataLines(t *testing.T) {
	t.Parallel()

	var b strings.Builder
	b.WriteString(": comment line\n")
	b.WriteString("event: message\n")
	b.WriteString("id: 12345\n")
	b.WriteString("retry: 5000\n")
	for i := range 100 {
		fmt.Fprintf(&b, "data: payload_%d\n", i)
		b.WriteString(": interleaved comment\n")
	}
	b.WriteString("data: [DONE]\n")

	c, resp, info := setupStreamTest(t, strings.NewReader(b.String()))

	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		count.Add(1)
	})

	assert.Equal(t, int64(100), count.Load())
}

func TestStreamScannerHandler_DataWithExtraSpaces(t *testing.T) {
	t.Parallel()

	body := "data:   {\"trimmed\":true}  \ndata: [DONE]\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var got string
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		got = data
	})

	assert.Equal(t, "{\"trimmed\":true}", got)
}

// TestStreamScannerHandler_ClientCancelAbortsUpstreamAndReturns pins the
// disconnect contract: when the client goes away, the handler must return
// promptly (all goroutines joined, so the gin.Context can never leak into a
// pooled reuse), the upstream body must be closed to stop token generation,
// and no data received after the disconnect may be processed or written.
func TestStreamScannerHandler_ClientCancelAbortsUpstreamAndReturns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pr, pw := io.Pipe()
	t.Cleanup(func() {
		_ = pr.Close()
		_ = pw.Close()
	})

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)

	resp := &http.Response{Body: pr}
	info := &relaycommon.RelayInfo{
		DisablePing: true,
		ChannelMeta: &relaycommon.ChannelMeta{},
	}

	var count atomic.Int64
	firstHandled := make(chan struct{})
	done := make(chan struct{})
	go func() {
		StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			count.Add(1)
			_ = StringData(c, data)
			if data == "first" {
				close(firstHandled)
			}
		})
		close(done)
	}()

	_, err := fmt.Fprint(pw, "data: first\n")
	require.NoError(t, err)

	select {
	case <-firstHandled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first chunk")
	}

	cancel()

	// The handler must return without any further upstream input: cleanup
	// closes resp.Body, which unblocks the scanner goroutine.
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not return after client disconnect")
	}

	// Upstream read side must be closed so the provider stops generating
	// (and billing) for a request nobody is listening to.
	_, err = fmt.Fprint(pw, "data: second\n")
	require.ErrorIs(t, err, io.ErrClosedPipe, "upstream body should be closed after client disconnect")

	assert.Equal(t, int64(1), count.Load(), "no chunk after disconnect should be processed")
	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonClientGone, info.StreamStatus.EndReason)

	body := recorder.Body.String()
	assert.Contains(t, body, "first")
	assert.NotContains(t, body, "second")
}

// ---------- Ping tests ----------

func TestStreamScannerHandler_PingSentDuringSlowUpstream(t *testing.T) {
	setting := operation_setting.GetGeneralSetting()
	oldEnabled := setting.PingIntervalEnabled
	oldSeconds := setting.PingIntervalSeconds
	setting.PingIntervalEnabled = true
	setting.PingIntervalSeconds = 1
	t.Cleanup(func() {
		setting.PingIntervalEnabled = oldEnabled
		setting.PingIntervalSeconds = oldSeconds
	})

	pr, pw := io.Pipe()
	go func() {
		defer pw.Close()
		for i := range 4 {
			fmt.Fprintf(pw, "data: chunk_%d\n", i)
			time.Sleep(400 * time.Millisecond)
		}
		fmt.Fprint(pw, "data: [DONE]\n")
	}()

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	resp := &http.Response{Body: pr}
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{}}

	var count atomic.Int64
	done := make(chan struct{})
	go func() {
		StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			count.Add(1)
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	assert.Equal(t, int64(4), count.Load())

	body := recorder.Body.String()
	pingCount := strings.Count(body, ": PING")
	assert.GreaterOrEqual(t, pingCount, 1,
		"expected at least 1 ping during slow stream with 1s interval; got %d", pingCount)
}

func TestStreamScannerHandler_PingDisabledByRelayInfo(t *testing.T) {
	setting := operation_setting.GetGeneralSetting()
	oldEnabled := setting.PingIntervalEnabled
	oldSeconds := setting.PingIntervalSeconds
	setting.PingIntervalEnabled = true
	setting.PingIntervalSeconds = 1
	t.Cleanup(func() {
		setting.PingIntervalEnabled = oldEnabled
		setting.PingIntervalSeconds = oldSeconds
	})

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	resp := &http.Response{Body: io.NopCloser(strings.NewReader(buildSSEBody(5)))}
	info := &relaycommon.RelayInfo{
		DisablePing: true,
		ChannelMeta: &relaycommon.ChannelMeta{},
	}

	var count atomic.Int64
	done := make(chan struct{})
	go func() {
		StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			count.Add(1)
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}

	assert.Equal(t, int64(5), count.Load())

	body := recorder.Body.String()
	pingCount := strings.Count(body, ": PING")
	assert.Equal(t, 0, pingCount, "pings should be disabled when DisablePing=true")
}

// ---------- StreamStatus integration ----------

func TestStreamScannerHandler_StreamStatus_DoneReason(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(10)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonDone, info.StreamStatus.EndReason)
	assert.Nil(t, info.StreamStatus.EndError)
	assert.True(t, info.StreamStatus.IsNormalEnd())
	assert.False(t, info.StreamStatus.HasErrors())
}

func TestStreamScannerHandler_StreamStatus_EOFWithoutDone(t *testing.T) {
	t.Parallel()

	var b strings.Builder
	for i := range 5 {
		fmt.Fprintf(&b, "data: {\"id\":%d}\n", i)
	}
	c, resp, info := setupStreamTest(t, strings.NewReader(b.String()))

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonEOF, info.StreamStatus.EndReason)
	assert.True(t, info.StreamStatus.IsNormalEnd())
}

func TestStreamScannerHandler_StreamStatus_EOFWithoutDone_RequiresTerminal(t *testing.T) {
	t.Parallel()

	var b strings.Builder
	for i := range 5 {
		fmt.Fprintf(&b, "data: {\"choices\":[{\"delta\":{\"content\":\"token %d\"}}]}\n\n", i)
	}
	c, resp, info := setupStreamTest(t, strings.NewReader(b.String()))
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	require.Error(t, err, "当协议要求终止帧而上游无 [DONE] 即 EOF 时，应返回流中断错误")
	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonEOF, info.StreamStatus.EndReason)
	assert.False(t, info.StreamStatus.IsNormalEnd())
	assert.True(t, info.StreamStatus.IsUpstreamStreamFault())
}

func TestStreamScannerHandler_StreamStatus_HandlerStop(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(100)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		n := count.Add(1)
		if n >= 10 {
			sr.Stop(fmt.Errorf("stop at 10"))
		}
	})

	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonHandlerStop, info.StreamStatus.EndReason)
	assert.True(t, info.StreamStatus.HasErrors())
}

func TestStreamScannerHandler_StreamStatus_HandlerDone(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(20)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		n := count.Add(1)
		if n >= 5 {
			sr.Done()
		}
	})

	assert.Equal(t, int64(5), count.Load())
	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonDone, info.StreamStatus.EndReason)
	assert.False(t, info.StreamStatus.HasErrors())
}

func TestStreamScannerHandler_StreamStatus_Timeout(t *testing.T) {
	// Not parallel: modifies global constant.StreamingTimeout
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 1
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })

	pr, pw := io.Pipe()
	go func() {
		fmt.Fprint(pw, "data: {\"id\":1}\n")
		time.Sleep(2 * time.Second)
		pw.Close()
	}()

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	resp := &http.Response{Body: pr}
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{}}

	done := make(chan struct{})
	go func() {
		StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream timeout")
	}

	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonTimeout, info.StreamStatus.EndReason)
	assert.False(t, info.StreamStatus.IsNormalEnd())
}

func TestStreamScannerHandler_StreamStatus_SoftErrors(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(10)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		sr.Error(fmt.Errorf("soft error for chunk"))
	})

	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonDone, info.StreamStatus.EndReason)
	assert.True(t, info.StreamStatus.HasErrors())
	assert.Equal(t, 10, info.StreamStatus.TotalErrorCount())
}

func TestStreamScannerHandler_StreamStatus_MultipleErrorsPerChunk(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(5)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		sr.Error(fmt.Errorf("error A"))
		sr.Error(fmt.Errorf("error B"))
	})

	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonDone, info.StreamStatus.EndReason)
	assert.Equal(t, 10, info.StreamStatus.TotalErrorCount())
}

func TestStreamScannerHandler_StreamStatus_ErrorThenStop(t *testing.T) {
	t.Parallel()

	// Use a large body without [DONE] to avoid race between scanner's [DONE]
	// and handler's Stop on the sync.Once EndReason.
	var b strings.Builder
	for i := range 100 {
		fmt.Fprintf(&b, "data: {\"id\":%d}\n", i)
	}
	c, resp, info := setupStreamTest(t, strings.NewReader(b.String()))

	var count atomic.Int64
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		count.Add(1)
		sr.Error(fmt.Errorf("soft error"))
		sr.Stop(fmt.Errorf("fatal"))
	})

	assert.Equal(t, int64(1), count.Load())
	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonHandlerStop, info.StreamStatus.EndReason)
	assert.Equal(t, 2, info.StreamStatus.TotalErrorCount())
}

func TestStreamScannerHandler_StreamStatus_InitializedIfNil(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(1)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	assert.Nil(t, info.StreamStatus)

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	assert.NotNil(t, info.StreamStatus)
}

func TestStreamScannerHandler_StreamStatus_ReplacesPreInitialized(t *testing.T) {
	t.Parallel()

	body := buildSSEBody(5)
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RecordError("pre-existing error")

	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	assert.Equal(t, relaycommon.StreamEndReasonDone, info.StreamStatus.EndReason)
	assert.Equal(t, 0, info.StreamStatus.TotalErrorCount())
}

func TestNewStreamScannerCallerLimit(t *testing.T) {
	// The smaller buffer must actually constrain a line; a preallocated 64 KiB
	// buffer would otherwise bypass this caller's 1 KiB limit in bufio.Scanner.
	scanner := NewStreamScanner(strings.NewReader(strings.Repeat("x", 2048)+"\n"), 1024)
	assert.False(t, scanner.Scan())
	require.Error(t, scanner.Err())
	scanner = NewStreamScanner(strings.NewReader("data: ok\n"), 1024)
	require.True(t, scanner.Scan())
	assert.Equal(t, "data: ok", scanner.Text())
	require.NoError(t, scanner.Err())
}

type mockErrorReader struct {
	data []byte
	err  error
}

func (r *mockErrorReader) Read(p []byte) (n int, err error) {
	if len(r.data) > 0 {
		n = copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

func TestStreamScannerHandler_StreamBroken_PreFirstByte(t *testing.T) {
	reader := &mockErrorReader{
		data: nil,
		err:  fmt.Errorf("stream error: stream ID 1; INTERNAL_ERROR; received from peer"),
	}
	c, resp, info := setupStreamTest(t, reader)

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	require.Error(t, err)
	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.True(t, info.StreamStatus.HasErrors())
	assert.Equal(t, relaycommon.StreamEndReasonScannerErr, info.StreamStatus.EndReason)
}

func TestStreamScannerHandler_StreamBroken_MidStream(t *testing.T) {
	reader := &mockErrorReader{
		data: []byte("data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\\n\\n"),
		err:  fmt.Errorf("stream error: stream ID 1; INTERNAL_ERROR; received from peer"),
	}
	c, resp, info := setupStreamTest(t, reader)

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		info.ReceivedContentBytes += 150
		info.ReceivedResponseCount++
	})

	require.Error(t, err)
	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.True(t, info.StreamStatus.HasErrors())
	assert.Equal(t, relaycommon.StreamEndReasonScannerErr, info.StreamStatus.EndReason)
}

// A stream whose only frame is shorter than any plausible byte threshold still
// carries model output. The scanner measures SSE envelope size, not content, so
// a length heuristic reports it as an empty stream, the client gets a 502, and
// the whole cross-channel retry budget is burned on a healthy channel.
func TestStreamScannerHandler_ShortValidStreamIsNotEmpty(t *testing.T) {
	t.Parallel()

	// 60 bytes of payload — a well-formed one-word Gemini answer.
	frame := `data: {"candidates":[{"content":{"role":"model","parts":[{"text":"Hi"}]}}]}`
	body := frame + "\n" + "data: [DONE]\n"
	require.Less(t, len(frame)-len("data: "), 100, "precondition: the frame must sit below any length heuristic")

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		got = append(got, data)
	})

	require.NoError(t, err, "a short but valid stream must not be reported as empty")
	require.Len(t, got, 1)
	assert.Equal(t, info.ReceivedResponseCount, 1)
}

// The zero-frame case is the one the empty-stream retry exists for: the upstream
// ended cleanly without ever emitting a data frame.
func TestStreamScannerHandler_ZeroFrameStreamIsEmpty(t *testing.T) {
	t.Parallel()

	c, resp, info := setupStreamTest(t, strings.NewReader("data: [DONE]\n"))

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	assert.Equal(t, 0, info.ReceivedResponseCount)
}

// Reproduces the exact incident where upstream emits an uninitialized zero-valued Go struct
// chunk followed by [DONE]. This must be recognized as an empty stream and trigger EmptyStreamError.
func TestStreamScannerHandler_EmptyStructFrameStreamIsEmpty(t *testing.T) {
	t.Parallel()

	body := "data: {\"id\":\"\",\"object\":\"\",\"created\":0,\"model\":\"\",\"system_fingerprint\":null,\"choices\":null,\"usage\":null}\ndata: [DONE]\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	assert.Equal(t, 0, info.ReceivedResponseCount)
}

func TestStreamScannerHandler_EmptyChoicesFrameStreamIsEmpty(t *testing.T) {
	t.Parallel()

	body := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[]}\ndata: [DONE]\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	assert.Equal(t, 0, info.ReceivedResponseCount)
}

// 裸 [DONE]（不带 "data: " 前缀）是 SSE 规范合法的终止行。历史实现的固定偏移切片
// 会把它切成 "]" 并当作垃圾数据帧转发；修复后必须走正常 done 路径。
func TestStreamScannerHandler_BareDoneLine(t *testing.T) {
	t.Parallel()

	body := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n[DONE]\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var received []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		received = append(received, data)
	})

	require.NoError(t, err)
	assert.Equal(t, []string{`{"choices":[{"delta":{"content":"hi"}}]}`}, received, "裸 [DONE] 不得被切片成垃圾帧转发")
	assert.Equal(t, 1, info.ReceivedResponseCount)
}

// 仅含裸 [DONE] 的流仍然是空流，必须触发 EmptyStreamError 而不是垃圾帧 + 假成功。
func TestStreamScannerHandler_BareDoneOnlyStreamIsEmpty(t *testing.T) {
	t.Parallel()

	body := "[DONE]\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	assert.Equal(t, 0, info.ReceivedResponseCount)
}

func TestIsEmptyStreamFrame(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		data string
		want bool
	}{
		{
			name: "incident zero-valued Go struct frame",
			data: `{"id":"","object":"","created":0,"model":"","system_fingerprint":null,"choices":null,"usage":null}`,
			want: true,
		},
		{
			name: "empty choices array",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[]}`,
			want: true,
		},
		{
			name: "empty choices array with spaces",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[   ]}`,
			want: true,
		},
		{
			name: "empty object with spaces",
			data: `{   }`,
			want: true,
		},
		{
			name: "empty choices null",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":null}`,
			want: true,
		},
		{
			name: "empty choices null with space",
			data: `{"id":"c1","object":"chat.completion.chunk","choices": null}`,
			want: true,
		},
		{
			name: "empty object",
			data: `{}`,
			want: true,
		},
		{
			name: "empty choices with empty delta",
			data: `{"choices":[{"index":0,"delta":{},"finish_reason":null}]}`,
			want: true,
		},
		{
			name: "empty choices with empty content and null finish_reason",
			data: `{"choices":[{"index":0,"delta":{"content":""},"finish_reason":null}]}`,
			want: true,
		},
		{
			name: "valid standard text chunk",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"hello"}}]`,
			want: false,
		},
		{
			name: "valid role chunk",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
			want: false,
		},
		{
			name: "valid reasoning chunk",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"reasoning_content":"think"}}]}`,
			want: false,
		},
		{
			name: "refusal-only delta is real content and must never be dropped",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"refusal":"I can't help with that request."}}]}`,
			want: false,
		},
		{
			name: "annotations-only delta is real content and must never be dropped",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"annotations":[{"type":"url_citation","url":"https://example.com"}]}}]}`,
			want: false,
		},
		{
			name: "audio delta is real content and must never be dropped",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"audio":{"transcript":"hello"}}}]}`,
			want: false,
		},
		{
			name: "valid finish_reason chunk",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
			want: false,
		},
		{
			name: "valid usage chunk with empty choices",
			data: `{"id":"c1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":10,"total_tokens":10}}`,
			want: false,
		},
		{
			name: "valid error chunk",
			data: `{"id":"c1","error":{"message":"overloaded","type":"server_error"}}`,
			want: false,
		},
		{
			name: "valid Gemini content chunk",
			data: `{"candidates":[{"content":{"role":"model","parts":[{"text":"Hi"}]}}]}`,
			want: false,
		},
		{
			name: "anthropic keepalive ping leaked from compatible upstream",
			data: `{"type":"ping"}`,
			want: true,
		},
		{
			name: "anthropic keepalive ping with surrounding spaces",
			data: `  { "type" : "ping" }  `,
			want: true,
		},
		{
			name: "anthropic keepalive ping carrying extra bookkeeping members",
			data: `{"type":"ping","seq":7}`,
			want: true,
		},
		{
			name: "payload merely mentioning ping is not a heartbeat",
			data: `{"delta":"ping"}`,
			want: false,
		},
		{
			name: "responses lifecycle frame is a typed event, never a heartbeat",
			data: `{"type":"response.created","response":{"id":"resp_1","status":"in_progress"}}`,
			want: false,
		},
		{
			name: "responses delta frame carrying the word ping stays content",
			data: `{"type":"response.output_text.delta","delta":"ping"}`,
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := IsEmptyStreamFrame(tc.data)
			assert.Equal(t, tc.want, got, "data: %s", tc.data)
		})
	}
}

// ---------- 客户端主动断开不得被当成上游流故障 ----------

// blockedBody 在 Read 上一直阻塞，直到 Close 被调用才返回一个读错误——复刻生产上
// 「客户端断开 → 我们收尾关闭上游 body → scanner 报 read on closed response body」
// 这条路径。
//
// 必须绕过 setupStreamTest：它用 io.NopCloser 包一层，而 NopCloser 的 Close 是空
// 实现，阻塞中的 Read 永远醒不过来，cleanup 的 wg.Wait() 会一直挂到测试超时。
// 真实 http.Response.Body 的 Close 保证会解除挂起的 Read，测试替身必须保证同一件事。
type blockedBody struct {
	closed  chan struct{}
	closeMu sync.Once
}

func newBlockedBody() *blockedBody { return &blockedBody{closed: make(chan struct{})} }

func (b *blockedBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, errors.New("http: read on closed response body")
}

func (b *blockedBody) Close() error {
	b.closeMu.Do(func() { close(b.closed) })
	return nil
}

// setupBlockingStreamTest 造一个上游一直不出数据、直到我们收尾才断的流。
func setupBlockingStreamTest(t *testing.T) (*gin.Context, *http.Response, *relaycommon.RelayInfo) {
	t.Helper()
	c, resp, info := setupStreamTest(t, strings.NewReader(""))
	resp.Body = newBlockedBody()
	return c, resp, info
}

// TestStreamScannerHandler_ClientAbortIsNotAStreamError 覆盖 v29.2 review 发现的
// 真实生产缺陷：客户端按 ESC 放弃请求时，我们收尾关闭 body 产生的读错误被记成流
// 错误，控制器据此把健康渠道判成「上游流中断」并立即熔断，还为这个已经没人接收的
// 请求继续换渠道重试。实测一天 112 次误熔断（渠道 #4 独占 54 次）、35 次白烧的
// 上游调用、$3.27 计费对应客户端从未收到的输出。
func TestStreamScannerHandler_ClientAbortIsNotAStreamError(t *testing.T) {
	t.Parallel()

	c, resp, info := setupBlockingStreamTest(t)
	ctx, cancel := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(ctx)
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	require.NoError(t, err, "客户端断开不得升级成可重试的渠道错误")
	assert.True(t, info.StreamStatus.IsClientAbort(), "precondition: 应判定为客户端断开")
	assert.Equal(t, 0, info.ReceivedResponseCount)

	// 判别力断言：收尾期我们自己关闭 body 产生的读错误不能进 ErrorCount。
	// 这条错误是本缺陷的触发器——hasErrorsLocked 的客户端豁免只写在 EndError 分支，
	// 会被前面的 ErrorCount>0 短路掉。
	assert.Equal(t, 0, info.StreamStatus.TotalErrorCount(),
		"我们主动关闭上游 body 引发的读错误不得计为流错误，实际记录: %s", info.StreamStatus.Summary())
	assert.False(t, info.StreamStatus.HasErrors(),
		"客户端断开不得让 HasErrors() 为真，实际: %s", info.StreamStatus.Summary())
	assert.False(t, info.StreamStatus.IsUpstreamStreamFault(),
		"客户端断开不得被归因为上游流故障")
}

// TestStreamScannerHandler_UpstreamScanErrorStillRecorded 反向验证：真实的上游读
// 错误（不是我们收尾引发的）仍然必须被记录并触发换渠道重试。
func TestStreamScannerHandler_UpstreamScanErrorStillRecorded(t *testing.T) {
	t.Parallel()

	c, resp, info := setupStreamTest(t, errBody{errors.New("stream error: stream ID 5; INTERNAL_ERROR; received from peer")})

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr, "真实的上游读错误必须触发换渠道重试")
	assert.NotNil(t, brokenErr.Err, "StreamBrokenError 必须保留底层的 endErr")
	assert.NotNil(t, errors.Unwrap(brokenErr), "StreamBrokenError 必须能解包出底层错误")
	assert.False(t, info.StreamStatus.IsClientAbort())
	assert.Greater(t, info.StreamStatus.TotalErrorCount(), 0, "真实读错误必须留痕")
	assert.True(t, info.StreamStatus.IsUpstreamStreamFault())
}

// errBody 直接返回错误、不产出任何数据，模拟上游在传输中途断开。
type errBody struct{ err error }

func (b errBody) Read([]byte) (int, error) { return 0, b.err }
func (b errBody) Close() error             { return nil }

func TestStreamScannerHandler_ContextDeadlineExceededNotClientAbort(t *testing.T) {
	t.Parallel()

	c, resp, info := setupStreamTest(t, strings.NewReader("data: {\"test\":1}\n\n"))
	deadlineCtx, cancel := context.WithTimeout(c.Request.Context(), time.Nanosecond)
	defer cancel()
	<-deadlineCtx.Done()
	c.Request = c.Request.WithContext(deadlineCtx)

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})

	assert.False(t, info.StreamStatus.IsClientAbort(), "网关/请求超时 context.DeadlineExceeded 绝不能判定为客户端主动断开")
	endReason, _ := info.StreamStatus.EndState()
	assert.Equal(t, relaycommon.StreamEndReasonTimeout, endReason, "DeadlineExceeded 应当归因于超时")
	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr, "网关超时引发的流中断应当返回 StreamBrokenError")
	assert.NotNil(t, brokenErr.Err, "StreamBrokenError 必须携带 context.DeadlineExceeded")
	assert.True(t, errors.Is(brokenErr, context.DeadlineExceeded), "StreamBrokenError 解包必须匹配 context.DeadlineExceeded")
}

func TestStreamScannerHandler_SSEKeepAliveCommentsIgnored(t *testing.T) {
	t.Parallel()

	// 模拟上游发送心跳注释，随后发送真正的 data 块与 [DONE]
	body := ": keep-alive\n\n: ping\n\ndata: {\"text\":\"hi\"}\n\ndata: [DONE]\n\n"
	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var receivedData []string
	_ = StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		receivedData = append(receivedData, data)
	})

	assert.Equal(t, 1, info.ReceivedResponseCount, "心跳注释帧不得计入有效响应块数")
	assert.Equal(t, []string{"{\"text\":\"hi\"}"}, receivedData, "心跳注释帧不得分发给业务 handler")
	assert.True(t, info.StreamStatus.IsNormalEnd())
}

func TestStreamScannerHandler_ClientAbortDoesNotResetBreakerCounters(t *testing.T) {
	prevPolicy := loadbalancer.GetPolicy()
	p := loadbalancer.DefaultPolicy()
	p.Enabled = true
	p.Default.Breaker.FailureThreshold = 3
	loadbalancer.SetPolicy(p)
	t.Cleanup(func() { loadbalancer.SetPolicy(prevPolicy) })

	testChannelID := 9988
	testModel := "gpt-4"

	// 模拟该渠道此前已有 2 次硬故障
	loadbalancer.GlobalTracker().Begin(testChannelID, testModel).End(false, true)
	loadbalancer.GlobalTracker().Begin(testChannelID, testModel).End(false, true)

	// 验证前置状态：连续失败计数为 2
	avail, _ := loadbalancer.GlobalTracker().IsAvailable(testChannelID, testModel)
	require.True(t, avail)

	c, resp, info := setupBlockingStreamTest(t)
	info.ChannelId = testChannelID
	info.OriginModelName = testModel

	// 模拟外层 controller 传入的 lbAttempt
	controllerAttempt := loadbalancer.GlobalTracker().Begin(testChannelID, testModel)
	c.Set(loadbalancer.ContextKeyAttempt, controllerAttempt)

	ctx, cancel := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(ctx)
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})
	require.NoError(t, err)
	assert.True(t, info.StreamStatus.IsClientAbort())

	// scanner 结束之后，外层 controller 句柄绝不能已被 End(false, false) 误标记为完成，
	// 必须交由 controller 判定
	assert.False(t, controllerAttempt.Done(), "由 controller 托管的句柄在客户端断开时不得被 scanner 抢先关闭")

	// 模拟外层 controller 对普通取消调用 EndCancelled
	controllerAttempt.EndCancelled()

	// 再次触发一次硬故障（第 3 次），应当成功触发阈值熔断（因为历史 2 次失败绝不能被洗白）
	loadbalancer.GlobalTracker().Begin(testChannelID, testModel).End(false, true)
	availAfter, reason := loadbalancer.GlobalTracker().IsAvailable(testChannelID, testModel)
	assert.False(t, availAfter, "历史失败未被洗白，第 3 次硬故障必须如期触发熔断")
	assert.Equal(t, loadbalancer.ReasonCircuitOpen, reason)
}

func TestFirstTokenDeadline_PerAttemptWithinSafetyWindow(t *testing.T) {
	prevPolicy := loadbalancer.GetPolicy()
	t.Cleanup(func() {
		loadbalancer.SetPolicy(prevPolicy)
		common.SetRetryTimesOverride(-1)
	})
	safety := 105000
	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled:                true,
		Default:                loadbalancer.ChannelPolicy{TTFTTimeoutMs: 100000},
		ClientSafetyDeadlineMs: &safety,
	})
	common.SetRetryTimesOverride(3)

	c, _, info := setupStreamTest(t, strings.NewReader(""))
	info.ChannelMeta.ChannelId = 9
	// 前面的尝试已用掉 30s：新一轮尝试的首字窗口按本次尝试计时，截止在死线前预留的 50s。
	info.StartTime = time.Now().Add(-30 * time.Second)
	attempt := loadbalancer.GlobalTracker().Begin(9, "m")
	defer attempt.EndCancelled()
	c.Set(loadbalancer.ContextKeyAttempt, attempt)

	deadline := FirstTokenDeadline(c, info)
	assert.WithinDuration(t, info.StartTime.Add(55*time.Second), deadline, time.Second)

	// 最后一次尝试用满到安全死线。
	info.RetryIndex = common.RetryTimes()
	assert.WithinDuration(t, info.StartTime.Add(105*time.Second), FirstTokenDeadline(c, info), time.Second)
}

// 结构帧（role-only delta）只计入 ReceivedContentBytes，不计入可见内容：
// 断流后能否换渠道取决于后者，否则「只发了 role 就断」会被误判成已交付。
func TestStreamScannerHandler_CountsVisibleContentOnly(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	contentFrame := `{"id":"c1","choices":[{"index":0,"delta":{"content":"hello"}}]}`
	body := "data: " + roleFrame + "\n" + "data: " + contentFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{roleFrame, contentFrame}, got)
	assert.Equal(t, 2, info.ReceivedResponseCount)
	assert.Equal(t, len(roleFrame)+len(contentFrame), info.ReceivedContentBytes)
	assert.Equal(t, len(contentFrame), info.ReceivedVisibleContentBytes)
}

// ---------- 结构帧前缀扣留：把 HTTP 200 的提交推迟到首个可见内容 ----------

// 生产 2026-12-01 复现：上游先发 role-only delta，再发错误信封（503 软错误），
// 然后 [DONE]。旧行为在收到错误帧时先把前一轮 role 帧写进 ResponseWriter，
// HTTP 200 就此提交；controller 随后的换渠道重试撞上已经放弃的客户端
// （ZCode 在收到 200 后 2ms 报 Model request failed，网关日志「客户端已断开，停止重试」）。
// 修复后结构前缀与错误帧都不下发，扫描器以 StreamBrokenError 收尾，
// controller 可以在同一条尚未提交的连接上透明换渠道。
func TestStreamScannerHandler_HoldsStructuralPrefix_ErrorFrameNotCommitted(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	errFrame := `{"error":{"message":"Mistral Vibe (Auto): Too many live Vibe ACP sessions (503: you can retry your request)"}}`
	body := "data: " + roleFrame + "\n" + "data: " + errFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.Equal(t, "upstream_error_frame", brokenErr.Reason)
	assert.Empty(t, got, "结构前缀与错误帧都不得下发给客户端")
	assert.False(t, c.Writer.Written(), "客户端不得收到任何已提交的响应")
	assert.Equal(t, 2, info.ReceivedResponseCount)
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

// 只发 role 就 [DONE]：上游合法地回了一条没有正文的流，按既有语义收尾——
// 正常结束后把扣留的 role 帧放行，交给 handler 完成收尾，不判空流换渠道。
func TestStreamScannerHandler_HoldsStructuralPrefix_RoleOnlyFlushedOnCleanEnd(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	body := "data: " + roleFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame}, got)
}

// Claude/Responses 协议要求显式终止帧。若上游只发到 message_start 就断流，
// 扣留的前缀必须整体丢弃：客户端未收到任何字节，连接尚未提交，换渠道重试透明。
func TestStreamScannerHandler_HoldsStructuralPrefix_TruncatedDoesNotCommit(t *testing.T) {
	t.Parallel()

	startFrame := `{"type":"message_start","message":{"id":"m1","role":"assistant","content":[]}}`
	body := "data: " + startFrame + "\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.Empty(t, got)
	assert.False(t, c.Writer.Written(), "截断流不得提交 HTTP 200，否则换渠道重试对客户端不可见")
}

// 首个可见内容到达时，扣留的结构帧按原顺序（role → usage → content）一并放行，
// 协议状态完整且不丢帧。
func TestStreamScannerHandler_HoldsStructuralPrefix_FlushesOnFirstContent(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	usageFrame := `{"id":"c1","usage":{"prompt_tokens":1,"completion_tokens":0,"total_tokens":1}}`
	contentFrame := `{"id":"c1","choices":[{"index":0,"delta":{"content":"hello"}}]}`
	body := "data: " + roleFrame + "\n" + "data: " + usageFrame + "\n" +
		"data: " + contentFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame, usageFrame, contentFrame}, got)
	assert.Equal(t, len(contentFrame), info.ReceivedVisibleContentBytes)
}

// 图片/音频中继把上游错误事件当作内联载荷交付（正常 EOF 收尾即成功路径），
// 扣留会改变既有语义：这些模式必须保持「错误帧原样下发」。
func TestStreamScannerHandler_MediaRelayDoesNotHoldErrorFrame(t *testing.T) {
	t.Parallel()

	errFrame := `{"error":{"message":"quota exceeded for this image model"}}`
	body := "data: " + errFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	info.RelayMode = relayconstant.RelayModeImagesGenerations

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{errFrame}, got, "媒体中继的内联错误帧必须原样下发")
}

// 扣留必须有时间上界：上游发了结构帧后长时间不出正文时，到点要按原序放行并
// 提交响应。否则扣留期内响应头不提交、ping 也不启动，客户端在首个正文字节前
// 完全静默，客户端侧首字/空闲超时一旦触发就是 ClientAbort（不重试、不换渠道，
// 与本修复要消灭的症状同形）。
func TestStreamScannerHandler_HoldsStructuralPrefix_ExpireFlushesAndCommits(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	_, err := pw.Write([]byte("data: " + roleFrame + "\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 1
	}, holdPrefixTimeout+3*time.Second, 20*time.Millisecond,
		"扣留超时后结构前缀必须放行，客户端不能在上游静默期一直收不到字节")

	_, err = pw.Write([]byte("data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame}, got)
	assert.Zero(t, info.ReceivedVisibleContentBytes, "role 帧不是可见内容")
}

// 超时放行不能把注定失败的尝试提交出去：前缀里已经有上游错误帧时，到点也
// 必须继续扣留，等收尾按渠道故障归因并换渠道——提交 200 会让换渠道对客户端不可见。
func TestStreamScannerHandler_HoldsStructuralPrefix_ExpireDoesNotCommitErrorFrame(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	errFrame := `{"error":{"message":"Mistral Vibe (Auto): Too many live Vibe ACP sessions"}}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	_, err := pw.Write([]byte("data: " + roleFrame + "\n" + "data: " + errFrame + "\n"))
	require.NoError(t, err)

	// 跨过扣留上界：错误帧在场时定时器不得放行任何一帧。
	time.Sleep(holdPrefixTimeout + 800*time.Millisecond)
	mu.Lock()
	assert.Empty(t, got, "含上游错误帧的前缀不得因超时而提交")
	mu.Unlock()
	assert.False(t, c.Writer.Written())
	assert.Zero(t, info.ReceivedVisibleContentBytes)

	_, err = pw.Write([]byte("data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		var brokenErr *loadbalancer.StreamBrokenError
		require.ErrorAs(t, err, &brokenErr)
		assert.Equal(t, "upstream_error_frame", brokenErr.Reason)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "错误帧与前缀都不得下发给客户端")
}

// usage-only + [DONE]：上游合法地回了一条只有记账信息、没有正文的流。
// 收尾必须放行 usage 帧（计费依据），且它不得被计成可见内容。
func TestStreamScannerHandler_HoldsStructuralPrefix_UsageOnlyFlushedOnCleanEnd(t *testing.T) {
	t.Parallel()

	usageFrame := `{"id":"c1","usage":{"prompt_tokens":3,"completion_tokens":0,"total_tokens":3}}`
	body := "data: " + usageFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{usageFrame}, got, "usage 帧是合法空回复的记账依据，收尾必须放行")
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

// Claude 的 message_delta 带 stop_reason 时 FrameCarriesVisibleContent 会判为
// 「可见」（delta 非空），但它同样被扣留。被扣留的帧从未下发，绝不能计入
// ReceivedVisibleContentBytes：否则下游误判「已交付内容」，既阻断透明重试，
// 也让零交付断流无法清掉会话绑定。
func TestStreamScannerHandler_HoldsStructuralPrefix_HeldFramesNotCountedVisible(t *testing.T) {
	t.Parallel()

	startFrame := `{"type":"message_start","message":{"id":"m1","role":"assistant","content":[]}}`
	deltaFrame := `{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":2}}`
	body := "data: " + startFrame + "\n" + "data: " + deltaFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{startFrame, deltaFrame}, got)
	assert.Zero(t, info.ReceivedVisibleContentBytes,
		"被扣留的结构帧不得计入可见内容字节数")
}

// ---------- 「可扣留 ⇒ 不可见」不变量与投递中止 ----------

// FrameIsHoldablePrefix 是 FrameCarriesVisibleContent 的窄反向：任何被判为
// 「可以扣留」的帧都绝不能被判为「承载可见内容」。上一版就是在这里出的问题——
// Claude 的 message_delta 带 stop_reason 时被两边同时认领，于是被扣留的收尾帧
// 提前计进了可见内容字节数，下游据此误判「已交付内容」。
//
// 两个判定各自演化时最容易漂移，所以用一份真实帧样本把它们钉在一起：
// 命中即说明扣留会吞掉（或提前提交）本该给客户端的内容。
func TestFrameHoldablePrefixImpliesNoVisibleContent(t *testing.T) {
	t.Parallel()

	frames := []string{
		``,
		`[DONE]`,
		// OpenAI chat.completions
		`{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
		`{"id":"c1","choices":[]}`,
		`{"id":"c1","choices":null}`,
		`{"id":"c1","usage":{"prompt_tokens":3,"completion_tokens":0,"total_tokens":3}}`,
		`{"id":"c1","choices":[{"index":0,"delta":{"content":"hi"}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}`,
		// 上游错误信封
		`{"error":{"message":"boom"}}`,
		`{"error":"boom"}`,
		// Claude Messages
		`{"type":"ping"}`,
		`{"type":"message_start","message":{"id":"m1","role":"assistant","content":[]}}`,
		`{"type":"message_start","message":{"id":"m1","role":"assistant","content":[{"type":"text","text":"prefill"}]}}`,
		`{"type":"message_stop"}`,
		`{"type":"content_block_stop","index":1}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":"hi"}}`,
		`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":2}}`,
		`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"text":"late payload"}`,
		`{"delta":{"type":"text_delta"},"type":"message_delta"}`,
		// OpenAI Responses
		`{"type":"response.created","response":{"id":"r1","output":[]}}`,
		`{"type":"response.in_progress","response":{"id":"r1","output":[]}}`,
		`{"type":"response.output_item.added","item":{"type":"message","content":[]}}`,
		`{"type":"response.content_part.added","part":{"type":"output_text","text":""}}`,
		`{"type":"response.output_text.delta","delta":"hi"}`,
		// 顶层 type 出现在嵌套 type 之后（Go map / 代理重排序列化的形态）
		`{"message":{"type":"message"},"type":"message_start"}`,
		`{"content_block":{"type":"text","text":""},"index":0,"type":"content_block_start"}`,
	}

	for _, frame := range frames {
		if FrameIsHoldablePrefix(frame) {
			assert.False(t, FrameCarriesVisibleContent(frame),
				"帧同时被判为可扣留与可见，扣留会吞掉内容或提前提交响应：%s", frame)
		}
	}
}

// typedFrameName 必须解析顶层 type。子串法取到嵌套对象里的 type 时，结构帧会被
// 当成「未知形态」立即下发，扣留保护在那种序列化下静默失效。
func TestTypedFrameNameUsesTopLevelType(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		`{"type":"message_start"}`:                                                 "message_start",
		`{"message":{"type":"message"},"type":"message_start"}`:                    "message_start",
		`{"content_block":{"type":"text"},"index":0,"type":"content_block_start"}`: "content_block_start",
		`{"delta":{"type":"text_delta"},"type":"message_delta"}`:                   "message_delta",
		`{"type":123}`:    "",
		`{"type":null}`:   "",
		`{"no_type":"x"}`: "",
		`not-json`:        "",
	}
	for in, want := range cases {
		assert.Equal(t, want, typedFrameName(in), "input: %s", in)
	}
}

// 嵌套 type 不能击穿扣留：上游在出正文前报错时，客户端必须一个字节都收不到，
// 否则 HTTP 200 已提交，换渠道重试对客户端不可见（本条即生产事故的形态）。
func TestStreamScannerHandler_HoldsStructuralPrefix_NestedTypeDoesNotCommit(t *testing.T) {
	t.Parallel()

	// Go map / 代理重排序列化后 "type" 不再排在最前。
	startFrame := `{"content_block":{"type":"text","text":""},"index":0,"type":"content_block_start"}`
	errFrame := `{"error":{"message":"Mistral Vibe (Auto): Too many live Vibe ACP sessions"}}`
	body := "data: " + startFrame + "\n" + "data: " + errFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.Equal(t, "upstream_error_frame", brokenErr.Reason)
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "结构帧与错误帧都不得下发")
	assert.False(t, c.Writer.Written())
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

// 帧数上限是兜底而不是「等超时」：结构帧刷屏到上限必须立刻放行，
// 否则上游用结构帧刷屏时客户端要白等满扣留窗口。
func TestStreamScannerHandler_HoldsStructuralPrefix_FrameCapFlushesWithoutTimeout(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	var b strings.Builder
	for range maxHeldPrefixFrames {
		b.WriteString("data: " + roleFrame + "\n")
	}
	_, err := pw.Write([]byte(b.String()))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == maxHeldPrefixFrames
	}, holdPrefixTimeout-500*time.Millisecond, 20*time.Millisecond,
		"达到帧数上限必须立即放行，不能等扣留超时")

	_, err = pw.Write([]byte("data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Len(t, got, maxHeldPrefixFrames)
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

// 收尾帧与 usage 合并成一帧（vLLM 等实现把 finish_reason 与 usage 放在同一个 chunk）：
// 它是「答案已结束」的可见事件，必须放行扣留前缀、被计为可见内容，且不能被当成空帧丢掉。
func TestStreamScannerHandler_FinishWithUsageFrameFlushesAndCountsVisible(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	finalFrame := `{"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}}`
	body := "data: " + roleFrame + "\n" + "data: " + finalFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame, finalFrame}, got)
	assert.Equal(t, len(finalFrame), info.ReceivedVisibleContentBytes,
		"带 finish_reason 的收尾帧属于已交付内容")
}

// 断流日志的分叉判据必须与 service.isStreamContentCommitted 同源，否则日志会
// 声称「触发换渠道重试」而 controller 实际在 response_committed 闸门停下，
// 排障时凭空多出一条不存在的重试记录。这里锁住零/非零口径。
func TestStreamBreakCanRetryMatchesCommitGate(t *testing.T) {
	t.Parallel()

	assert.True(t, streamBreakCanRetry(nil), "缺少 info 时按可重试处理，与零门限一致")
	info := &relaycommon.RelayInfo{}
	assert.True(t, streamBreakCanRetry(info), "未交付可见内容：可换渠道")
	info.ReceivedVisibleContentBytes = 1
	assert.False(t, streamBreakCanRetry(info), "已交付可见内容：不可透明重试")
}

// 提交不可逆：首个可见内容落地后，后续帧的分类结果不再影响任何判定
// （response_committed、零交付清亲和性都只看零/非零），扫描器因此跳过整帧分类。
// 计数值随之固定为「首个可见内容的字节数」，不是整条流可见字节的总和。
// 所有消费方都按零/非零使用它；谁要改成求总和，等于改提交闸门口径，必须显式确认。
func TestStreamScannerHandler_VisibleBytesCountFirstVisibleFrameOnly(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	firstFrame := `{"id":"c1","choices":[{"index":0,"delta":{"content":"hello"}}]}`
	secondFrame := `{"id":"c1","choices":[{"index":0,"delta":{"content":" world, a longer chunk than the first one"}}]}`
	thirdFrame := `{"id":"c1","choices":[{"index":0,"delta":{"content":"!"}}]}`
	body := "data: " + roleFrame + "\n" +
		"data: " + firstFrame + "\n" +
		"data: " + secondFrame + "\n" +
		"data: " + thirdFrame + "\n" +
		"data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	require.NoError(t, StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	}))

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame, firstFrame, secondFrame, thirdFrame}, got,
		"跳过的只是分类，帧本身必须照常下发")
	assert.Equal(t, len(roleFrame)+len(firstFrame)+len(secondFrame)+len(thirdFrame),
		info.ReceivedContentBytes, "总字节数仍按全量统计")
	assert.Equal(t, len(firstFrame), info.ReceivedVisibleContentBytes,
		"提交后不再累计：计数值是首个可见内容的字节数")
}

// 投递等待的三个中止条件：写入协程退出（stop）、流取消（streamDone）、
// 客户端断开（clientDone），以及等待超时。缺了 clientDone，慢客户端写阻塞时
// 只有写超时能解开等待；缺了超时上界，病态读速能把 scanner 协程钉住数十分钟。
func TestDeliverFrameWithinAborts(t *testing.T) {
	t.Parallel()

	// 无接收方：除了下面的中止条件，投递只能靠对应分支退出。
	full := make(chan string)

	closed := make(chan struct{})
	close(closed)
	closedStop := make(chan bool)
	close(closedStop)

	t.Run("client gone", func(t *testing.T) {
		t.Parallel()
		start := time.Now()
		assert.False(t, deliverFrameWithin(nil, make(chan bool), closed, full, "frame", 0))
		assert.Less(t, time.Since(start), time.Second)
	})

	t.Run("stream cancelled", func(t *testing.T) {
		t.Parallel()
		assert.False(t, deliverFrameWithin(closed, make(chan bool), make(chan struct{}), full, "frame", 0))
	})

	t.Run("writer stopped", func(t *testing.T) {
		t.Parallel()
		assert.False(t, deliverFrameWithin(nil, closedStop, make(chan struct{}), full, "frame", 0))
	})

	t.Run("wait bound reached", func(t *testing.T) {
		t.Parallel()
		start := time.Now()
		assert.False(t, deliverFrameWithin(nil, make(chan bool), make(chan struct{}), full, "frame", 30*time.Millisecond))
		elapsed := time.Since(start)
		assert.GreaterOrEqual(t, elapsed, 25*time.Millisecond)
		assert.Less(t, elapsed, time.Second)
	})

	t.Run("delivered without bound", func(t *testing.T) {
		t.Parallel()
		out := make(chan string, 1)
		assert.True(t, deliverFrameWithin(nil, make(chan bool), make(chan struct{}), out, "frame", 0))
		assert.Equal(t, "frame", <-out)
	})

	// 批量放行扣留前缀时整段共用一个定时器，走 deadline 通道版本；
	// 上界语义必须与逐帧建 timer 的旧路径一致。
	t.Run("shared batch deadline reached", func(t *testing.T) {
		t.Parallel()
		timer := time.NewTimer(30 * time.Millisecond)
		defer timer.Stop()
		start := time.Now()
		assert.False(t, deliverFrameWithinDeadline(nil, make(chan bool), make(chan struct{}), full, "frame", timer.C))
		elapsed := time.Since(start)
		assert.GreaterOrEqual(t, elapsed, 25*time.Millisecond)
		assert.Less(t, elapsed, time.Second)
	})

	t.Run("shared batch deadline nil means unbounded", func(t *testing.T) {
		t.Parallel()
		out := make(chan string, 1)
		assert.True(t, deliverFrameWithinDeadline(nil, make(chan bool), make(chan struct{}), out, "frame", nil))
		assert.Equal(t, "frame", <-out)
	})
}

// 已提交的长流是转发热路径：每帧扫描、事件解析、投递。首个可见内容之前的
// 分类在这里没有意义（提交不可逆），跳过它是这条路径上唯一的 CPU 优化点；
// 同时锁定每帧分配量，防止重新引入逐帧 time.Timer 之类的热点分配。
func BenchmarkStreamScannerHandler_CommittedStream(b *testing.B) {
	body := buildSSEBody(256)
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, resp, info := setupStreamTest(b, strings.NewReader(body))
		if err := StreamScannerHandler(c, resp, info, func(string, *StreamResult) {}); err != nil {
			b.Fatal(err)
		}
	}
}

// 生命周期事件的语义判定：Responses 的 response.created / response.in_progress
// 会回显请求配置（text.format、reasoning.effort），这些字段非空但不是答案。
// 若按通用字段清单判定，它们会被当成「可见内容」——既让扣留失效（提前提交 200），
// 又让零交付断流误判「已交付」。Claude 的 message_start 则相反：assistant 预填
// 时 content 非空，那是答案本身，不能扣留。
func TestFrameClassification_LifecycleEvents(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		frame     string
		wantHold  bool
		wantVisib bool
	}{
		{
			name:     "responses response.created 只回显配置",
			frame:    `{"type":"response.created","response":{"id":"r1","status":"in_progress","output":[],"text":{"format":{"type":"text"}},"reasoning":{"effort":"medium","summary":null}}}`,
			wantHold: true,
		},
		{
			name:     "responses response.in_progress 只回显配置",
			frame:    `{"type":"response.in_progress","response":{"id":"r1","output":[],"text":{"format":{"type":"text"}},"reasoning":{"effort":"medium"}}}`,
			wantHold: true,
		},
		{
			name:     "claude message_start 空 content",
			frame:    `{"type":"message_start","message":{"id":"m1","role":"assistant","content":[]}}`,
			wantHold: true,
		},
		{
			name:      "claude message_start 预填 content",
			frame:     `{"type":"message_start","message":{"id":"m1","role":"assistant","content":[{"type":"text","text":"prefill"}]}}`,
			wantHold:  false,
			wantVisib: true,
		},
		{
			name:     "claude message_stop",
			frame:    `{"type":"message_stop"}`,
			wantHold: true,
		},
		{
			name:     "claude content_block_stop",
			frame:    `{"type":"content_block_stop","index":0}`,
			wantHold: true,
		},
		{
			name:      "claude content_block_delta 是正文",
			frame:     `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
			wantVisib: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.wantHold, FrameIsHoldablePrefix(tc.frame), "holdable")
			assert.Equal(t, tc.wantVisib, FrameCarriesVisibleContent(tc.frame), "visible")
			if tc.wantHold {
				assert.False(t, FrameCarriesVisibleContent(tc.frame), "可扣留的帧不得被判为可见")
			}
		})
	}
}

// 哨兵帧拦截（2026-12-02 缺口修复）：上游指纹风控伪 200 的哨兵帧带 content，
// 修复前会被判「可交付」→ 放行扣留前缀提交 200 → 文案透传客户端。修复后
// 哨兵帧与错误帧同权扣留：role 前缀 + 哨兵帧都不下发，收尾按
// upstream_sentinel_frame 归因换渠道，连接全程未提交。
func TestStreamScannerHandler_HoldsStructuralPrefix_SentinelFrameNotCommitted(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	sentinelFrame := `{"id":"chatcmpl-freeblock000000000000000","object":"chat.completion.chunk","model":"gpt-5.6-luna","choices":[{"index":0,"delta":{"role":"assistant","content":"本站仅限主流 Coding 客户端/CLI 使用，支持：Codex、[CC]、OpenCode、Magpie、[DSH]、ZCode、Pi、Oh My Pi。当前客户端不支持。"}}]}`
	body := "data: " + roleFrame + "\n" + "data: " + sentinelFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.Equal(t, "upstream_sentinel_frame", brokenErr.Reason)
	assert.Contains(t, brokenErr.Error(), "本站仅限主流 Coding 客户端", "错误须保留上游哨兵原文供排障")
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "哨兵帧与结构前缀都不得下发给客户端")
	assert.False(t, c.Writer.Written(), "哨兵拦截不得提交 HTTP 200，否则换渠道对客户端不可见")
	assert.Zero(t, info.ReceivedVisibleContentBytes, "拦截文案不得计入可见内容")
}

// 哨兵帧单独出现（前面没有任何结构帧）同样必须拦截：这是免费池直打探针的形态。
func TestStreamScannerHandler_HoldsStructuralPrefix_SentinelFirstFrameNotCommitted(t *testing.T) {
	t.Parallel()

	sentinelFrame := `{"id":"chatcmpl-freeipblk000000000000000","object":"chat.completion.chunk","model":"deepseek-v4.1-flash-1017","choices":[{"index":0,"delta":{"content":"当前网络的请求存在异常，已被临时限制访问，请稍后再试。"}}]}`
	body := "data: " + sentinelFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.Equal(t, "upstream_sentinel_frame", brokenErr.Reason)
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got)
	assert.False(t, c.Writer.Written())
}

// 判别式只信顶层 id：哨兵标记出现在正文或嵌套对象里不得误伤。
func TestIsSentinelFrameDiscriminators(t *testing.T) {
	t.Parallel()

	assert.True(t, IsSentinelFrame(`{"id":"chatcmpl-freeblock000","choices":[{"delta":{"content":"x"}}]}`))
	assert.True(t, IsSentinelFrame(`{"id":"resp_freeipblk000","output":[]}`))
	assert.False(t, IsSentinelFrame(`{"id":"chatcmpl-normal","choices":[{"delta":{"content":"freeblock000 字样讨论"}}]}`))
	assert.False(t, IsSentinelFrame(`{"id":"chatcmpl-normal","choices":[{"index":0,"delta":{"role":"assistant"}}]}`))
	assert.False(t, IsSentinelFrame(`{"error":{"message":"freeblock000"},"id":"resp_x"}`))
	assert.False(t, IsSentinelFrame("not json"))
	assert.False(t, IsSentinelFrame(`[DONE]`))
}

// 哨兵帧命中「可扣留 ⇒ 不可见」不变量：可扣留（注定失败的尝试）且不可见（不是答案）。
func TestSentinelFrameHoldableAndNotVisible(t *testing.T) {
	t.Parallel()

	sentinel := `{"id":"chatcmpl-freeblock000","object":"chat.completion.chunk","model":"m1","choices":[{"index":0,"delta":{"content":"本站仅限主流 Coding 客户端/CLI 使用"}}]}`
	assert.True(t, FrameIsHoldablePrefix(sentinel), "哨兵帧必须可扣留")
	assert.False(t, FrameCarriesVisibleContent(sentinel), "拦截文案不是可见内容")
}

// 跨过扣留上界时哨兵帧不得被定时器放行：到期放行的 heldErrFrame 拒绝同样覆盖哨兵。
func TestStreamScannerHandler_HoldsStructuralPrefix_ExpireDoesNotCommitSentinel(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	sentinelFrame := `{"id":"chatcmpl-freeblock000","choices":[{"index":0,"delta":{"content":"本站仅限主流 Coding 客户端/CLI 使用"}}]}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	_, err := pw.Write([]byte("data: " + roleFrame + "\n" + "data: " + sentinelFrame + "\n"))
	require.NoError(t, err)

	// 跨过扣留上界：哨兵帧在场时定时器不得放行任何一帧。
	time.Sleep(holdPrefixTimeout + 800*time.Millisecond)
	mu.Lock()
	assert.Empty(t, got, "含哨兵帧的前缀不得因超时而提交")
	mu.Unlock()
	assert.False(t, c.Writer.Written())

	_, err = pw.Write([]byte("data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		var brokenErr *loadbalancer.StreamBrokenError
		require.ErrorAs(t, err, &brokenErr)
		assert.Equal(t, "upstream_sentinel_frame", brokenErr.Reason)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "哨兵帧与前缀都不得下发给客户端")
}

// holdPrefixTimeout (2s) 到期放行 role 结构帧之后，上游在 >2s 才吐出错误帧（长上下文
// prefill 场景下 #480 在第 34s 返回 503）：虽然 deliveredFrames>=1，但可见正文仍为零，
// 错误帧必须继续被扣留且返回 StreamBrokenError，绝不能放行并正常收尾 ([DONE])。
func TestStreamScannerHoldPrefix_PostExpireErrorFrameWithheldAndBroken(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	errFrame := `{"error":{"message":"Mistral Vibe (Auto): 503 Service Unavailable","code":503}}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	_, err := pw.Write([]byte("data: " + roleFrame + "\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 1
	}, holdPrefixTimeout+3*time.Second, 20*time.Millisecond,
		"超过 holdPrefixTimeout 后 role 结构帧应先行放行")

	_, err = pw.Write([]byte("data: " + errFrame + "\n" + "data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		var brokenErr *loadbalancer.StreamBrokenError
		require.ErrorAs(t, err, &brokenErr)
		assert.Equal(t, "upstream_error_frame", brokenErr.Reason)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame}, got, "超时后到达的上游错误帧不得下发给 dataHandler")
	assert.Zero(t, info.ReceivedVisibleContentBytes, "错误帧被拦截，可见内容字节数仍为 0")
}

// holdPrefixTimeout (2s) 到期放行 role 结构帧之后，上游再返回反滥用哨兵帧 + [DONE]：
// 必须按 upstream_sentinel_frame 中断以触发透明 failover，不得放行哨兵文案。
func TestStreamScannerHoldPrefix_PostExpireSentinelWithheldAndBroken(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	sentinelFrame := `{"id":"chatcmpl-freeipblk000","choices":[{"index":0,"delta":{"content":"本站仅限主流 Coding 客户端/CLI 使用"}}]}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	_, err := pw.Write([]byte("data: " + roleFrame + "\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 1
	}, holdPrefixTimeout+3*time.Second, 20*time.Millisecond)

	_, err = pw.Write([]byte("data: " + sentinelFrame + "\n" + "data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		var brokenErr *loadbalancer.StreamBrokenError
		require.ErrorAs(t, err, &brokenErr)
		assert.Equal(t, "upstream_sentinel_frame", brokenErr.Reason)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame}, got, "超时后到达的哨兵帧不得下发给 dataHandler")
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

func TestStreamScannerHandler_MalformedJSONPrefixDiscardsHeldFramesAndAllowsRetry(t *testing.T) {
	t.Parallel()

	createdFrame := `{"type":"response.created","response":{"id":"resp_1","status":"in_progress"}}`
	malformedFrame := `{"type":"response.created","response":{"instructions":"SECRET_PROMPT_DO_NOT_LEAK","id":"resp_1`
	body := "data: " + createdFrame + "\n\n" + "data: " + malformedFrame + "\n\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var brokenErr *loadbalancer.StreamBrokenError
	require.ErrorAs(t, err, &brokenErr)
	assert.NotContains(t, err.Error(), "SECRET_PROMPT_DO_NOT_LEAK", "错误链绝不能泄露上游帧正文")
	assert.Contains(t, err.Error(), "malformed JSON stream frame (bytes=")
	assert.Contains(t, err.Error(), "closed=false")
	assert.NotContains(t, info.StreamStatus.Summary(), "SECRET_PROMPT_DO_NOT_LEAK")
	assert.Zero(t, info.ReceivedVisibleContentBytes, "截断 JSON 不得计入可见内容字节")
	assert.False(t, c.Writer.Written(), "不得放行扣留的 lifecycle 前缀污染写入态")
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "未交付可见内容前遇到截断 JSON 应整体丢弃前缀供外层透明重试")
}

func TestStreamScannerHandler_MalformedFrameDuringClientCancelSkipsMalformedError(t *testing.T) {
	t.Parallel()

	malformedFrame := `{"type":"response.created","response":{"instructions":"SECRET_PROMPT_DO_NOT_LEAK"`
	body := "data: " + malformedFrame + "\n\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.Request = c.Request.WithContext(ctx)

	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {})
	require.NoError(t, err)
	assert.True(t, info.StreamStatus.IsClientAbort(), "客户端主动断开时应归因为 client_gone")
	assert.False(t, info.StreamStatus.HasErrors(), "自主收尾导致的半截帧不得污染 soft_errors")
}

type burstOnCloseReader struct {
	once   sync.Once
	closed chan struct{}
	burst  []byte
	sent   bool
}

func (r *burstOnCloseReader) Read(p []byte) (int, error) {
	<-r.closed
	if r.sent {
		return 0, io.ErrUnexpectedEOF
	}
	r.sent = true
	n := copy(p, r.burst)
	return n, io.ErrUnexpectedEOF
}

func (r *burstOnCloseReader) Close() error {
	r.once.Do(func() { close(r.closed) })
	return nil
}

// 生产实证（#339 mrouter.cn）：55s TTFT 超时触发关闭 resp.Body 的瞬间，
// 缓冲流上游伴随返回已攒好的多帧数据与尾部截断 JSON。修复前 scanner 循环
// 继续把这批帧放行到 dataHandler，导致 HTTP 200 已提交，外层被迫 response_committed
// 无法换渠道。修复后 TTFT 超时立即 stop() 并在 markFirstByte/循环头部阻断交付。
func TestStreamScannerHandler_TTFTTimeoutDoesNotLeakBufferedFrames(t *testing.T) {
	prevPolicy := loadbalancer.GetPolicy()
	t.Cleanup(func() {
		loadbalancer.SetPolicy(prevPolicy)
	})
	loadbalancer.SetPolicy(&loadbalancer.Policy{
		Enabled: true,
		Default: loadbalancer.ChannelPolicy{TTFTTimeoutMs: 500},
	})

	burst := strings.Join([]string{
		`data: {"id":"1","choices":[{"index":0,"delta":{"content":"first"}}]}`,
		`data: {"id":"2","choices":[{"index":0,"delta":{"content":"second"}}]}`,
		`data: {"id":"3","choices":[{"index":0,"delta":{"content":`,
	}, "\n") + "\n"

	reader := &burstOnCloseReader{
		closed: make(chan struct{}),
		burst:  []byte(burst),
	}
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	resp := &http.Response{Body: reader}
	info := &relaycommon.RelayInfo{
		IsStream:    true,
		StartTime:   time.Now(),
		ChannelMeta: &relaycommon.ChannelMeta{ChannelId: 339},
	}

	var handlerCalls atomic.Int64
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		handlerCalls.Add(1)
		_, _ = c.Writer.WriteString("data: " + data + "\n\n")
	})

	require.True(t, loadbalancer.IsTTFTTimeout(err), "must return TTFTTimeoutError, got: %v", err)
	assert.Zero(t, handlerCalls.Load(), "TTFT 超时后不得向 dataHandler 交付任何缓冲帧")
	assert.False(t, c.Writer.Written(), "不得提前提交 HTTP 200，必须保留透明重试窗口")
	assert.Zero(t, recorder.Body.Len())
	assert.Zero(t, info.ReceivedResponseCount)
	assert.Zero(t, info.ReceivedVisibleContentBytes)
	require.NotNil(t, info.StreamStatus)
	assert.Equal(t, relaycommon.StreamEndReasonTimeout, info.StreamStatus.EndReason)
	assert.Zero(t, info.StreamStatus.TotalErrorCount(), "自主关停引发的截断不得记为额外流错误")
}

// ---------- 伪 200 空流拦截：RequireTerminal 协议缺失终止事件不得因 [DONE] 放行 ----------

// 生产实证（2026-12-14 #537 glm-5.3-flash）：上游失败后返回 200 SSE，仅发一帧
// choices=[] + usage(completion_tokens=0) + data:[DONE]。此前 shouldFlushHeldPrefix
// 对 StreamEndReasonDone 无条件返回 true，将该空 usage 帧放行下发，导致
// deliveredFrames=1 绕过 EmptyStreamError 判定，网关误记为 2s 快速成功并全额扣费。
func TestStreamScannerHandler_RequireTerminal_UsageOnlyDoneIsEmptyStream(t *testing.T) {
	t.Parallel()

	usageFrame := `{"id":"","object":"chat.completion.chunk","created":0,"model":"glm-5.3-flash","system_fingerprint":"","choices":[],"usage":{"prompt_tokens":50,"completion_tokens":0,"total_tokens":50,"prompt_tokens_details":{"cached_tokens":0,"text_tokens":0,"audio_tokens":0,"image_tokens":0},"completion_tokens_details":{"text_tokens":0,"audio_tokens":0,"image_tokens":0,"reasoning_tokens":0},"input_tokens":0,"output_tokens":0,"input_tokens_details":null,"claude_cache_creation_5_m_tokens":0,"claude_cache_creation_1_h_tokens":0}}`
	body := "data: " + usageFrame + "\n\ndata: [DONE]\n\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "无终止事件的纯 usage + [DONE] 空流不得放行")
	assert.False(t, c.Writer.Written(), "不得提前提交 HTTP 200")
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

func TestStreamScannerHandler_RequireTerminal_RoleAndUsageWithoutFinishReasonIsEmptyStream(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	usageFrame := `{"id":"c1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":0,"total_tokens":12}}`
	body := "data: " + roleFrame + "\n" + "data: " + usageFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "仅含 role 与 usage、缺少 finish_reason 的 [DONE] 流必须整体丢弃")
	assert.False(t, c.Writer.Written())
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

func TestStreamScannerHandler_RequireTerminal_EmptyFinishReasonStringIsNotTerminal(t *testing.T) {
	t.Parallel()

	frame := `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":""}]}`
	body := "data: " + frame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	var emptyErr *loadbalancer.EmptyStreamError
	require.ErrorAs(t, err, &emptyErr)
	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "空字符串 finish_reason 不构成终止事件")
	assert.False(t, c.Writer.Written())
}

func TestStreamScannerHandler_RequireTerminal_ClaudeMessageStopStillFlushes(t *testing.T) {
	t.Parallel()

	startFrame := `{"type":"message_start","message":{"id":"m1","role":"assistant","content":[]}}`
	deltaFrame := `{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":2}}`
	stopFrame := `{"type":"message_stop"}`

	for _, tc := range []struct {
		name string
		tail string
	}{
		{name: "done", tail: "data: [DONE]\n"},
		{name: "eof", tail: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body := "data: " + startFrame + "\n" + "data: " + deltaFrame + "\n" + "data: " + stopFrame + "\n" + tc.tail
			c, resp, info := setupStreamTest(t, strings.NewReader(body))
			info.StreamStatus = relaycommon.NewStreamStatus()
			info.StreamStatus.RequireTerminal()

			var mu sync.Mutex
			var got []string
			err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
				if typedFrameName(data) == "message_stop" {
					info.StreamStatus.MarkCompleted()
				}
				mu.Lock()
				got = append(got, data)
				mu.Unlock()
			})

			require.NoError(t, err)
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, []string{startFrame, deltaFrame, stopFrame}, got)
		})
	}
}

func TestStreamScannerHandler_RequireTerminal_FinishReasonStillFlushes(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	stopFrame := `{"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
	body := "data: " + roleFrame + "\n" + "data: " + stopFrame + "\n" + "data: [DONE]\n"

	c, resp, info := setupStreamTest(t, strings.NewReader(body))
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	err := StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
		mu.Lock()
		got = append(got, data)
		mu.Unlock()
	})

	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{roleFrame, stopFrame}, got)
	assert.Equal(t, len(stopFrame), info.ReceivedVisibleContentBytes)
}

func TestStreamScannerHandler_HoldTimerStartsOnFirstHeldFrame(t *testing.T) {
	t.Parallel()

	usageFrame := `{"id":"","object":"chat.completion.chunk","created":0,"model":"glm-5.3-flash","choices":[],"usage":{"prompt_tokens":50,"completion_tokens":0,"total_tokens":50}}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	// 首帧恰好逼近 holdPrefixTimeout 才到，随后 200ms 才发 [DONE]（跨过 t=0+holdPrefixTimeout）。
	// 定时器若懒启动于首个结构帧入池时刻，则仍处于扣留窗内，不会被 t=0 的边界抢跑放行。
	time.Sleep(holdPrefixTimeout - 150*time.Millisecond)
	_, err := pw.Write([]byte("data: " + usageFrame + "\n"))
	require.NoError(t, err)
	time.Sleep(250 * time.Millisecond)
	_, err = pw.Write([]byte("data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		var emptyErr *loadbalancer.EmptyStreamError
		require.ErrorAs(t, err, &emptyErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, got, "懒启动定时器不得因请求启动已接近 2s 而抢跑放行空流帧")
	assert.False(t, c.Writer.Written())
	assert.Zero(t, info.ReceivedVisibleContentBytes)
}

func TestStreamScannerHandler_RequireTerminal_ExpiredPrefixWithoutTerminalIsEmptyStream(t *testing.T) {
	t.Parallel()

	roleFrame := `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant"}}]}`
	usageFrame := `{"id":"c1","choices":[],"usage":{"prompt_tokens":50,"completion_tokens":0,"total_tokens":50}}`
	pr, pw := io.Pipe()
	c, resp, info := setupStreamTest(t, pr)
	info.StreamStatus = relaycommon.NewStreamStatus()
	info.StreamStatus.RequireTerminal()

	var mu sync.Mutex
	var got []string
	done := make(chan error, 1)
	go func() {
		done <- StreamScannerHandler(c, resp, info, func(data string, sr *StreamResult) {
			mu.Lock()
			got = append(got, data)
			mu.Unlock()
		})
	}()

	_, err := pw.Write([]byte("data: " + roleFrame + "\n"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 1
	}, holdPrefixTimeout+3*time.Second, 20*time.Millisecond,
		"超过 holdPrefixTimeout 后结构前缀应放行")

	_, err = pw.Write([]byte("data: " + usageFrame + "\n" + "data: [DONE]\n"))
	require.NoError(t, err)
	require.NoError(t, pw.Close())

	select {
	case err := <-done:
		var emptyErr *loadbalancer.EmptyStreamError
		require.ErrorAs(t, err, &emptyErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream to finish")
	}

	assert.Zero(t, info.ReceivedVisibleContentBytes)
}
