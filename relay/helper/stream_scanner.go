package helper

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dengyie/apihub/common"
	"github.com/dengyie/apihub/constant"
	"github.com/dengyie/apihub/loadbalancer"
	"github.com/dengyie/apihub/logger"
	relaycommon "github.com/dengyie/apihub/relay/common"
	relayconstant "github.com/dengyie/apihub/relay/constant"
	"github.com/dengyie/apihub/relaykit/types"
	"github.com/dengyie/apihub/service"
	"github.com/dengyie/apihub/setting/operation_setting"

	"github.com/bytedance/gopkg/util/gopool"

	"github.com/gin-gonic/gin"
)

const (
	InitialScannerBufferSize    = 64 << 10  // 64KB (64*1024)
	DefaultMaxScannerBufferSize = 128 << 20 // 64MB (64*1024*1024) default SSE buffer size
	DefaultPingInterval         = 10 * time.Second
	// streamWriteTimeout bounds a single blocked write to a slow client so the
	// unconditional wg.Wait() in cleanup can always finish. Without it, a slow
	// but connected client (full TCP buffer, no server WriteTimeout) could hang
	// the handler forever.
	streamWriteTimeout = 30 * time.Second
	// maxHeldPrefixFrames / maxHeldPrefixBytes 是「结构帧前缀扣留」的硬上限。
	// 前缀只可能是 role/usage/错误这类小帧；真出现上千帧仍无可见内容，说明
	// 上游在用结构帧刷屏，继续扣留只会堆内存，此时按序放行回退旧行为。
	maxHeldPrefixFrames = 256
	maxHeldPrefixBytes  = 1 << 20
	// holdPrefixTimeout 是「结构帧前缀扣留」的时间上界。
	//
	// 帧数/字节数只能防内存无界，防不住「上游发了结构帧后长时间不出正文」：
	// 扣留期间响应头没提交、ping 也不会启动（ping 要等首帧真正交付才启动），
	// 客户端在首个正文字节前收不到任何字节。客户端侧首字/空闲超时一旦触发就是
	// ClientAbort——不重试、不换渠道，与本修复要消灭的症状同形。因此到点必须
	// 按序放行并提交响应，回退旧行为。
	//
	// 取值 2s：上游在出正文前报错的失败（本次事故那一类）都在结构帧后毫秒级
	// 到达，2s 足够把它们留住；再长就只是牺牲首帧延迟去赌一个极小概率的慢故障。
	holdPrefixTimeout = 2 * time.Second
	// heldPrefixFlushTimeout 是「整段放行扣留前缀」的总时长上界。
	//
	// 单帧交付的阻塞由 streamWriteTimeout（每次写前续期）兜底，但那只能保证
	// 「每次写都会结束」，挡不住「客户端每 29s 读一字节」这种病态读速把一段
	// 256 帧的前缀拖成数小时。放行发生在 scanner 协程里且持有 holdMu，拖住它
	// 等于让过期放行与收尾一起停摆。正常客户端排空前缀是毫秒级，超过一个写
	// 超时窗口还没排空，连接在实践中已不可用，丢弃剩余帧收尾。
	heldPrefixFlushTimeout = streamWriteTimeout
)

func getScannerBufferSize() int {
	if constant.StreamScannerMaxBufferMB > 0 {
		return constant.StreamScannerMaxBufferMB << 20
	}
	return DefaultMaxScannerBufferSize
}

var (
	sseDataPrefix  = []byte("data:")
	sseDonePrefix  = []byte("[DONE]")
	scannerBufPool = sync.Pool{
		New: func() any {
			buf := make([]byte, InitialScannerBufferSize)
			return &buf
		},
	}
)

// NewStreamScanner shares relay scanner configuration. Callers buffering bounded
// task state may additionally cap a line without increasing the configured limit.
func NewStreamScanner(reader io.Reader, maxBytes ...int) *bufio.Scanner {
	limit := getScannerBufferSize()
	if len(maxBytes) > 0 && maxBytes[0] > 0 {
		limit = min(limit, maxBytes[0])
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, min(InitialScannerBufferSize, limit)), limit)
	return scanner
}

func newPooledStreamScanner(reader io.Reader) (*bufio.Scanner, func()) {
	limit := getScannerBufferSize()
	if limit < InitialScannerBufferSize {
		return NewStreamScanner(reader), func() {}
	}
	bufPtr := scannerBufPool.Get().(*[]byte)
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(*bufPtr, limit)
	return scanner, func() {
		if cap(*bufPtr) == InitialScannerBufferSize {
			*bufPtr = (*bufPtr)[:InitialScannerBufferSize]
			scannerBufPool.Put(bufPtr)
		}
	}
}

func copyCodexSSEHeaders(c *gin.Context, resp *http.Response) {
	if c == nil || c.Writer == nil || resp == nil {
		return
	}
	// codex
	for _, name := range []string{"X-Reasoning-Included", "X-Codex-Turn-State"} {
		values := resp.Header.Values(name)
		if !service.ShouldCopyUpstreamHeader(c, name, values) {
			continue
		}
		for _, value := range values {
			if value != "" {
				c.Writer.Header().Add(name, value)
			}
		}
	}
}

// ExtendWriteDeadline pushes the connection write deadline forward before each
// stream write. Best-effort: writers that don't support deadlines (e.g.
// httptest recorders) are silently ignored.
func ExtendWriteDeadline(c *gin.Context) {
	if c == nil || c.Writer == nil {
		return
	}
	_ = http.NewResponseController(c.Writer).SetWriteDeadline(time.Now().Add(streamWriteTimeout))
}

// MinFirstTokenWait 截止时刻已过时仍给上游的最短首字等待，避免定时器立即触发
// 把刚建立、首包已在路上的连接掐掉。
const MinFirstTokenWait = 500 * time.Millisecond

// FirstTokenDeadline 返回本次尝试按流式读取时等待首字（含响应头）的截止时刻；
// 零值表示不设截止。响应头闸门与首字定时器共用它，二者不会各算各的。
func FirstTokenDeadline(c *gin.Context, info *relaycommon.RelayInfo) time.Time {
	if info == nil || !loadbalancer.Enabled() {
		return time.Time{}
	}
	// 尝试句柄由 controller 在每轮尝试开始时创建；缺失时（如 Responses
	// WebSocket 中继）退回请求开始时间，即单次尝试的语义。
	attemptStart := info.StartTime
	if c != nil {
		if attempt, ok := c.Get(loadbalancer.ContextKeyAttempt); ok {
			if h, ok := attempt.(*loadbalancer.RequestHandle); ok && h != nil {
				attemptStart = h.Start()
			}
		}
	}
	return loadbalancer.GetPolicy().AttemptFirstTokenDeadline(
		info.GetChannelID(), info.StartTime, attemptStart, info.RetryIndex < common.RetryTimes())
}

func StreamScannerHandler(c *gin.Context, resp *http.Response, info *relaycommon.RelayInfo, dataHandler func(data string, sr *StreamResult)) error {

	if resp == nil || dataHandler == nil {
		return nil
	}

	// 初始化本次扫描的 StreamStatus；保留上层 adapter 已声明的协议期望（如 RequireTerminal）
	if info != nil {
		if info.StreamStatus == nil {
			info.StreamStatus = relaycommon.NewStreamStatus()
		} else {
			expectsTerminal := info.StreamStatus.ExpectsTerminal()
			info.StreamStatus = relaycommon.NewStreamStatus()
			if expectsTerminal {
				info.StreamStatus.RequireTerminal()
			}
		}
	}

	// 智能负载：跟踪本次请求的渠道状态。句柄由 controller 在每轮尝试开始时
	// 创建并存入 context，这里复用同一个，使 inflight 计数对流式与非流式
	// 一致生效；没有句柄的调用方（如 Responses WebSocket 中继）就地 Begin。
	channelID := 0
	if info != nil {
		channelID = info.GetChannelID()
	}
	attempt, _ := c.Get(loadbalancer.ContextKeyAttempt)
	lbHandle, _ := attempt.(*loadbalancer.RequestHandle)
	if lbHandle == nil {
		// 键必须是客户端请求的模型名（不是上游名）：选渠道时只知道客户端
		// 请求了什么，而 model_mapping 多对一不可反推。info 可能为 nil，
		// GetOriginModelName 返回空串 → 自动落到渠道级，等价 v29.10。
		lbHandle = loadbalancer.GlobalTracker().Begin(channelID, info.GetOriginModelName())
	}
	var lbTTFTSlow atomic.Bool
	var lbFirstByteOnce sync.Once

	// 结构帧前缀扣留（提交顺序修复）。
	//
	// 上游经常先发 role-only delta / usage / 错误帧，再结束或才出正文。这些帧一旦
	// 经 handler 写进 gin ResponseWriter，HTTP 200 与 SSE 头就被提交，客户端从此
	// 只能看到「一段没有内容的流」；controller 此时再换渠道重试，新的渠道输出
	// 只能缝到一条客户端已经放弃的连接上（生产 2026-12-01：ZCode 在收到 200 后
	// 2ms 报 Model request failed，网关随后的 480->471 重试撞上客户端已断开）。
	//
	// 因此首个可见内容帧到达前，只扣留「明确无载荷」的结构帧：不写下游，也就
	// 不提交响应。首个可见内容帧到达时按原顺序一并下发（协议状态完整）；整条流
	// 没有可见内容时，干净收尾（无错误帧/无传输异常）仍按原序放行，保持既有
	// 「上游合法空回复」语义，只有异常收尾才整体丢弃并触发透明换渠道。
	// 是否「明确无载荷」由 FrameIsHoldablePrefix 判定，未知形态一律不扣留。
	//
	// holdMu 保护扣留状态本身：到期放行来自独立定时器协程，必须与扫描协程的
	// 「正文到达放行」串行，否则两处放行会交错、把协议事件顺序打乱。
	// deliveredFrames 用原子量：定时器协程也可能增计数，收尾判定不依赖持锁。
	var (
		holdMu               sync.Mutex
		heldPrefix           []string
		heldPrefixBytes      int
		heldErrFrame         string
		holdStructuralPrefix = shouldHoldStructuralPrefix(info)
		holdingPrefix        = holdStructuralPrefix
		prefixExpired        bool
		prefixSawTerminal    bool
		holdTimer            *time.Timer
		holdDone             chan struct{}
		deliveredFrames      atomic.Int64
		stopChan             = make(chan bool, 3) // 增加缓冲区避免阻塞
		stopOnce             sync.Once
	)

	isEmptyStreamResult := func() bool {
		if deliveredFrames.Load() == 0 {
			return true
		}
		if !holdStructuralPrefix || info == nil || info.StreamStatus == nil || !info.StreamStatus.ExpectsTerminal() {
			return false
		}
		if info.ReceivedVisibleContentBytes > 0 || info.StreamStatus.ResponseOutcome() != "" {
			return false
		}
		holdMu.Lock()
		expiredWithoutTerminal := prefixExpired && !prefixSawTerminal
		holdMu.Unlock()
		return expiredWithoutTerminal
	}

	stop := func() {
		stopOnce.Do(func() {
			close(stopChan)
		})
	}

	// 首字超时检测：截止前未收到首字则中断上游连接。截止时刻与响应头闸门同源
	// （见 FirstTokenDeadline），已花在等响应头上的时间自然计入。
	var ttftTimer *time.Timer
	var ttftWindowMs int64
	if deadline := FirstTokenDeadline(c, info); !deadline.IsZero() {
		ttftWindowMs = deadline.Sub(lbHandle.Start()).Milliseconds()
		ttftTimer = time.AfterFunc(max(time.Until(deadline), MinFirstTokenWait), func() {
			lbFirstByteOnce.Do(func() {
				// 仍未收到首字：标记为慢，中断连接触发流结束
				lbTTFTSlow.Store(true)
				info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonTimeout,
					&loadbalancer.TTFTTimeoutError{ChannelID: channelID, TimeoutMs: ttftWindowMs})
				if resp.Body != nil {
					_ = resp.Body.Close()
				}
				// 同步关停扫描与主循环，阻断 bufio.Scanner 缓冲区里已就绪或随关闭伴随
				// 返回的尾部残帧继续往下游提交 200（#339 55s TTFT 超时并发交付截断流根因）。
				stop()
			})
		})
		defer ttftTimer.Stop()
	}
	markFirstByte := func() bool {
		lbFirstByteOnce.Do(func() {
			if ttftTimer != nil {
				ttftTimer.Stop()
			}
			lbHandle.MarkFirstByte()
		})
		return !lbTTFTSlow.Load()
	}
	defer func() {
		// 流结束：上报跟踪。
		// 客户端主动断开是下游行为，不算渠道故障。
		// 若客户端主动断开且未触发首字超时，交由外层 controller 判断是否为上游假死或取消，
		// 绝不能在此调用 End(false, false) 将历史连续失败和退避倍数误洗白。
		if info != nil && info.StreamStatus != nil && info.StreamStatus.IsClientAbort() {
			if lbTTFTSlow.Load() {
				lbHandle.End(true, false)
				return
			}
			hasAttempt := false
			if c != nil {
				_, hasAttempt = c.Get(loadbalancer.ContextKeyAttempt)
			}
			if !hasAttempt {
				lbHandle.EndCancelled()
			}
			return
		}
		failed := info.StreamStatus.IsUpstreamStreamFault()
		// 零交付流视同失败：上游正常结束却没有一帧真正下发到客户端，渠道确实
		// 没干活。判据用「已下发帧数」而不是「已收到帧数」——结构帧前缀被扣留
		// 时上游确实发过帧，但客户端一个字节都没拿到，不能据此把渠道记成成功。
		if !failed && info.StreamStatus.IsNormalEnd() && isEmptyStreamResult() {
			failed = true
		}
		if !failed && holdStructuralPrefix && (deliveredFrames.Load() == 0 || prefixExpired) && info.ReceivedVisibleContentBytes == 0 && heldErrFrame != "" {
			failed = true
		}
		lbHandle.End(lbTTFTSlow.Load(), failed)
	}()

	ctx, cancel := context.WithCancel(context.Background())

	streamingTimeout := time.Duration(constant.StreamingTimeout) * time.Second

	var (
		scanner, releaseScanner = newPooledStreamScanner(resp.Body)
		ticker                  = time.NewTicker(streamingTimeout)
		pingTicker              *time.Ticker
		writeMutex              sync.Mutex     // Mutex to protect concurrent writes
		wg                      sync.WaitGroup // 用于等待所有 goroutine 退出
		cleanupOnce             sync.Once
	)

	generalSettings := operation_setting.GetGeneralSetting()
	pingEnabled := generalSettings.PingIntervalEnabled && !info.DisablePing
	pingInterval := time.Duration(generalSettings.PingIntervalSeconds) * time.Second
	if pingInterval <= 0 {
		pingInterval = DefaultPingInterval
	}

	if pingEnabled {
		pingTicker = time.NewTicker(pingInterval)
	}

	if common.DebugEnabled {
		logger.LogDebug(c, "relay timeout seconds: %d", common.RelayTimeout)
		logger.LogDebug(c, "relay max idle conns: %d", common.RelayMaxIdleConns)
		logger.LogDebug(c, "relay max idle conns per host: %d", common.RelayMaxIdleConnsPerHost)
		logger.LogDebug(c, "streaming timeout seconds: %d", int64(streamingTimeout.Seconds()))
		logger.LogDebug(c, "ping interval seconds: %d", int64(pingInterval.Seconds()))
	}

	cleanup := func() {
		cleanupOnce.Do(func() {
			cancel()
			stop()
			if resp.Body != nil {
				_ = resp.Body.Close()
			}

			ticker.Stop()
			if pingTicker != nil {
				pingTicker.Stop()
			}

			wg.Wait()
		})
	}
	// CRITICAL LIFO order: releaseScanner MUST be deferred before cleanup so
	// cleanup() completes wg.Wait() (ensuring the scanner goroutine has exited)
	// before returning the pooled 64KB buffer to scannerBufPool.
	defer releaseScanner()
	// Ensure gin.Context is not returned to Gin's pool while any stream goroutine can still use it.
	defer cleanup()

	scanner.Split(bufio.ScanLines)
	copyCodexSSEHeaders(c, resp)
	SetEventStreamHeaders(c)

	ctx = context.WithValue(ctx, "stop_chan", stopChan)

	// 智能负载：首字节交付信号。ping 必须等首个上游字节交付后才开始，
	// 否则 ping 的写入会提前提交 HTTP 响应，关闭透明重试窗口。
	firstByteDelivered := make(chan struct{})
	var firstByteDeliveredOnce sync.Once
	signalFirstByteDelivered := func() {
		firstByteDeliveredOnce.Do(func() {
			close(firstByteDelivered)
		})
	}

	// Handle ping data sending with improved error handling
	if pingEnabled && pingTicker != nil {
		wg.Add(1)
		gopool.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					logger.LogError(c, fmt.Sprintf("ping goroutine panic: %v", r))
					info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonPanic, fmt.Errorf("ping panic: %v", r))
					stop()
				}
				logger.LogDebug(c, "ping goroutine exited")
				wg.Done()
			}()

			// 等待首字节交付后再启动 ping，避免提前提交响应关闭重试窗口
			select {
			case <-firstByteDelivered:
			case <-ctx.Done():
				return
			case <-stopChan:
				return
			}

			// 添加超时保护，防止 goroutine 无限运行
			maxPingDuration := 30 * time.Minute // 最大 ping 持续时间
			pingTimeout := time.NewTimer(maxPingDuration)
			defer pingTimeout.Stop()

			for {
				select {
				case <-pingTicker.C:
					var err error
					func() {
						writeMutex.Lock()
						defer writeMutex.Unlock()
						ExtendWriteDeadline(c)
						err = PingData(c)
					}()
					if err != nil {
						logger.LogError(c, "ping data error: "+err.Error())
						info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonPingFail, err)
						return
					}
					logger.LogDebug(c, "ping data sent")
				case <-ctx.Done():
					return
				case <-stopChan:
					return
				case <-c.Request.Context().Done():
					// 监听客户端断开连接
					return
				case <-pingTimeout.C:
					logger.LogError(c, "ping goroutine max duration reached")
					return
				}
			}
		})
	}

	dataChan := make(chan string, 10)

	// deliver 把一帧交给下游写入协程；false 表示流已被停止、客户端已断开或
	// 本次投递的等待时间用尽，调用方必须立即退出扫描循环。
	deliver := func(frame string) bool {
		return deliverFrameWithin(ctx.Done(), stopChan, c.Request.Context().Done(), dataChan, frame, 0)
	}

	// flushHeldPrefixLocked 按原序放行扣留的结构帧前缀。调用方必须持有 holdMu：
	// 到期放行、正文到达放行、干净收尾放行三个入口共用这一处，顺序与可见内容
	// 计数才不会分叉。
	//
	// 返回 false 表示下游已停止接收或整段放行超时（剩余帧被丢弃），调用方应
	// 收尾。可见内容字节数按「真正放行的帧」累计——被扣留的帧从未下发，提前
	// 计数会让下游误判「已交付内容」，既阻断透明重试，也让零交付断流无法清掉
	// 会话绑定。
	flushHeldPrefixLocked := func() bool {
		if len(heldPrefix) == 0 {
			holdingPrefix = false
			return true
		}
		// 整段放行共用一个定时器。此前每帧各建一个 time.Timer，达到 256 帧上限
		// 放行时会瞬时分配 256 个定时器；而 heldPrefixFlushTimeout 本来就只约束
		// 整段耗时，共用一个 timer 语义不变、分配归零。
		flushTimer := time.NewTimer(heldPrefixFlushTimeout)
		defer flushTimer.Stop()
		ok := true
		for _, frame := range heldPrefix {
			if !deliverFrameWithinDeadline(ctx.Done(), stopChan, c.Request.Context().Done(), dataChan, frame, flushTimer.C) {
				ok = false
				break
			}
			// 进入 heldPrefix 的前提是 FrameIsHoldablePrefix 为真，而「可扣留 ⇒
			// 不可见」是结构性不变量（TestFrameHoldablePrefixImpliesNoVisibleContent
			// 锁定），所以这里不再重复做整帧分类：这些帧的可见字节贡献恒为 0。
		}
		heldPrefix, heldPrefixBytes = nil, 0
		holdingPrefix = false
		if !ok {
			logger.LogWarn(c, fmt.Sprintf("结构帧前缀放行未完成（下游停止接收或 %s 内未排空），丢弃剩余帧并收尾",
				heldPrefixFlushTimeout))
		}
		return ok
	}

	// expireHoldPrefix 是扣留的时间上界：上游发了结构帧却迟迟不出正文时，
	// 到点按原序放行并提交响应，回退旧行为（理由见 holdPrefixTimeout 注释）。
	expireHoldPrefix := func() {
		holdMu.Lock()
		defer holdMu.Unlock()

		if !holdingPrefix || len(heldPrefix) == 0 {
			return
		}
		// 已经收到上游错误帧：这是一次注定失败的尝试，收尾会按渠道故障归因并
		// 换渠道。绝不能在这里提交 200，否则换渠道对客户端不可见。
		if heldErrFrame != "" {
			return
		}
		// 流已结束（[DONE]/EOF/错误）：放行与否交给收尾的 shouldFlushHeldPrefix
		// 判定，定时器不再插手，避免把本该丢弃的前缀提前提交。
		if info != nil && info.StreamStatus != nil &&
			info.StreamStatus.EndReasonValue() != relaycommon.StreamEndReasonNone {
			return
		}
		if ctx.Err() != nil {
			return
		}
		logger.LogWarn(c, fmt.Sprintf("结构帧扣留超时（%s, frames=%d, bytes=%d）仍无可见内容，按原序放行并提交响应",
			holdPrefixTimeout, len(heldPrefix), heldPrefixBytes))
		if heldPrefixHasTerminalEvent(heldPrefix) {
			prefixSawTerminal = true
		}
		prefixExpired = true
		flushHeldPrefixLocked()
	}

	// startHoldTimerLocked 在首个结构帧进入扣留池时懒启动超时定时器。
	// 从入池时刻（而非请求开始时）计时，避免慢首字上游恰好在 holdPrefixTimeout
	// 边界才吐出无正文/错误前奏帧时，定时器立即触发抢跑放行。
	// 仅在 scanner 协程持 holdMu 时调用，且只在非错误帧入池后启动。
	startHoldTimerLocked := func() {
		if holdTimer != nil || heldErrFrame != "" {
			return
		}
		doneCh := make(chan struct{})
		holdDone = doneCh
		holdTimer = time.AfterFunc(holdPrefixTimeout, func() {
			defer close(doneCh)
			defer func() {
				if r := recover(); r != nil {
					logger.LogError(c, fmt.Sprintf("held prefix expire panic: %v", r))
				}
			}()
			expireHoldPrefix()
		})
	}

	// dispatchFrame 决定一帧的下场：继续扣留、按序放行扣留前缀后交付、或直接交付。
	// 返回 false 表示流应停止（写入协程已退出或客户端已断开）。
	//
	// 扣留状态的读写和交付都在 holdMu 内完成，使「正文到达放行」与「到期放行」
	// （expireHoldPrefix，独立定时器协程）串行执行：两处放行若交错，客户端看到的
	// 事件顺序会被打乱，Claude/Responses 的状态机随即错乱。
	dispatchFrame := func(data string) bool {
		holdMu.Lock()
		defer holdMu.Unlock()

		// 上游反滥用哨兵帧（id 含 freeipblk/freeblock 的指纹风控伪 200）：拦截
		// 文案不是答案，是注定失败的尝试。它带 content、形态与普通 delta 一致，
		// 若不在此拦截会被判「可交付」→ 放行扣留前缀提交 HTTP 200 → writer 已写
		// → 数据 handler 的哨兵检测（Written 门槛）永远不再触发 → 文案透传客户端。
		// 因此在可见内容仍为零（连接未提交、可透明换渠道）时扣留并记为失败证据，
		// 到期放行/收尾放行都会因 heldErrFrame 拒绝，最终按 upstream_error_frame
		// 同款路径换渠道重试。已交付可见内容后不再拦（重试窗口已关闭，与既有
		// Written 门槛语义一致）。
		if holdStructuralPrefix && (holdingPrefix || prefixExpired) && info.ReceivedVisibleContentBytes == 0 && IsSentinelFrame(data) {
			if heldErrFrame == "" {
				heldErrFrame = common.LocalLogPreview(data)
				logger.LogWarn(c, "upstream anti-probe sentinel detected in stream, withholding: %s", heldErrFrame)
			}
			if holdingPrefix {
				if heldPrefix == nil {
					heldPrefix = make([]string, 0, 4)
				}
				heldPrefix = append(heldPrefix, data)
				heldPrefixBytes += len(data)
			}
			return true
		}

		// 在首个可见内容提交前，上游发来半截/语法非法的 JSON 对象帧（例如 `{"type":...` 截断）：
		// 1. 若网关已因 TTFT 超时或客户端取消主动关闭 resp.Body，半截帧是自主收尾副作用，静默退出不记错误；
		// 2. 否则立即丢弃扣留前缀并以扫描错误退出，错误文案仅记录帧字节数与闭合标记，严禁拼入原始上游正文
		//    （防止 response.created 回显的用户 instructions/tool schema 泄露进日志表或客户端错误体）。
		if holdStructuralPrefix && info.ReceivedVisibleContentBytes == 0 && isMalformedJSONObjectFrame(data) {
			if teardownOwnedByUs(c, info) || lbTTFTSlow.Load() {
				return false
			}
			closed := strings.HasSuffix(strings.TrimSpace(data), "}")
			malformedErr := fmt.Errorf("malformed JSON stream frame (bytes=%d, closed=%t)", len(data), closed)
			logger.LogWarn(c, malformedErr.Error())
			info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonScannerErr, malformedErr)
			info.StreamStatus.RecordError(malformedErr.Error())
			return false
		}

		if holdingPrefix {
			if FrameIsHoldablePrefix(data) {
				if heldErrFrame == "" && frameIsUpstreamError(data) {
					heldErrFrame = common.LocalLogPreview(data)
				}
				if heldPrefix == nil {
					// 懒分配：首帧就是可见内容的流（多数）从未扣留，不该为这 4 个
					// 槽位付代价；一旦开始扣留，按典型前缀长度（role + 状态帧）一次给足，
					// 避免 append 反复扩容。
					heldPrefix = make([]string, 0, 4)
				}
				heldPrefix = append(heldPrefix, data)
				heldPrefixBytes += len(data)
				if len(heldPrefix) < maxHeldPrefixFrames && heldPrefixBytes < maxHeldPrefixBytes {
					startHoldTimerLocked()
					return true
				}
				// 兜底：结构帧刷屏仍无可见内容，按序放行回退旧行为，
				// 不能为了一次可能的换渠道而把内存和延迟无上界地拖住。
				logger.LogWarn(c, fmt.Sprintf("结构帧前缀超过上限（frames=%d, bytes=%d）仍无可见内容，放行并提交响应",
					len(heldPrefix), heldPrefixBytes))
				if heldPrefixHasTerminalEvent(heldPrefix) {
					prefixSawTerminal = true
				}
				prefixExpired = true
				// 当前帧已经追加进 heldPrefix，放行即包含它，不能再单独交付一次。
				return flushHeldPrefixLocked()
			}
			// 当前帧可交付（可见内容或未知形态）：先按序放行扣留的
			// 前缀，再交付当前帧，协议状态机看到的事件顺序不变。
			if !flushHeldPrefixLocked() {
				return false
			}
		} else if prefixExpired {
			// 仅当结构帧前缀因超时 (2s) / 上限被迫提前放行、且后续仍停留在
			// 无可见内容的可扣留前缀期时，继续拦截迟到的 {"error":...} 错误帧；
			// 一旦收到任何非可扣留帧（如正文、图片 partial、Responses 终止事件），
			// 即脱离前缀阶段、恢复直通交付。
			if holdStructuralPrefix && info.ReceivedVisibleContentBytes == 0 && FrameIsHoldablePrefix(data) {
				if frameHasTerminalEvent(data) {
					prefixSawTerminal = true
				}
				if frameIsUpstreamError(data) {
					if heldErrFrame == "" {
						heldErrFrame = common.LocalLogPreview(data)
						logger.LogWarn(c, "upstream error frame detected after prefix timeout, withholding: %s", heldErrFrame)
					}
					return true
				}
			} else {
				prefixExpired = false
			}
		}
		// 其中真正会渲染给用户的字节数：role/typed 状态帧不算交付，
		// 断流后仍可安全换渠道重试。
		//
		// 只计真正放行的帧。扣留前缀的放行由 flushHeldPrefixLocked 按同一口径
		// 计数；「可扣留 ⇒ 不可见」由 common 里共用的字段清单保证（曾经 Claude
		// 的 message_delta 同时被判为可扣留与可见，提前计入可见字节数，让下游
		// 误判「已交付内容」，既阻断透明重试，也让零交付断流无法清掉会话绑定）。
		// 提交不可逆：一旦首个可见内容落地，后续每帧的分类结果都不再影响任何判定
		// （response_committed、零交付清亲和性都只看零/非零）。因此提交后跳过整帧
		// 分类——长流和大帧（图片 base64、推理回显）不必在已提交后逐帧反复做字符串
		// /JSON 扫描。计数值由此是「首个可见内容的字节数」，不是整条流的可见字节
		// 总和；诊断日志按此口径标注。
		if info.ReceivedVisibleContentBytes == 0 && FrameCarriesVisibleContent(data) {
			info.ReceivedVisibleContentBytes += len(data)
		}
		return deliver(data)
	}

	wg.Add(1)
	gopool.Go(func() {
		defer func() {
			if r := recover(); r != nil {
				logger.LogError(c, fmt.Sprintf("data handler goroutine panic: %v", r))
				info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonPanic, fmt.Errorf("handler panic: %v", r))
			}
			stop()
			wg.Done()
		}()
		sr := newStreamResult(info.StreamStatus)
		for data := range dataChan {
			sr.reset()
			func() {
				writeMutex.Lock()
				defer writeMutex.Unlock()
				ExtendWriteDeadline(c)
				dataHandler(data, sr)
				// 首个数据已交付客户端：关闭透明重试窗口，允许 ping 启动
				signalFirstByteDelivered()
			}()
			// 「已交付」按写入协程真正处理过的帧计：入队只代表数据交给了缓冲通道，
			// 写入协程可能在这之前就因 handler 停止/panic 退出，那些帧客户端从未见过。
			// 零交付判定（空流换渠道、断流归因、渠道失败记账）必须基于实际处理口径，
			// 否则一条「只有结构帧 + handler 提前停止」的流会被记成已经交付过内容。
			// 计数放在 IsStopped 之前：触发停止的那一帧已经写给了客户端。
			deliveredFrames.Add(1)
			if sr.IsStopped() {
				return
			}
		}
	})

	// Scanner goroutine with improved error handling
	wg.Add(1)
	common.RelayCtxGo(ctx, func() {
		defer func() {
			if holdTimer != nil && !holdTimer.Stop() {
				// 已触发（或回调正在运行）：等它退出，避免与 close(dataChan) 竞争。
				<-holdDone
			}
			holdMu.Lock()
			defer holdMu.Unlock()
			if r := recover(); r != nil {
				logger.LogError(c, fmt.Sprintf("scanner goroutine panic: %v", r))
				info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonPanic, fmt.Errorf("scanner panic: %v", r))
			} else if holdingPrefix && deliveredFrames.Load() == 0 && shouldFlushHeldPrefix(ctx, info, heldErrFrame, heldPrefix) {
				// 干净收尾：按原序放行扣留的结构帧，保持「上游合法空回复」的既有
				// 语义（handler 需要看到 message_stop / response.completed 才能完成
				// 记账）。异常收尾则整体丢弃，让下游判定在未提交的连接上换渠道。
				flushHeldPrefixLocked()
			}
			// 扫描器退出后扣留状态不再有意义：清空并标记结束，让可能迟到的
			// 定时器回调（Stop 竞争窗口内已启动）立即变成空操作。
			holdingPrefix = false
			heldPrefix, heldPrefixBytes = nil, 0
			close(dataChan)
			stop()
			logger.LogDebug(c, "scanner goroutine exited")
			wg.Done()
		}()

		for scanner.Scan() {
			// 检查是否需要停止
			select {
			case <-stopChan:
				return
			case <-ctx.Done():
				return
			default:
			}
			if lbTTFTSlow.Load() {
				return
			}

			ticker.Reset(streamingTimeout)
			raw := scanner.Bytes()
			if common.DebugEnabled {
				logger.LogDebug(c, "stream scanner data: %s", string(raw))
			}

			if len(raw) < 6 {
				continue
			}
			// SSE 行只有两种合法形态：带前缀的数据行，以及裸 [DONE] 行（部分 vLLM/One-API
			// 部署确实发送不带 "data: " 前缀的终止行）。不能对两种形态共用固定偏移切片：
			// data[5:] 会把 "[DONE]" 切成 "]"，被当成垃圾数据帧计数、转发，进而触发
			// processTokenData 反序列化失败 → 流中断误判 → 烧光换渠道重试预算并误熔断健康渠道。
			var data string
			if bytes.HasPrefix(raw, sseDataPrefix) {
				data = string(bytes.TrimSpace(raw[5:]))
			} else if bytes.HasPrefix(raw, sseDonePrefix) {
				data = string(raw)
			} else {
				continue
			}
			if data == "" {
				continue
			}

			// 智能负载：过滤无有效负载的空帧/心跳空结构体，防止其污染响应计数或提前打断重试安全区。
			// IsEmptyStreamFrame 对 "[DONE]" 恒返回 false，无需再判前缀。
			if IsEmptyStreamFrame(data) {
				logger.LogDebug(c, "stream scanner skipping empty frame: %s", data)
				continue
			}

			// 智能负载：首个有效数据/完成帧到达即标记首字（SSE 注释/心跳空帧不计入首字）
			if !markFirstByte() {
				return
			}
			if !strings.HasPrefix(data, "[DONE]") {
				info.SetFirstResponseTime()
				info.ReceivedResponseCount++
				// 累计实际内容字节数，用于检测"有块无内容"的空流
				// （如 gemini 正常结束但 completion_tokens=0 的情况）
				info.ReceivedContentBytes += len(data)
				// 每收到一帧就续期：streamingTimeout 是「上游静默多久算挂」，
				// 不是「整条流最长活多久」。不续期会把仍在正常输出的长流
				// 在第 300 秒硬切，客户端看到的就是一条被掐断的回答。
				ticker.Reset(streamingTimeout)

				// 提交顺序：首个可见内容帧到达前只扣留明确无载荷的结构帧，
				// 不写下游、不提交 HTTP 200（判定与理由见函数顶部注释；
				// 可见内容字节数也只在这里按真正放行的帧记）。
				if !dispatchFrame(data) {
					return
				}
			} else {
				info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonDone, nil)
				logger.LogDebug(c, "received [DONE], stopping scanner")
				return
			}
		}

		if err := scanner.Err(); err != nil && err != io.EOF {
			// 收尾时我们会主动关闭上游 body 来解除 scanner 的阻塞（cleanup 里的
			// resp.Body.Close()，以及首字超时定时器里的那次），scanner 随之报出的
			// 读错误是收尾的副作用而不是上游传输故障。把它记进 ErrorCount 会经
			// HasErrors() 把「客户端主动断开」升级成「上游流中断」，控制器随即
			// 熔断一个健康渠道并为一个早已放弃的请求继续换渠道重试。
			// 收尾方总是先设定终止原因、再关闭 body（主循环与 TTFT 定时器都是
			// 这个顺序），所以这里读到的原因就是发起收尾的那一方。
			if teardownOwnedByUs(c, info) {
				logger.LogDebug(c, "scanner 随收尾退出，不计为流错误: %s", err.Error())
			} else {
				logger.LogError(c, "scanner error: "+err.Error())
				info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonScannerErr, err)
				info.StreamStatus.RecordError(err.Error())
			}
		}
		info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonEOF, nil)
	})

	// 主循环等待完成或超时
	select {
	case <-ticker.C:
		info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonTimeout, nil)
		info.StreamStatus.RecordError("streaming timeout")
	case <-stopChan:
	// EndReason already set by the goroutine that triggered stopChan
	case <-c.Request.Context().Done():
		// 客户端断开：立即 cleanup 关闭上游 resp.Body，解除 scanner 阻塞并让上游停止生成，
		// 避免为已放弃的请求继续消费上游 token。
		if errors.Is(c.Request.Context().Err(), context.Canceled) {
			info.StreamStatus.OverrideEndReason(relaycommon.StreamEndReasonClientGone, c.Request.Context().Err())
		} else {
			info.StreamStatus.OverrideEndReason(relaycommon.StreamEndReasonTimeout, c.Request.Context().Err())
		}
	}

	// 客户端断开判定：即使 stopChan 先触发（例如向客户端写响应时检测到 context done），
	// 只要客户端 context 已取消或记录了 context canceled，最终原因应纠正为 ClientGone。
	// 必须严格区分 context.Canceled 与 context.DeadlineExceeded，不能将网关超时误判为客户端放弃。
	if c != nil && c.Request != nil && errors.Is(c.Request.Context().Err(), context.Canceled) {
		info.StreamStatus.OverrideEndReason(relaycommon.StreamEndReasonClientGone, c.Request.Context().Err())
	} else if c != nil && c.Request != nil && errors.Is(c.Request.Context().Err(), context.DeadlineExceeded) {
		info.StreamStatus.OverrideEndReason(relaycommon.StreamEndReasonTimeout, c.Request.Context().Err())
	} else if _, recordedErr := info.StreamStatus.EndState(); recordedErr != nil && (errors.Is(recordedErr, context.Canceled) || strings.Contains(recordedErr.Error(), "context canceled")) {
		info.StreamStatus.OverrideEndReason(relaycommon.StreamEndReasonClientGone, recordedErr)
	}

	cleanup()
	switch {
	case info.StreamStatus.IsClientAbort():
		// 客户端主动放弃是下游行为，按 Error 记会把正常现象混进故障视图里
		// （实测一天 112 条，且此前正是靠这些噪声定位到的误熔断）。
		logger.LogInfo(c, fmt.Sprintf("客户端断开，流终止: %s, received=%d",
			info.StreamStatus.Summary(), info.ReceivedResponseCount))
	case info.StreamStatus.IsNormalEnd() && !info.StreamStatus.HasErrors():
		logger.LogInfo(c, fmt.Sprintf("stream ended: %s", info.StreamStatus.Summary()))
	default:
		logger.LogError(c, fmt.Sprintf("stream ended: %s, received=%d", info.StreamStatus.Summary(), info.ReceivedResponseCount))
	}

	// 首字节前 TTFT 超时：返回可透明重试的错误（此时客户端尚未收到任何数据）
	if lbTTFTSlow.Load() {
		return &loadbalancer.TTFTTimeoutError{ChannelID: channelID, TimeoutMs: ttftWindowMs}
	}

	isClientGone := info.StreamStatus.IsClientAbort() ||
		(c != nil && c.Request != nil && errors.Is(c.Request.Context().Err(), context.Canceled))

	// 上游在交付任何可见内容前就明确报错（无论前缀是仍被扣留，还是因 2s 超时
	// 已放行过 role 等结构帧）：按渠道故障/哨兵归因并保留上游原文，且绝不能
	// 返回 nil（返回 nil 会触发 OaiStreamHandler 输出 [DONE] 并按全额 prompt 计费）。
	if !isClientGone && holdStructuralPrefix && (deliveredFrames.Load() == 0 || prefixExpired) && info.ReceivedVisibleContentBytes == 0 && heldErrFrame != "" {
		reason := upstreamHeldFrameReason(heldErrFrame)
		logger.LogError(c, fmt.Sprintf("断流：渠道 #%d 首个可见内容前收到上游错误帧（%s, reason=%s），未交付可见内容，触发换渠道重试",
			channelID, heldErrFrame, reason))
		return &loadbalancer.StreamBrokenError{
			ChannelID: channelID,
			Reason:    reason,
			Err:       errors.New(heldErrFrame),
		}
	}

	// 空流：上游正常结束但一个有效内容块都没发，视同渠道失败。
	// 此时客户端尚未收到任何数据，返回可透明重试的错误，触发换渠道重试，
	// 而不是把空 200 返回给客户端。
	//
	// 判据只能是「零块」，不能掺入对累计字节数的阈值判断。累计字节数衡量的是
	// 整个 SSE JSON 信封的长度，不是模型产出的内容长度，两者在短回复下无法
	// 区分：`{"candidates":[{"content":{"role":"model","parts":[{"text":"Hi"}]}}]}`
	// 是 60 字节的合法内容，而 `{"candidates":[{"content":{"role":"model","parts":[{}]}}],"usageMetadata":{}}`
	// 是 66 字节的零内容帧。任何固定阈值都会把阈值之下的合法短回复判成空流，
	// 让客户端拿到 502 并烧光整轮换渠道重试预算。
	if info.StreamStatus.IsNormalEnd() && !info.StreamStatus.HasErrors() && isEmptyStreamResult() {
		logger.LogError(c, fmt.Sprintf("空流：渠道 #%d 正常结束但零有效内容（收到块=%d, 下发块=%d, 字节=%d），触发换渠道重试",
			channelID, info.ReceivedResponseCount, deliveredFrames.Load(), info.ReceivedContentBytes))
		return &loadbalancer.EmptyStreamError{ChannelID: channelID}
	}

	// 流中断判断：
	// 1. 客户端主动断开除外，不视为上游错误。
	// 2. 非正常结束（scanner_error、timeout、panic）均为流中断（无论是首字节前还是传输中途）。
	// 3. handler 异常终止（handler_stop 且有非客户端 end_error）。
	// 4. 首字节前/未交付任何可见内容时出现错误（(deliveredFrames == 0 || ReceivedVisibleContentBytes == 0) && hasErrors）。
	//
	// 注意这里不能用 IsUpstreamStreamFault()：那个判据回答的是「该不该给这次尝试
	// 记一次渠道失败」，而这里回答的是「该不该把一个已经正常收尾的流升级成可重试
	// 的渠道错误」。两者宽窄不同——图片中继会把上游错误事件作为数据帧内联交付后
	// 正常 EOF 收尾（soft_errors=1, received>0），那是成功路径，不该重试。
	streamBroken := false
	if !isClientGone {
		if !info.StreamStatus.IsNormalEnd() {
			// scanner 错误、超时、panic 等异常中断
			streamBroken = true
		} else if endReason, endErr := info.StreamStatus.EndState(); endReason == relaycommon.StreamEndReasonHandlerStop && endErr != nil {
			// handler 主动停止且携带错误
			streamBroken = true
		} else if deliveredFrames.Load() == 0 && info.StreamStatus.HasErrors() {
			// 首块未交付即发生错误
			streamBroken = true
		}
	}

	if streamBroken {
		endReason := info.StreamStatus.Summary()
		_, endErr := info.StreamStatus.EndState()
		// 已交付可见内容时 controller 的 response_committed 闸门必然 Stop，不会
		// 换渠道；日志必须如实分叉，否则排障会把「内容已出、连接中途断」误读成
		// 「重试过了仍然失败」，在事故复盘里制造一条不存在的重试记录。
		if streamBreakCanRetry(info) {
			logger.LogError(c, fmt.Sprintf("流中断：渠道 #%d 传输异常中断（%s, 收到块=%d, 下发块=%d, 字节=%d），未交付可见内容，触发换渠道重试并熔断",
				channelID, endReason, info.ReceivedResponseCount, deliveredFrames.Load(), info.ReceivedContentBytes))
		} else {
			logger.LogError(c, fmt.Sprintf("流中断：渠道 #%d 传输异常中断（%s, 收到块=%d, 下发块=%d, 字节=%d, 提交时可见字节=%d），已向客户端交付可见内容，不可透明重试，按截断收尾并熔断",
				channelID, endReason, info.ReceivedResponseCount, deliveredFrames.Load(), info.ReceivedContentBytes, info.ReceivedVisibleContentBytes))
		}
		return &loadbalancer.StreamBrokenError{ChannelID: channelID, Reason: endReason, Err: endErr}
	}
	return nil
}

// streamBreakCanRetry 报告一次断流收尾还能不能在同一连接上换渠道。
//
// 判据必须与 service.isStreamContentCommitted（即 DecideRelayRetry 的
// response_committed 闸门）同源：客户端是否已收到**可见**内容。结构帧
// （role-only delta、message_start、usage 记账帧）虽然写给了客户端，但不算
// 内容，闸门仍允许换渠道；一旦有可见内容落地，controller 必然 Stop。
// 日志用这个判据分叉，才不会许诺一个 controller 不会执行的重试。
func streamBreakCanRetry(info *relaycommon.RelayInfo) bool {
	if info == nil {
		return true
	}
	return info.ReceivedVisibleContentBytes == 0
}

func upstreamHeldFrameReason(preview string) string {
	if strings.Contains(preview, UpstreamSentinelIDMarkerIP) ||
		strings.Contains(preview, UpstreamSentinelIDMarkerKey) {
		return "upstream_sentinel_frame"
	}
	return "upstream_error_frame"
}

// shouldFlushHeldPrefix 判断扫描器收尾时是否把扣留的结构帧前缀按原序放行。
//
// 放行只发生在「传输层干净收尾且没有失败证据，且已满足协议终止条件」时：
//   - 若协议不要求显式终止事件（!ExpectsTerminal），收到 [DONE] 或干净 EOF
//     均可放行；
//   - 若协议要求显式终止事件（RequireTerminal：OpenAI/Claude/Gemini/Responses 等），
//     即使上游随后补了一句 data: [DONE]，只要扣留前缀里既没有任何可见内容、也没出现
//     任何终止标识（finish_reason / stop_reason / finishReason / message_stop /
//     response.completed 等），就说明这是一条「上游失败后合成 usage 尾帧 + [DONE] 的
//     伪 200 空流」（实证于 #537 glm-5.3-flash / #509 deepseek-v4-flash），绝不能放行
//     触发 fake-200 扣费，必须整体丢弃让 deliveredFrames==0 触发 EmptyStreamError 换渠道重试。
//
// 只要出现错误帧、扫描错误、客户端断开或缺少终止事件，前缀就整体丢弃——客户端
// 一个字节都没收到，这条连接尚未提交，controller 可以在同一连接上透明换渠道。
func shouldFlushHeldPrefix(ctx context.Context, info *relaycommon.RelayInfo, heldErrFrame string, heldPrefix []string) bool {
	if len(heldPrefix) == 0 || heldErrFrame != "" {
		return false
	}
	if info == nil || info.StreamStatus == nil || ctx.Err() != nil {
		return false
	}
	if info.StreamStatus.IsClientAbort() || info.StreamStatus.HasErrors() {
		return false
	}
	switch info.StreamStatus.EndReasonValue() {
	case relaycommon.StreamEndReasonDone, relaycommon.StreamEndReasonEOF:
		return !info.StreamStatus.ExpectsTerminal() || heldPrefixHasTerminalEvent(heldPrefix)
	}
	return false
}

// heldPrefixHasTerminalEvent 检查扣留前缀里是否已经出现协议终止事件。
// 终止事件可能在 handler 收到前就被扣留，此时不能只看 StreamStatus 的完成标记。
func heldPrefixHasTerminalEvent(heldPrefix []string) bool {
	for _, frame := range heldPrefix {
		if frameHasTerminalEvent(frame) {
			return true
		}
	}
	return false
}

func frameHasTerminalEvent(frame string) bool {
	trimmed := strings.TrimSpace(frame)
	if !strings.HasPrefix(trimmed, "{") {
		return false
	}
	switch typedFrameName(trimmed) {
	case "message_stop", "response.completed", "response.failed", "response.incomplete":
		return true
	}
	return hasNonEmptyField(trimmed, "finish_reason") ||
		hasNonEmptyField(trimmed, "stop_reason") ||
		hasNonEmptyField(trimmed, "finishReason")
}

// shouldHoldStructuralPrefix 判断本次中继是否适用「结构帧前缀扣留」。
//
// 图片与音频中继把上游错误事件当作内联载荷交付给客户端（正常 EOF 收尾即成功
// 路径，见下方流中断判定注释），扣留这些帧会改变既有语义，因此只对文本类中继
// 启用。文本类中继里错误帧一律是「本次尝试失败」的信号，扣留后由扫描器收尾时
// 归因并换渠道。
func shouldHoldStructuralPrefix(info *relaycommon.RelayInfo) bool {
	if info == nil {
		return false
	}
	switch info.RelayMode {
	case relayconstant.RelayModeImagesGenerations, relayconstant.RelayModeImagesEdits,
		relayconstant.RelayModeAudioSpeech, relayconstant.RelayModeAudioTranscription,
		relayconstant.RelayModeAudioTranslation:
		return false
	}
	return true
}

// teardownOwnedByUs 判断 scanner 退出时的读错误是否由我们自己的收尾动作造成。
//
// 我们会在三种时机主动关闭上游 body 来解除 scanner 阻塞：客户端断开、首字超时
// 定时器到期、数据 handler 判定流已结束（Done/Stop）或 ping 写失败。这几种都
// 不是上游传输故障，读错误只是关闭 body 的必然反应。
func teardownOwnedByUs(c *gin.Context, info *relaycommon.RelayInfo) bool {
	if info != nil && info.StreamStatus != nil {
		switch info.StreamStatus.EndReasonValue() {
		case relaycommon.StreamEndReasonClientGone,
			relaycommon.StreamEndReasonTimeout,
			relaycommon.StreamEndReasonHandlerStop,
			relaycommon.StreamEndReasonDone,
			relaycommon.StreamEndReasonPingFail:
			return true
		}
	}
	return c != nil && c.Request != nil && c.Request.Context().Err() != nil
}

// ToNewAPIError 将 StreamScannerHandler 返回的错误转换为 *types.NewAPIError。
// TTFT 超时错误会被标记为可重试，触发 controller 层的换渠道重试。
// 由于超时发生在首字节之前，客户端尚未收到任何数据，重试对客户端透明。
func ToNewAPIError(err error) *types.NewAPIError {
	if err == nil {
		return nil
	}
	if ttftErr, ok := err.(*loadbalancer.TTFTTimeoutError); ok {
		return types.NewErrorWithStatusCode(
			ttftErr,
			types.ErrorCodeChannelResponseTimeExceeded,
			http.StatusGatewayTimeout,
		)
	}
	// 空流：上游返回了空内容，视同 502 渠道失败，触发换渠道重试并计入熔断。
	if emptyErr, ok := err.(*loadbalancer.EmptyStreamError); ok {
		return types.NewErrorWithStatusCode(
			emptyErr,
			types.ErrorCodeBadResponseBody,
			http.StatusBadGateway,
		)
	}
	// 流中断：上游在首字节前断开，视同 502 渠道失败，触发换渠道重试并计入熔断。
	if brokenErr, ok := err.(*loadbalancer.StreamBrokenError); ok {
		return types.NewErrorWithStatusCode(
			brokenErr,
			types.ErrorCodeBadResponseBody,
			http.StatusBadGateway,
		)
	}
	return types.NewError(err, types.ErrorCodeBadResponseBody)
}
