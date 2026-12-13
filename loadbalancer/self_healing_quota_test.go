package loadbalancer

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/dengyie/apihub/relaykit/types"
)

// 生产实锤文案（2026-11-20 排查取证）：
// #394 joystar 429 / #374 1tim 403 / #121 zcode-hub 503（必须不命中）。
func TestParseSelfHealingQuotaReset(t *testing.T) {
	now := time.Date(2026, 11, 20, 18, 0, 0, 0, time.UTC) // 上海 02:00 次日凌晨已过

	t.Run("joystar Moscow midnight", func(t *testing.T) {
		err := types.NewErrorWithStatusCode(errors.New("The shared daily limit for the free models is exhausted (10,000,000 tokens across all free models combined). The limit resets at 00:00 Moscow time."), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
		got, ok := ParseSelfHealingQuotaReset(err, now)
		if !ok {
			t.Fatal("expected parse ok")
		}
		moscow, _ := time.LoadLocation("Europe/Moscow")
		want := time.Date(2026, 11, 21, 0, 0, 0, 0, moscow)
		if !got.Equal(want) {
			t.Fatalf("got %v want %v", got, want)
		}
		// 上海视角 = 05:00 次日：不能解析成上海 0 点（已过期→顺延一天会错 19h）
		if got.Sub(now) > 24*time.Hour || got.Sub(now) < time.Hour {
			t.Fatalf("unreasonable distance from now: %v", got.Sub(now))
		}
	})

	t.Run("1tim Chinese midnight reset", func(t *testing.T) {
		err := types.NewErrorWithStatusCode(errors.New("DeepSeek共享池额度没啦，去用奇怪版分组，当前额度剩余0，可以去网站查看共享池详细，明天凌晨0点自动重置，佬们蹬太狠了，去 QQ 群求求站长加一点吧"), types.ErrorCodeBadResponseBody, http.StatusForbidden)
		got, ok := ParseSelfHealingQuotaReset(err, now)
		if !ok {
			t.Fatal("expected parse ok")
		}
		sh := shanghaiLoc()
		want := time.Date(2026, 11, 22, 0, 0, 0, 0, sh) // now=上海 11-21 02:00（已过当天 0 点），文案「明天凌晨0点」= 11-22 00:00
		if !got.Equal(want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})

	t.Run("121 transient mixed wording must NOT parse", func(t *testing.T) {
		err := types.NewErrorWithStatusCode(errors.New("所有账号均不可用、额度已用完或并发已满，请在后台检查账号状态"), types.ErrorCodeBadResponseBody, http.StatusServiceUnavailable)
		if _, ok := ParseSelfHealingQuotaReset(err, now); ok {
			t.Fatal("transient mixed wording must not be treated as self-healing daily reset")
		}
		if IsSelfHealingQuotaError(err) {
			t.Fatal("IsSelfHealingQuotaError must not match transient mixed wording (#121)")
		}
	})

	t.Run("unknown city falls back", func(t *testing.T) {
		err := types.NewErrorWithStatusCode(errors.New("The limit resets at 00:00 Atlantis time."), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
		if _, ok := ParseSelfHealingQuotaReset(err, now); ok {
			t.Fatal("unknown city must return false so caller uses fixed fallback")
		}
	})

	t.Run("ch42 dated UTC format", func(t *testing.T) {
		nowD := time.Date(2026, 12, 13, 8, 30, 0, 0, time.UTC)
		err := types.NewErrorWithStatusCode(errors.New("Daily usage limit exceeded: at most 1 pt per day (Beijing time) for this key. It resets at 2026-12-13 16:00 UTC (2026-12-14 00:00 UTC+8)."), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
		got, ok := ParseSelfHealingQuotaReset(err, nowD)
		if !ok {
			t.Fatal("expected parse ok for #42 dated UTC format")
		}
		want := time.Date(2026, 12, 13, 16, 0, 0, 0, time.UTC)
		if !got.Equal(want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})

	t.Run("bare HH:MM UTC without time suffix", func(t *testing.T) {
		nowD := time.Date(2026, 12, 13, 8, 30, 0, 0, time.UTC)
		err := types.NewErrorWithStatusCode(errors.New("Daily limit exhausted. It will reset at 05:00 UTC."), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
		got, ok := ParseSelfHealingQuotaReset(err, nowD)
		if !ok {
			t.Fatal("expected parse ok for bare HH:MM UTC")
		}
		want := time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC)
		if !got.Equal(want) {
			t.Fatalf("got %v want %v", got, want)
		}
	})

	t.Run("dated reset boundaries return false", func(t *testing.T) {
		nowD := time.Date(2026, 12, 13, 17, 0, 0, 0, time.UTC)
		cases := []string{
			"It resets at 2026-12-13 16:00 UTC", // past
			"It resets at 2026-02-31 16:00 UTC", // invalid calendar date
			"It resets at 2099-12-13 16:00 UTC", // far future (>7d)
		}
		for _, msg := range cases {
			err := types.NewErrorWithStatusCode(errors.New(msg), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
			if got, ok := ParseSelfHealingQuotaReset(err, nowD); ok {
				t.Fatalf("expected false for %q, got %v", msg, got)
			}
		}
	})

	t.Run("explicit UTC/GMT numeric offsets parse exact instant", func(t *testing.T) {
		nowD := time.Date(2026, 12, 13, 8, 30, 0, 0, time.UTC)
		cases := []struct {
			name string
			msg  string
			want time.Time
		}{
			{
				name: "dated UTC+8",
				msg:  "Daily usage limit exceeded. It resets at 2026-12-14 00:00 UTC+8.",
				want: time.Date(2026, 12, 13, 16, 0, 0, 0, time.UTC),
			},
			{
				name: "dated GMT+8",
				msg:  "It resets at 2026-12-14 00:00 GMT+8.",
				want: time.Date(2026, 12, 13, 16, 0, 0, 0, time.UTC),
			},
			{
				name: "dated UTC-5",
				msg:  "It resets at 2026-12-14 00:00 UTC-5",
				want: time.Date(2026, 12, 14, 5, 0, 0, 0, time.UTC),
			},
			{
				name: "dated UTC+05:30",
				msg:  "It resets at 2026-12-14 00:00 UTC+05:30.",
				want: time.Date(2026, 12, 13, 18, 30, 0, 0, time.UTC),
			},
			{
				name: "dated UTC-03:30",
				msg:  "It resets at 2026-12-14 00:00 UTC-03:30.",
				want: time.Date(2026, 12, 14, 3, 30, 0, 0, time.UTC),
			},
			{
				name: "undated HH:MM UTC+8",
				msg:  "Daily limit exhausted. It resets at 00:00 UTC+8.",
				want: time.Date(2026, 12, 13, 16, 0, 0, 0, time.UTC),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := types.NewErrorWithStatusCode(errors.New(tc.msg), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
				got, ok := ParseSelfHealingQuotaReset(err, nowD)
				if !ok {
					t.Fatalf("expected parse ok for %q", tc.msg)
				}
				if !got.Equal(tc.want) {
					t.Fatalf("got %v want %v", got.UTC(), tc.want.UTC())
				}
			})
		}

		// 2026-12-13 16:00 UTC+8 = 08:00 UTC，在 now=09:00 UTC 时已过期；若被 \b 截断成 UTC 则会误判成 16:00 UTC
		pastErr := types.NewErrorWithStatusCode(errors.New("It resets at 2026-12-13 16:00 UTC+8."), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
		if got, ok := ParseSelfHealingQuotaReset(pastErr, time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)); ok {
			t.Fatalf("expected false for past UTC+8 timestamp, got %v", got)
		}
	})

	t.Run("malformed or unsupported offsets return false", func(t *testing.T) {
		nowD := time.Date(2026, 12, 13, 8, 30, 0, 0, time.UTC)
		cases := []string{
			"It resets at 2026-12-14 00:00 UTC+99.",
			"It resets at 2026-12-14 00:00 UTC+8:99.",
			"It resets at 2026-12-14 00:00 UTC+14:30.",
			"It resets at 2026-12-14 00:00 UTC-12:30.",
			"It resets at 2026-12-14 00:00 Moscow+3.",
			"It resets at 2026-12-14 00:00 UTC+8x.",
			"It resets at 2026-12-14 00:00 UTC+.",
			"It resets at 00:00 UTC+99.",
		}
		for _, msg := range cases {
			err := types.NewErrorWithStatusCode(errors.New(msg), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
			if got, ok := ParseSelfHealingQuotaReset(err, nowD); ok {
				t.Fatalf("expected false for %q, got %v", msg, got)
			}
		}
	})

	t.Run("midnight skew grace window and Chinese hour bounds", func(t *testing.T) {
		nowSkewUTC := time.Date(2026, 12, 14, 0, 0, 5, 0, time.UTC)
		errUTC := types.NewErrorWithStatusCode(errors.New("It resets at 00:00 UTC."), types.ErrorCodeBadResponseBody, http.StatusTooManyRequests)
		got, ok := ParseSelfHealingQuotaReset(errUTC, nowSkewUTC)
		if !ok || !got.Equal(nowSkewUTC.Add(2*time.Minute)) {
			t.Fatalf("expected 2m skew grace within 5m after 00:00 UTC, got (%v, %v)", got, ok)
		}

		nowAfterGrace := time.Date(2026, 12, 14, 0, 6, 0, 0, time.UTC)
		got, ok = ParseSelfHealingQuotaReset(errUTC, nowAfterGrace)
		wantNextDay := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
		if !ok || !got.Equal(wantNextDay) {
			t.Fatalf("expected next day after 5m grace, got (%v, %v)", got, ok)
		}

		sh := shanghaiLoc()
		nowSkewCN := time.Date(2026, 12, 14, 0, 2, 0, 0, sh)
		errSameDayCN := types.NewErrorWithStatusCode(errors.New("当前额度用完，凌晨0点自动重置"), types.ErrorCodeBadResponseBody, http.StatusForbidden)
		got, ok = ParseSelfHealingQuotaReset(errSameDayCN, nowSkewCN)
		if !ok || !got.Equal(nowSkewCN.Add(2*time.Minute)) {
			t.Fatalf("expected 2m skew grace for same-day Chinese reset, got (%v, %v)", got, ok)
		}

		errTomorrowCN := types.NewErrorWithStatusCode(errors.New("当前额度用完，明天凌晨0点自动重置"), types.ErrorCodeBadResponseBody, http.StatusForbidden)
		got, ok = ParseSelfHealingQuotaReset(errTomorrowCN, nowSkewCN)
		wantTomorrowCN := time.Date(2026, 12, 15, 0, 0, 0, 0, sh)
		if !ok || !got.Equal(wantTomorrowCN) {
			t.Fatalf("explicit 明天 prefix must advance to tomorrow, got (%v, %v)", got, ok)
		}

		for _, invalidCN := range []string{
			"当前额度用完，凌晨99点自动重置",
			"当前额度用完，明天25点重置",
		} {
			errInv := types.NewErrorWithStatusCode(errors.New(invalidCN), types.ErrorCodeBadResponseBody, http.StatusForbidden)
			if got, ok := ParseSelfHealingQuotaReset(errInv, nowSkewCN); ok {
				t.Fatalf("expected false for invalid hour %q, got %v", invalidCN, got)
			}
		}
	})
}

