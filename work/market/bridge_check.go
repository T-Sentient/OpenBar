package market

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"

	"candle/lang"
)

// BridgeStep is one thing Check looked at: whether it is as the protocol has
// it, and what was found.
type BridgeStep struct {
	OK   bool
	Text string
}

// bridgeListen is how long Check waits for a stream to say something
// (overridable in tests).
var bridgeListen = 5 * time.Second

// Check goes through the protocol with the bridge as the chart, the search
// and the watchlist would, for who writes one: the first thing wrong in each
// part, in words. It stops where the rest needs what failed.
func (b *Bridge) Check(ctx context.Context) (out []BridgeStep) {
	pass := func(text string) { out = append(out, BridgeStep{true, text}) }
	fail := func(text string) { out = append(out, BridgeStep{false, text}) }
	if err := b.Load(ctx); err != nil {
		fail(err.Error())
		return out
	}
	info := b.Info()
	pass(lang.F("已连上 %s，周期 %s", info.Name, strings.Join(info.Intervals, ", ")))

	list := b.Markets()
	if info.Search {
		var err error
		if list, err = b.Search(ctx, "A"); err != nil {
			fail(err.Error())
			return out
		}
	}
	if len(list) == 0 {
		fail(lang.T("/v1/symbols 没有给出品种，K 线没法测"))
		return out
	}
	if info.Search {
		pass(lang.F("搜索 A 找到 %d 个品种", len(list)))
	} else {
		pass(lang.F("%d 个品种", len(list)))
	}

	code, ok := b.checkBars(ctx, list, pass, fail)
	if !ok {
		return out
	}
	for _, s := range []struct {
		name, label, path string
		q                 url.Values
		read              func([]byte) error
	}{
		{"bars", "K 线推送", barsPath, url.Values{"symbol": {code}, "interval": {info.Intervals[0]}}, func(data []byte) error {
			_, _, err := bridgeBar(data)
			return err
		}},
		{"quotes", "报价推送", quotesPath, url.Values{"symbols": {code}}, func(data []byte) error {
			var q bridgeQuote
			err := json.Unmarshal(data, &q)
			if err == nil && (q.Symbol != code || q.Price == 0) {
				err = errors.New(lang.F("要有 symbol（%s）和 price", code))
			}
			return err
		}},
	} {
		label := lang.T(s.label)
		if !slices.Contains(info.Streams, s.name) {
			pass(lang.F("%s：没有声明，每 %d 秒问一次", label, int(info.Poll)))
			continue
		}
		c, err := b.dial(ctx, s.path, s.q)
		if err != nil {
			fail(lang.F("%s：%s", label, err))
			continue
		}
		heard, wait := false, time.Now().Add(bridgeListen)
		lctx, cancel := context.WithDeadline(ctx, wait)
		err = b.follow(lctx, c, func(data []byte) error {
			heard = true
			if err := s.read(data); err != nil {
				return err
			}
			return context.Canceled
		})
		quiet := lctx.Err() != nil && !heard
		cancel()
		switch {
		case quiet:
			pass(lang.F("%s：已连上，%d 秒内没有新数据（休市时正常）", label, int(bridgeListen.Seconds())))
		case heard && errors.Is(err, context.Canceled):
			pass(lang.F("%s：正常", label))
		case err == nil:
			fail(lang.F("%s：连上就被关掉了", label))
		default:
			fail(lang.F("%s：%s", label, err))
		}
	}
	return out
}

// checkBars looks at the bars of the first of list's first three that has
// any, and at the page before them, and says which that is.
func (b *Bridge) checkBars(ctx context.Context, list []Instrument, pass, fail func(string)) (code string, ok bool) {
	intervals := b.Info().Intervals
	interval := intervals[len(intervals)-1]
	if slices.Contains(intervals, "1d") {
		interval = "1d"
	}
	for _, in := range list[:min(3, len(list))] {
		name := in.Code + " " + interval
		rows, err := b.rows(ctx, in.Code, interval, 0, 100)
		if err != nil {
			fail(lang.F("%s 的 K 线：%s", name, err))
			return "", false
		}
		if len(rows) == 0 {
			continue
		}
		bars, bad := bridgeBars(rows)
		if bad != nil {
			fail(lang.F("%s 的 K 线：%s", name, bad))
			return "", false
		}
		end := bars[0].T - 1
		older, err := b.rows(ctx, in.Code, interval, end, 100)
		if err != nil {
			fail(lang.F("%s 更早的 K 线：%s", name, err))
			return "", false
		}
		if slices.ContainsFunc(older, func(r []float64) bool { return len(r) > 0 && r[0] > float64(end) }) {
			fail(lang.F("%s 更早的 K 线：给了晚于 end 的，历史翻不下去", name))
			return "", false
		}
		if _, bad := bridgeBars(older); bad != nil {
			fail(lang.F("%s 更早的 K 线：%s", name, bad))
			return "", false
		}
		pass(lang.F("%s 的 K 线正常，最新一根 %s UTC", name, time.UnixMilli(bars[len(bars)-1].T).UTC().Format("2006-01-02 15:04")))
		return in.Code, true
	}
	fail(lang.F("前几个品种都没有 %s 的 K 线", interval))
	return "", false
}
