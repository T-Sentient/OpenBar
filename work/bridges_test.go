package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"candle/market"
	"candle/secret"
)

// bridgeApp is an app whose background work runs, and the address of a bridge
// with one share, its key s3cret.
func bridgeApp(t *testing.T, set settings) (*application, string, chan func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer s3cret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/info":
			fmt.Fprint(w, `{"protocol":1,"name":"Zerodha Kite","intervals":["1d"],"timezone":"Asia/Kolkata","session_open":"09:15","session_close":"15:30","currency":"INR"}`)
		case "/v1/symbols":
			fmt.Fprint(w, `{"symbols":[{"code":"RELIANCE","name":"Reliance Industries","tick":0.05,"tradingview":"NSE:RELIANCE"}]}`)
		case "/v1/bars":
			if r.URL.Query().Has("end") {
				fmt.Fprint(w, `{"bars":[]}`)
				return
			}
			day := time.Date(2026, 12, 30, 3, 45, 0, 0, time.UTC)
			fmt.Fprintf(w, `{"bars":[[%d,1280,1290,1275,1285,900],[%d,1286,1295,1284,1290.5,700]]}`, day.UnixMilli(), day.AddDate(0, 0, 1).UnixMilli())
		}
	}))
	t.Cleanup(srv.Close)
	a := testAppFrom(set)
	posts := make(chan func(), 256)
	a.post = func(fn func()) { posts <- func() { fn(); a.publishUI() } }
	a.spawn = func(fn func()) { go fn() }
	t.Cleanup(func() {
		a.park()
		if a.stopWatch != nil {
			a.stopWatch()
		}
	})
	return a, srv.URL, posts
}

// A source of the user's own, from 设置 › 数据源: added, tested, confirmed,
// found in the search, on the chart and quoted in the watchlist. Its address
// and key go nowhere, its market everywhere: on a machine without the source
// the chart says so, a button away from adding it.
func TestCustomDataSource(t *testing.T) {
	const sym = "@zerodha:RELIANCE"
	vault = secret.NewMemory()
	t.Cleanup(func() { vault = nil })
	a, url, posts := bridgeApp(t, defaultSettings())
	a.file = filepath.Join(t.TempDir(), "settings.json")
	tt := newTester(a, true)
	fill := func(tt *ui.Tester, label, text string) {
		t.Helper()
		if err := tt.Focus(label); err != nil {
			t.Fatal(err)
		}
		tt.Key(ui.Cmd, ui.KeyA)
		tt.Type(text)
		tt.Frame()
	}

	a.openBridgeSettings("")
	tt.Frame()
	tt.Frame()
	fill(tt, "数据源短名", "Zerodha!")
	click(t, tt, "添加")
	if !tt.HasText("短名只能用小写字母") || len(a.set.Bridges) != 0 {
		t.Fatalf("took a bad short name: %+v", a.set.Bridges)
	}
	fill(tt, "数据源短名", "zerodha")
	click(t, tt, "添加")
	fill(tt, "zerodha 地址", url)
	checked := func() bool { c := a.bridgeForm.checks["zerodha"]; return c != nil && !c.busy }
	click(t, tt, "测试数据源 zerodha")
	drainPosts(t, posts, checked)
	tt.Frame()
	if !tt.HasText("✗ 数据源 zerodha 不认这个密钥") {
		t.Fatalf("no key: %+v", a.bridgeForm.checks["zerodha"])
	}
	fill(tt, "zerodha 密钥", "s3cret")
	click(t, tt, "测试数据源 zerodha")
	drainPosts(t, posts, checked)
	tt.Frame()
	if !tt.HasText("✓ 已连上 Zerodha Kite，周期 1d") || !tt.HasText("✓ RELIANCE 1d 的 K 线正常") {
		t.Fatalf("the test says %+v", a.bridgeForm.checks["zerodha"])
	}
	shot(t, tt, "bridge-settings")
	click(t, tt, "确认")
	drainPosts(t, posts, func() bool { return a.bridgeName("zerodha") == "Zerodha Kite" })
	kept, _ := vault.Get("bridge-zerodha")
	if data, _ := os.ReadFile(a.file); strings.Contains(string(data), "s3cret") || kept != "s3cret" || loadSettings(a.file).Bridges[0].Key != "s3cret" || a.set.Bridges[0].Key != "s3cret" {
		t.Error("the key is not in the vault alone")
	}

	a.set.SearchExchange = "@zerodha"
	a.openSymSearch("nse:reliance")
	tt.Frame()
	tt.Frame()
	if !tt.HasText("Reliance Industries") || !tt.HasText("Zerodha Kite") || len(a.visibleSearchHits) != 1 {
		t.Fatalf("the search shows %v", a.visibleSearchHits)
	}
	shot(t, tt, "bridge-search")
	a.watch(sym)
	a.choose(sym)
	drainPosts(t, posts, func() bool { return len(a.bars) == 2 && a.quotes[sym].Last > 0 })
	if a.interval != "1d" || a.quotes[sym] != (market.Ticker{Symbol: sym, Open: 1285, Last: 1290.5}) {
		t.Errorf("%s, quoted %+v", a.interval, a.quotes[sym])
	}
	if got := []any{a.venue(sym), a.after(sym), a.tick(sym), a.priceDecimals(sym, 1), a.feedMeta(sym).Source, a.kindTag(sym), a.newsQuery(sym)}; !slices.Equal(got,
		[]any{"Zerodha Kite · INR", " Reliance Industries", 0.05, 2, "Zerodha Kite", "自定义", "RELIANCE.NS"}) {
		t.Errorf("shown as %v", got)
	}
	if s := a.sectionOrder(); s[len(s)-1] != (watchSection{"@zerodha", "Zerodha Kite"}) || !a.schedule().Active() {
		t.Errorf("sections %v", s)
	}

	tt.Frame()
	shot(t, tt, "bridge-chart")

	data, err := a.bundle(time.Now())
	if err != nil || strings.Contains(string(data), url) || strings.Contains(string(data), "s3cret") || !strings.Contains(string(data), sym) {
		t.Fatalf("the setup for another machine: %v", err)
	}
	items, _ := syncItems(a.current())
	for key, v := range items {
		if strings.Contains(string(v), url) || strings.Contains(string(v), "s3cret") {
			t.Errorf("synced in %s", key)
		}
	}

	b, set, err := parseBundle(data)
	if err != nil {
		t.Fatal(err)
	}
	other, _, otherPosts := bridgeApp(t, defaultSettings())
	if err := other.takeBundle(b, set); err != nil {
		t.Fatal(err)
	}
	drainPosts(t, otherPosts, func() bool { return other.err != "" })
	ot := newTester(other, false)
	if !ot.HasText("这台电脑没有配置数据源 zerodha") {
		t.Fatalf("the chart says %q", other.err)
	}
	shot(t, ot, "bridge-missing")
	click(t, ot, "打开数据源设置")
	click(t, ot, "添加")
	if len(other.set.Bridges) != 1 || other.set.Bridges[0].Slug != "zerodha" {
		t.Errorf("one click adds %+v", other.set.Bridges)
	}
	click(t, ot, "取消")
	if len(other.set.Bridges) != 0 {
		t.Error("取消 kept it")
	}
}
