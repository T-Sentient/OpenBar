package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// ownBridge is a bridge with a year of an Indian share's hours and days, a few
// to a page. What it says of itself is info; spoil changes an answer's rows.
type ownBridge struct {
	info   string
	page   int
	spoil  func([][]float64) [][]float64
	busy   atomic.Int32 // answers of 429 left
	pushed string       // what its streams say
	asked  atomic.Int32 // for bars
}

const ownBridgeInfo = `{"protocol":1,"name":"Fake Kite","intervals":["1d","1h"],"poll":1,"delay":15,
	"timezone":"Asia/Kolkata","session_open":"09:15","session_close":"15:30","currency":"INR"%s}`

func (f *ownBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	refuse := func(code int, text string) {
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(map[string]string{"error": text})
	}
	switch {
	case r.Header.Get("Authorization") != "Bearer s3cret" || strings.Contains(r.URL.String(), "s3cret"):
		refuse(401, "no")
		return
	case f.busy.Load() > 0:
		f.busy.Add(-1)
		w.Header().Set("Retry-After", "1")
		refuse(429, "slow down")
		return
	}
	switch r.URL.Path {
	case "/v1/info":
		fmt.Fprint(w, f.info)
	case "/v1/symbols":
		fmt.Fprint(w, `{"symbols":[{"code":"RELIANCE","name":"Reliance\n Industries","tick":0.05,"tradingview":"NSE:RELIANCE"},
			{"code":"BTC.P","timezone":"UTC","session_open":"18:00","session_close":"17:00"},{"code":"a,b"},{"code":""}]}`)
	case "/v1/bars":
		f.asked.Add(1)
		if q.Get("symbol") != "RELIANCE" {
			refuse(404, "")
			return
		}
		end, _ := strconv.ParseInt(q.Get("end"), 10, 64)
		limit, _ := strconv.Atoi(q.Get("limit"))
		var rows [][]float64
		loc, _ := time.LoadLocation("Asia/Kolkata")
		for d := time.Date(2026, 6, 1, 9, 15, 0, 0, loc); d.Before(time.Date(2026, 7, 1, 0, 0, 0, 0, loc)); d = d.AddDate(0, 0, 1) {
			hours := map[string]int{"1d": 1, "1h": 7}[q.Get("interval")]
			for h := range hours {
				if t := d.Add(time.Duration(h) * time.Hour).UnixMilli(); d.Weekday()%6 != 0 && (end == 0 || t <= end) {
					rows = append(rows, []float64{float64(t), 10, 31, 1, float64(d.Day()), 5})
				}
			}
		}
		rows = rows[max(len(rows)-min(limit, f.page), 0):]
		if f.spoil != nil && len(rows) > 1 {
			rows = f.spoil(rows)
		}
		json.NewEncoder(w).Encode(map[string]any{"bars": rows})
	case "/v1/stream/bars", "/v1/stream/quotes":
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		if f.pushed != "" {
			c.Write(r.Context(), websocket.MessageText, []byte(f.pushed))
		}
		c.CloseRead(r.Context())
		<-r.Context().Done()
	case "/moved/v1/info":
		http.Redirect(w, r, "/v1/info", http.StatusFound)
	}
}

// The protocol from OpenBar's side: what a bridge lists, its bars whatever the
// size of its pages and whichever sizes it has, its streams or the polling in
// their place, and what of it is not believed.
func TestBridge(t *testing.T) {
	fake := &ownBridge{info: fmt.Sprintf(ownBridgeInfo, ""), page: 4}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	open := func(more string) *Bridge {
		fake.info = fmt.Sprintf(ownBridgeInfo, more)
		return &Bridge{Slug: "kite", Base: srv.URL + "/", Key: "s3cret"}
	}
	const sym = "@kite:RELIANCE"
	b := open("")
	fake.busy.Store(1) // asked again once its Retry-After is over
	at := func(t int64) string { return time.UnixMilli(t).In(b.day.Loc).Format("01-02 15:04") }

	bars, err := b.Klines(ctx, sym, "1d", 0, 1000)
	if err != nil || len(bars) != 22 || at(bars[0].T) != "06-01 09:15" || at(bars[21].T) != "06-30 09:15" {
		t.Fatalf("a month of days by fours: %d, %v", len(bars), err)
	}
	if got := b.Markets(); len(got) != 2 || got[0].ID != sym || got[0].Name != "Reliance Industries" || got[0].Tick != 0.05 || got[0].Currency != "INR" || got[1].Spot != 23*time.Hour {
		t.Errorf("markets %+v", got)
	}
	for _, c := range []struct {
		interval string
		n        int
		opens    string
	}{{"4h", 44, "06-30 13:15"}, {"1w", 5, "06-29 09:15"}, {"2d", 11, "06-29 09:15"}, {"1M", 1, "06-01 09:15"}} {
		got, err := b.Klines(ctx, sym, c.interval, 0, 1000)
		if err != nil || len(got) != c.n || at(got[len(got)-1].T) != c.opens {
			t.Errorf("%s: %d, the last at %s, %v; want %+v", c.interval, len(got), at(got[len(got)-1].T), err, c)
		}
	}
	if _, err := b.Klines(ctx, sym, "5m", 0, 10); err == nil || b.HasBars("5m") || !b.HasBars("1M") {
		t.Errorf("five minutes of hours: %v", err)
	}

	// Polled: the day's close before it, for the change.
	errGot := errors.New("got")
	first := func(run func(ctx context.Context, got func()) error) error {
		ctx, stop := context.WithCancelCause(ctx)
		if err := run(ctx, func() { stop(errGot) }); context.Cause(ctx) != errGot {
			return err
		}
		return nil
	}
	var quote Ticker
	watch := func(b *Bridge) error {
		return first(func(ctx context.Context, got func()) error {
			return b.Watch(ctx, []string{sym}, func(q Ticker) { quote = q; got() })
		})
	}
	var bar Bar
	var closed bool
	stream := func(b *Bridge) error {
		return first(func(ctx context.Context, got func()) error {
			return b.Stream(ctx, sym, "1h", func(x Bar, done bool, _ int64) { bar, closed = x, done; got() })
		})
	}
	if err := errors.Join(watch(b), stream(b)); err != nil || quote != (Ticker{Symbol: sym, Open: 29, Last: 30}) || at(bar.T) != "06-30 15:15" {
		t.Errorf("polled %+v, %+v, %v", quote, bar, err)
	}

	// Pushed, and the markets too many to list.
	b = open(`,"streams":["bars","quotes"],"search":true`)
	fake.pushed = `{"symbol":"RELIANCE","price":31,"prev_close":30}`
	before := fake.asked.Load()
	if err := watch(b); err != nil || quote != (Ticker{Symbol: sym, Open: 30, Last: 31}) {
		t.Errorf("pushed %+v, %v", quote, err)
	}
	fake.pushed = `{"bar":[1782812700000,1,3,1,2,9],"closed":true}`
	if err := stream(b); err != nil || bar != (Bar{T: 1782812700000, O: 1, H: 3, L: 1, C: 2, V: 9}) || !closed || fake.asked.Load() != before {
		t.Errorf("pushed %+v %v, %v", bar, closed, err)
	}
	if in, known := b.Market(sym); !known || len(b.Markets()) != 0 || in.Name != "Reliance Industries" {
		t.Errorf("a searched market: %+v", in)
	}

	// 测试连接, all well and with the mistakes a bridge's author makes.
	bridgeListen = 200 * time.Millisecond
	check := func(b *Bridge) string {
		var out []string
		for _, s := range b.Check(ctx) {
			out = append(out, fmt.Sprint(s.OK, " ", s.Text))
		}
		return strings.Join(out, "\n")
	}
	if got := check(b); strings.Count(got, "true") != 4 || !strings.Contains(got, "false 报价推送：要有 symbol") {
		t.Errorf("streams that say a bar:\n%s", got)
	}
	fake.pushed = ""
	if got := check(b); strings.Contains(got, "false") || !strings.Contains(got, "RELIANCE 1d 的 K 线正常，最新一根 2026-06-30 03:45 UTC") {
		t.Errorf("all well:\n%s", got)
	}
	for _, c := range []struct {
		want  string
		spoil func([][]float64) [][]float64
	}{
		{"不是秒", func(r [][]float64) [][]float64 {
			for i := range r {
				r[i][0] /= 1000
			}
			return r
		}},
		{"从旧到新", func(r [][]float64) [][]float64 { slices.Reverse(r); return r }},
		{"最高价或最低价", func(r [][]float64) [][]float64 { r[1][2] = 1; return r }},
	} {
		fake.spoil = c.spoil
		if got := check(open("")); !strings.Contains(got, "false") || !strings.Contains(got, c.want) {
			t.Errorf("want %q:\n%s", c.want, got)
		}
	}
	// A stray bad bar is dropped, as the last of them still is here.
	fake.page = 100
	if bars, err := open("").Klines(ctx, sym, "1d", 0, 22); err != nil || len(bars) != 21 {
		t.Errorf("one bad bar: %d left, %v", len(bars), err)
	}
	fake.spoil = nil

	for _, c := range []struct {
		b    *Bridge
		want string
	}{
		{&Bridge{Slug: "kite"}, "这台电脑没有配置数据源 kite"},
		{&Bridge{Slug: "kite", Base: srv.URL, Key: "wrong"}, "不认这个密钥"},
		{&Bridge{Slug: "kite", Base: srv.URL + "/moved", Key: "s3cret"}, "不跟随"},
		{&Bridge{Slug: "kite", Base: srv.URL + "/none", Key: "s3cret"}, "/v1/info"},
		{&Bridge{Slug: "kite", Base: "http://203.0.113.7", Key: "s3cret"}, "https://"},
		{open(`,"session_open":"9:15"`), "HH:MM"},
	} {
		if err := c.b.Load(ctx); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.b.Base, err, c.want)
		}
	}
	// A name is refused by what it resolves to, as it is connected to.
	if _, err := bridgeHTTP.Get("http://203.0.113.7/"); !errors.Is(err, errBridgePlain) {
		t.Errorf("plain http to a public address: %v", err)
	}
	for addr, ok := range map[string]bool{"http://192.168.1.5:8770": true, "http://100.101.102.103": true, "http://[::1]:1": true, "http://nas.local": true, "https://example.com/kite": true,
		"http://8.8.8.8": false, "https://me:pw@example.com": false, "https://example.com?key=1": false, "ftp://127.0.0.1": false, "127.0.0.1:8770": false} {
		if err := BridgeAddress(addr); (err == nil) != ok {
			t.Errorf("%s: %v", addr, err)
		}
	}
}
