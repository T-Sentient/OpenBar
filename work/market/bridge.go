package market

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coder/websocket"

	"candle/lang"
)

// A Bridge reads a data source of the user's own: a program of theirs, on
// this computer or another, that answers OpenBar's bridge protocol
// (docs/custom-bridge.md). Its markets are named "@zerodha:RELIANCE". What it
// answers is not trusted: its size is limited, and bars that cannot be are
// dropped. What it said of itself and its markets is kept here, asked for
// before the first bars.
type Bridge struct {
	Slug   string // its short name, which its markets go by
	Base   string // its address; "", this computer has no source by that name
	Key    string // sent as Authorization: Bearer
	Loaded func() // called, on any goroutine, as more of its markets are known

	loading sync.Mutex // held while it is asked for what it has
	loads   int        // how many times it has told

	mu     sync.RWMutex
	info   BridgeInfo
	day    Instrument // the session its markets keep unless they say otherwise
	list   []Instrument
	byCode map[string]Instrument
}

var _ Feed = (*Bridge)(nil)

// BridgeInfo is what a bridge says of itself, GET /v1/info; its bar sizes
// shortest first.
type BridgeInfo struct {
	Protocol  int      `json:"protocol"`
	Name      string   `json:"name"`
	Intervals []string `json:"intervals"`
	Streams   []string `json:"streams"`
	Search    bool     `json:"search"` // too many markets to list: asked by ?q=
	Poll      float64  `json:"poll"`   // seconds between two questions without a stream
	Delay     float64  `json:"delay"`  // minutes its prices come late
	bridgeSession
}

// bridgeSession is when a market trades, as local history's instrument.json
// says it. A close no later than the open is the next day's.
type bridgeSession struct {
	Timezone string `json:"timezone"`
	Open     string `json:"session_open"`
	Close    string `json:"session_close"`
	Currency string `json:"currency"`
}

const (
	bridgeProtocol = 1
	bridgeMost     = 16 << 20 // the most bytes of an answer
	bridgePage     = 5000     // the most bars asked for at once
	// BridgeQuotes is the most markets one stream of quotes follows.
	BridgeQuotes = 200
)

// IsBridge is whether OpenBar's name for a market is one of a data source of
// the user's own: "@zerodha:RELIANCE", the source's short name and its code
// for the market. No other market's name begins with @.
func IsBridge(id string) bool { return strings.HasPrefix(id, "@") }

// BridgeSlug is the short name of the source a market is from: "zerodha".
func BridgeSlug(id string) string {
	slug, _, _ := strings.Cut(strings.TrimPrefix(id, "@"), ":")
	return slug
}

var bridgeSlug = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,19}$`)

// BridgeSlugOK is whether s can be a source's short name.
func BridgeSlugOK(s string) bool { return bridgeSlug.MatchString(s) }

// bridgeOf is what the name of a bridge's market alone tells: its code. Until
// the bridge says otherwise it trades round the clock, its day UTC's.
func bridgeOf(id string) (Instrument, bool) {
	_, code, _ := strings.Cut(id, ":")
	if !IsBridge(id) || code == "" {
		return Instrument{}, false
	}
	return Instrument{ID: id, Code: code, Loc: time.UTC, Closes: 24 * time.Hour}, true
}

var errBridgePlain = errors.New("公网地址必须用 https://：http 会把密钥和行情明文送出去。本机、局域网和 Tailscale 可以用 http://")

// BridgeAddress is why addr cannot be a bridge's, nil when it can. Plain http
// stays on this computer, its network and Tailscale's: an address is refused
// here, a name as it is connected to, whatever it resolves to by then.
func BridgeAddress(addr string) error {
	u, err := url.Parse(addr)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New(lang.T("地址要写成 http://127.0.0.1:8770 或 https://example.com 这样，不带用户名和参数"))
	}
	if ip, err := netip.ParseAddr(u.Hostname()); err == nil && u.Scheme == "http" && !ownNetwork(ip) {
		return errors.New(lang.T(errBridgePlain.Error()))
	}
	return nil
}

var tailscale = netip.MustParsePrefix("100.64.0.0/10")

// ownNetwork is whether ip is this computer, or on its network or Tailscale's.
func ownNetwork(ip netip.Addr) bool {
	ip = ip.Unmap()
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || tailscale.Contains(ip)
}

// bridgeProxy is Proxy but for a host on the user's own network, which is
// reached directly.
func bridgeProxy(req *http.Request) (*url.URL, error) {
	host := req.URL.Hostname()
	ip, err := netip.ParseAddr(host)
	if err == nil && ownNetwork(ip) || err != nil && (!strings.Contains(host, ".") || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".ts.net")) {
		return nil, nil
	}
	return Proxy(req)
}

// A bridge over http is connected to directly, and only on the user's own
// network. Neither client follows a redirect, which would take the key along.
var bridgeHTTP, bridgeHTTPS = func() (plain, secure *http.Client) {
	client := func(tr *http.Transport) *http.Client {
		return &http.Client{Transport: tr, Timeout: 30 * time.Second, // of a stream, its handshake alone
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	own := net.Dialer{Timeout: 10 * time.Second, Control: func(_, address string, _ syscall.RawConn) error {
		if to, err := netip.ParseAddrPort(address); err != nil || !ownNetwork(to.Addr()) {
			return errBridgePlain
		}
		return nil
	}}
	return client(&http.Transport{DialContext: own.DialContext, IdleConnTimeout: time.Minute}),
		client(&http.Transport{Proxy: bridgeProxy, ForceAttemptHTTP2: true, TLSHandshakeTimeout: 10 * time.Second, IdleConnTimeout: time.Minute})
}()

// request is where path of the bridge is, and what asks there.
func (b *Bridge) request(path string, q url.Values) (string, http.Header, *http.Client, error) {
	if b.Base == "" {
		return "", nil, nil, errors.New(lang.F("这台电脑没有配置数据源 %s", b.Slug))
	}
	if err := BridgeAddress(b.Base); err != nil {
		return "", nil, nil, err
	}
	head := http.Header{}
	if b.Key != "" {
		head.Set("Authorization", "Bearer "+b.Key)
	}
	u := strings.TrimRight(b.Base, "/") + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	if strings.HasPrefix(u, "https:") {
		return u, head, bridgeHTTPS, nil
	}
	return u, head, bridgeHTTP, nil
}

// get reads the bridge's answer at path into out. One that says to come back
// within half a minute is asked again then.
func (b *Bridge) get(ctx context.Context, path string, q url.Values, out any) error {
	u, head, client, err := b.request(path, q)
	if err != nil {
		return err
	}
	var pause pollDelay
	for try := 0; ; try++ {
		body, err := b.ask(ctx, client, u, head, path)
		if err == nil {
			if err = json.Unmarshal(body, out); err != nil {
				return errors.New(lang.F("数据源 %s 的 %s 不合协议：%s", b.Slug, path, err))
			}
			return nil
		}
		se := (*StatusError)(nil)
		if try == 3 || !errors.As(err, &se) || se.RetryAfter <= 0 || se.RetryAfter > 30*time.Second {
			return err
		}
		if err := pause.wait(ctx, se.RetryAfter); err != nil {
			return err
		}
	}
}

func (b *Bridge) ask(ctx context.Context, client *http.Client, u string, head http.Header, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header = head
	res, err := client.Do(req)
	if err != nil {
		return nil, b.unreached(ctx, err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, bridgeMost+1))
	switch {
	case err != nil:
		return nil, b.unreached(ctx, err)
	case len(body) > bridgeMost:
		return nil, errors.New(lang.F("数据源 %s 的 %s 超过 %d MB", b.Slug, path, bridgeMost>>20))
	case res.StatusCode != http.StatusOK:
		return nil, b.refused(res, body, path)
	}
	return body, nil
}

func (b *Bridge) unreached(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, errBridgePlain) {
		return errors.New(lang.T(errBridgePlain.Error()))
	}
	if ue := (*url.Error)(nil); errors.As(err, &ue) {
		err = ue.Err
	}
	return errors.New(lang.F("连不上数据源 %s：%s", b.Slug, err))
}

// refused is an answer other than 200, in the bridge's own words where it
// has any.
func (b *Bridge) refused(res *http.Response, body []byte, path string) error {
	var said struct {
		Error string `json:"error"`
	}
	json.Unmarshal(body, &said)
	text := plainText(said.Error, 300)
	switch code := res.StatusCode; {
	case code == http.StatusUnauthorized:
		text = lang.F("数据源 %s 不认这个密钥", b.Slug)
	case code >= 300 && code < 400:
		text = lang.F("数据源 %s 要跳转到别的地址，OpenBar 不跟随，请直接填最终的地址", b.Slug)
	case code == http.StatusNotFound && path == "/v1/info":
		text = lang.T("这个地址上没有 OpenBar 桥接：/v1/info 返回 404")
	case text != "":
	case code == http.StatusNotFound:
		text = lang.F("数据源 %s 没有这个品种", b.Slug)
	default:
		text = lang.F("数据源 %s 返回 %s", b.Slug, res.Status)
	}
	return &StatusError{Code: res.StatusCode, Text: text, RetryAfter: retryAfter(res.Header)}
}

// plainText is s, which a bridge sent, as one line of at most n characters.
func plainText(s string, n int) string {
	s = strings.Join(strings.FieldsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || !unicode.IsPrint(r) }), " ")
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}

// on is in with the session s says, its own kept where s is silent.
func (s bridgeSession) on(in Instrument) (Instrument, error) {
	if s.Timezone != "" {
		loc, err := zoneNamed(s.Timezone)
		if err != nil {
			return in, err
		}
		in.Loc = loc
	}
	if s.Open != "" || s.Close != "" {
		opens, err := timeOfDay(s.Open)
		if err != nil {
			return in, err
		}
		closes, err := timeOfDay(s.Close)
		if err != nil {
			return in, err
		}
		in.Opens, in.Closes, in.Spot = opens, closes, 0
		if closes <= opens {
			in.Closes, in.Spot = 0, closes-opens+24*time.Hour
		}
	}
	in.Currency = cmp.Or(plainText(s.Currency, 8), in.Currency)
	return in, nil
}

// Load asks the bridge what it is and, but for one that is searched, for its
// markets; while it is being asked already, that answer is waited for.
func (b *Bridge) Load(ctx context.Context) error {
	b.mu.RLock()
	before := b.loads
	b.mu.RUnlock()
	b.loading.Lock()
	defer b.loading.Unlock()
	if b.loads != before {
		return nil
	}
	return b.load(ctx)
}

func (b *Bridge) load(ctx context.Context) error {
	var info BridgeInfo
	if err := b.get(ctx, "/v1/info", nil, &info); err != nil {
		return err
	}
	if info.Protocol != bridgeProtocol {
		return errors.New(lang.F("数据源 %s 用的是协议 %d，这个版本的 OpenBar 只认协议 %d", b.Slug, info.Protocol, bridgeProtocol))
	}
	length := func(key string) int64 { iv, _ := ParseInterval(key); return iv.Ms() }
	for _, key := range info.Intervals {
		if length(key) == 0 {
			return errors.New(lang.F("数据源 %s 的周期 %s 认不出，要写成 1m、5m、1h、1d、1w、1M 这样", b.Slug, strconv.Quote(key)))
		}
	}
	if len(info.Intervals) == 0 {
		return errors.New(lang.F("数据源 %s 没说有哪些周期（intervals）", b.Slug))
	}
	slices.SortFunc(info.Intervals, func(x, y string) int { return cmp.Compare(length(x), length(y)) })
	info.Name = plainText(info.Name, 40)
	info.Poll = min(max(cmp.Or(info.Poll, 5), 1), 3600)
	day, err := info.on(Instrument{Loc: time.UTC, Closes: 24 * time.Hour})
	if err != nil {
		return err
	}
	var list []Instrument
	if !info.Search {
		if list, err = b.symbols(ctx, nil, day); err != nil {
			return err
		}
	}
	byCode := make(map[string]Instrument, len(list))
	for _, in := range list {
		byCode[in.Code] = in
	}
	b.mu.Lock()
	b.info, b.day, b.list, b.byCode = info, day, list, byCode
	b.loads++
	b.mu.Unlock()
	b.know(nil)
	return nil
}

// know keeps list with what is known, and tells that more is.
func (b *Bridge) know(list []Instrument) {
	b.mu.Lock()
	for _, in := range list {
		b.byCode[in.Code] = in
	}
	b.mu.Unlock()
	if b.Loaded != nil {
		b.Loaded()
	}
}

// symbols are the markets GET /v1/symbols lists, keeping day's session but
// where one says its own. A code OpenBar cannot keep is left out.
func (b *Bridge) symbols(ctx context.Context, q url.Values, day Instrument) ([]Instrument, error) {
	var got struct {
		Symbols []struct {
			Code        string  `json:"code"`
			Name        string  `json:"name"`
			Tick        float64 `json:"tick"`
			TradingView string  `json:"tradingview"`
			bridgeSession
		} `json:"symbols"`
	}
	if err := b.get(ctx, "/v1/symbols", q, &got); err != nil {
		return nil, err
	}
	out := make([]Instrument, 0, len(got.Symbols))
	for _, s := range got.Symbols {
		id := "@" + b.Slug + ":" + s.Code
		if s.Code == "" || len(id) > 64 || !utf8.ValidString(s.Code) || s.Code != plainText(s.Code, 64) || strings.Contains(s.Code, ",") {
			continue
		}
		in, err := s.on(day)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.Code, err)
		}
		in.ID, in.Code, in.Name, in.Alias, in.Tick = id, s.Code, plainText(s.Name, 80), plainText(s.TradingView, 64), max(s.Tick, 0)
		out = append(out, in)
	}
	return out, nil
}

// Info is what the bridge last said of itself, its Protocol 0 before it has.
func (b *Bridge) Info() BridgeInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.info
}

// Markets are the markets the bridge lists, none for one that is searched.
func (b *Bridge) Markets() []Instrument {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.list
}

// Market is the bridge's market id as far as it is known, and whether the
// bridge has told of it.
func (b *Bridge) Market(id string) (Instrument, bool) {
	in, _ := bridgeOf(id)
	b.mu.RLock()
	defer b.mu.RUnlock()
	if got, ok := b.byCode[in.Code]; ok {
		return got, true
	}
	if b.info.Protocol != 0 {
		id, code := in.ID, in.Code
		in = b.day
		in.ID, in.Code = id, code
	}
	return in, false
}

// Search asks a bridge with too many markets to list for those q finds.
func (b *Bridge) Search(ctx context.Context, q string) ([]Instrument, error) {
	b.mu.RLock()
	day := b.day
	b.mu.RUnlock()
	got, err := b.symbols(ctx, url.Values{"q": {q}}, day)
	if err == nil {
		b.know(got)
	}
	return got, err
}

// market is the bridge's market id, the bridge asked first what it has if it
// has not been.
func (b *Bridge) market(ctx context.Context, id string) (Instrument, error) {
	b.loading.Lock()
	defer b.loading.Unlock()
	if b.Info().Protocol == 0 {
		if err := b.load(ctx); err != nil {
			return Instrument{}, err
		}
	}
	in, known := b.Market(id)
	if known || !b.Info().Search {
		return in, nil
	}
	if _, err := b.Search(ctx, in.Code); err != nil {
		return in, err
	}
	if in, known = b.Market(id); !known { // not asked about again: its bars tell whether there is one
		b.know([]Instrument{in})
	}
	return in, nil
}

// grouping is how bars of interval are made of the bridge's, false for its
// own: hours and minutes of the longest that divide them, a day of hours or
// minutes, weeks and months of days, each from the session's start.
func (b *Bridge) grouping(in Instrument, interval string) (grouping, bool, error) {
	natives := b.Info().Intervals
	if slices.Contains(natives, interval) {
		return grouping{}, false, nil
	}
	none := errors.New(lang.F("数据源 %s 没有 %s 的 K 线，它有 %s", b.Slug, interval, strings.Join(natives, ", ")))
	iv, ok := ParseInterval(interval)
	if !ok {
		return grouping{}, false, none
	}
	if g, ok := calendarGrouping(interval, in.clock()); ok {
		if in.Closes-in.Opens >= 24*time.Hour {
			g.shift, g.weekdays = 0, false
		}
		return g, true, nil
	}
	g := grouping{iv: iv, loc: in.clock(), session: in.Starts(iv, false, false)}
	switch iv.Unit {
	case 'w':
		g.base, g.n = "1d", 7
	case 'M':
		g.base, g.n = "1d", 31
	default:
		if iv.Unit == 'd' {
			iv = Interval{24, 'h'}
		}
		for _, key := range natives {
			part, _ := ParseInterval(key)
			if n, ok := iv.of(part); ok {
				g.base, g.n = key, n // shortest first: the last is the longest
			}
		}
		if g.n == 0 {
			return grouping{}, false, none
		}
	}
	return g, true, nil
}

// HasSeconds is whether the bridge has bars of seconds.
func (b *Bridge) HasSeconds() bool {
	return slices.ContainsFunc(b.Info().Intervals, func(key string) bool { return strings.HasSuffix(key, "s") })
}

// HasBars is whether the bridge has bars of interval, or ones they are made
// of; so taken until it said which it has.
func (b *Bridge) HasBars(interval string) bool {
	if b.Info().Protocol == 0 {
		return true
	}
	g, made, err := b.grouping(Instrument{Loc: time.UTC}, interval)
	return err == nil && (!made || b.HasBars(g.base))
}

// rows are the bars of GET /v1/bars as they came: those opening at or before
// end, the newest when end is 0.
func (b *Bridge) rows(ctx context.Context, code, interval string, end int64, limit int) ([][]float64, error) {
	q := url.Values{"symbol": {code}, "interval": {interval}, "limit": {strconv.Itoa(limit)}}
	if end > 0 {
		q.Set("end", strconv.FormatInt(end, 10))
	}
	var got struct {
		Bars [][]float64 `json:"bars"`
	}
	err := b.get(ctx, "/v1/bars", q, &got)
	return got.Bars, err
}

// bridgeBars are the bars of rows, [open time, open, high, low, close,
// volume], without those that cannot be, and why the first of those cannot.
func bridgeBars(rows [][]float64) (bars []Bar, bad error) {
	latest, last := float64(time.Now().Add(24*time.Hour).UnixMilli()), 0.0
	for i, r := range rows {
		why := ""
		switch {
		case len(r) < 5:
			why = lang.T("要有时间、开、高、低、收")
		case r[0] < 1e11: // 1973 in milliseconds, the year 5138 in seconds
			why = lang.T("时间要用 Unix 毫秒，不是秒")
		case r[0] > latest:
			why = lang.T("时间在将来")
		case r[0] <= last:
			why = lang.T("时间要从旧到新，不能重复")
		case r[2] < max(r[1], r[4]) || r[3] > min(r[1], r[4]) || r[2] == 0 && r[3] == 0:
			why = lang.T("最高价或最低价不合理")
		}
		if why != "" {
			bad = cmp.Or(bad, errors.New(lang.F("第 %d 根：%s", i+1, why)))
			continue
		}
		last = r[0]
		bar := Bar{T: int64(r[0]), O: r[1], H: r[2], L: r[3], C: r[4]}
		if len(r) > 5 {
			bar.V = max(r[5], 0)
		}
		bars = append(bars, bar)
	}
	return bars, bad
}

// own are the bridge's own bars of interval, asked for page by page until
// there are limit of them or it has no more, whatever the size of its pages.
func (b *Bridge) own(ctx context.Context, code, interval string, end int64, limit int) ([]Bar, error) {
	var out []Bar
	for len(out) < limit {
		rows, err := b.rows(ctx, code, interval, end, min(limit-len(out), bridgePage))
		if err != nil {
			return out, err
		}
		got, bad := bridgeBars(rows)
		if bad != nil && len(got) <= len(rows)/2 { // newest first, or in seconds: not a stray one
			return out, errors.New(lang.F("数据源 %s 的 K 线不合协议，%s", b.Slug, bad))
		}
		if end > 0 {
			n := len(got)
			for n > 0 && got[n-1].T > end {
				n--
			}
			got = got[:n]
		}
		if len(got) == 0 {
			break
		}
		end = got[0].T - 1
		out = append(got, out...)
	}
	return out[max(len(out)-limit, 0):], nil
}

// Klines returns up to limit bars opening at or before end (the newest when
// end is 0), oldest first, made of the bridge's own where it has none of
// interval.
func (b *Bridge) Klines(ctx context.Context, symbol, interval string, end int64, limit int) ([]Bar, error) {
	in, err := b.market(ctx, symbol)
	if err != nil {
		return nil, err
	}
	g, made, err := b.grouping(in, interval)
	if err != nil {
		return nil, err
	}
	if made {
		return g.klines(ctx, b, symbol, end, limit, math.MaxInt)
	}
	return b.own(ctx, in.Code, interval, end, limit)
}

// Stream follows symbol's bars of interval: on the bridge's stream, or for one
// without by asking for the newest two again and again.
func (b *Bridge) Stream(ctx context.Context, symbol, interval string, fn func(bar Bar, closed bool, at int64)) error {
	in, err := b.market(ctx, symbol)
	if err != nil {
		return err
	}
	g, made, err := b.grouping(in, interval)
	if err != nil {
		return err
	}
	if made {
		return g.stream(ctx, b, symbol, fn)
	}
	info := b.Info()
	if slices.Contains(info.Streams, "bars") {
		c, err := b.dial(ctx, barsPath, url.Values{"symbol": {in.Code}, "interval": {interval}})
		if err != nil {
			return err
		}
		return b.follow(ctx, c, func(data []byte) error {
			if bar, closed, err := bridgeBar(data); err == nil {
				fn(bar, closed, time.Now().UnixMilli())
			}
			return nil
		})
	}
	var pause pollDelay
	for last := int64(0); ; {
		got, err := b.own(ctx, in.Code, interval, 0, 2)
		if err != nil {
			return err
		}
		for i, bar := range got {
			if bar.T >= last {
				last = bar.T
				fn(bar, i < len(got)-1, time.Now().UnixMilli())
			}
		}
		if err := pause.wait(ctx, info.every()); err != nil {
			return err
		}
	}
}

func (i BridgeInfo) every() time.Duration { return time.Duration(i.Poll * float64(time.Second)) }

// bridgeBar is a message of the stream of bars.
func bridgeBar(data []byte) (Bar, bool, error) {
	var m struct {
		Bar    []float64 `json:"bar"`
		Closed bool      `json:"closed"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return Bar{}, false, err
	}
	bars, bad := bridgeBars([][]float64{m.Bar})
	if bad != nil {
		return Bar{}, false, bad
	}
	return bars[0], m.Closed, nil
}

// bridgeQuote is a message of the stream of quotes: a market's price and the
// close before its day, 0 unknown.
type bridgeQuote struct {
	Symbol string  `json:"symbol"`
	Price  float64 `json:"price"`
	Prev   float64 `json:"prev_close"`
}

// Watch follows the markets' prices: on the bridge's stream, or for one
// without by asking for their days in turn, each once every Poll seconds.
func (b *Bridge) Watch(ctx context.Context, symbols []string, fn func(Ticker)) error {
	of := map[string]string{}
	var codes []string
	for _, id := range symbols {
		in, err := b.market(ctx, id)
		if err != nil {
			return err
		}
		of[in.Code], codes = id, append(codes, in.Code)
	}
	info := b.Info()
	if slices.Contains(info.Streams, "quotes") {
		c, err := b.dial(ctx, quotesPath, url.Values{"symbols": {strings.Join(codes, ",")}})
		if err != nil {
			return err
		}
		return b.follow(ctx, c, func(data []byte) error {
			var q bridgeQuote
			if json.Unmarshal(data, &q) == nil && q.Price != 0 && of[q.Symbol] != "" {
				fn(Ticker{Symbol: of[q.Symbol], Open: q.Prev, Last: q.Price})
			}
			return nil
		})
	}
	interval := "1d"
	if !slices.Contains(info.Intervals, interval) { // the newest price alone: days made of minutes are thousands of bars
		interval = info.Intervals[0]
	}
	var pause pollDelay
	for {
		heard, failure := false, error(nil)
		for _, code := range codes {
			got, err := b.own(ctx, code, interval, 0, 2)
			if errors.Is(err, ErrThrottled) {
				return err
			}
			if n := len(got); n > 0 {
				t := Ticker{Symbol: of[code], Last: got[n-1].C}
				if interval == "1d" && n > 1 {
					t.Open = got[n-2].C
				}
				fn(t)
				heard = true
			}
			failure = cmp.Or(failure, err)
			if err := pause.wait(ctx, max(info.every()/time.Duration(len(codes)), 100*time.Millisecond)); err != nil {
				return err
			}
		}
		if !heard {
			return failure
		}
	}
}

// Symbols looks the bridge's markets up: what they are and the step of their
// prices.
func (b *Bridge) Symbols(ctx context.Context, names ...string) ([]Symbol, error) {
	var out []Symbol
	for _, id := range names {
		in, err := b.market(ctx, id)
		if err != nil {
			return nil, err
		}
		out = append(out, Symbol{Name: id, Tick: in.Tick, Desc: in.Name})
	}
	return out, nil
}

const barsPath, quotesPath = "/v1/stream/bars", "/v1/stream/quotes"

// dial opens a stream of the bridge. Closing it is how it is left.
func (b *Bridge) dial(ctx context.Context, path string, q url.Values) (*websocket.Conn, error) {
	u, head, client, err := b.request(path, q)
	if err != nil {
		return nil, err
	}
	c, res, err := websocket.Dial(ctx, u, &websocket.DialOptions{HTTPClient: client, HTTPHeader: head})
	if err != nil {
		if res != nil && res.StatusCode != http.StatusSwitchingProtocols {
			defer res.Body.Close()
			body, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
			return nil, b.refused(res, body, path)
		}
		return nil, b.unreached(ctx, err)
	}
	c.SetReadLimit(1 << 20)
	return c, nil
}

// follow reads c until it ends, fn fails or ctx does. A bridge that went
// away without closing it is found out by a ping it does not answer.
func (b *Bridge) follow(ctx context.Context, c *websocket.Conn, fn func(data []byte) error) error {
	defer c.CloseNow()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		var pause pollDelay
		for pause.wait(ctx, 30*time.Second) == nil {
			pctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			err := c.Ping(pctx)
			cancel()
			if err != nil {
				stop()
			}
		}
	}()
	for {
		_, data, err := c.Read(ctx)
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				return nil
			}
			return err
		}
		var said struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(data, &said) == nil && said.Error != "" {
			return errors.New(plainText(said.Error, 300))
		}
		if err := fn(data); err != nil {
			return err
		}
	}
}
