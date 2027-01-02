package main

import (
	"context"
	"slices"
	"strings"
	"time"

	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"candle/lang"
	"candle/market"
)

// The data sources of the user's own (#368): programs that answer OpenBar's
// bridge protocol, docs/custom-bridge.md, which market.Bridge speaks. Their
// addresses and keys are this machine's alone (machineOwn); their markets, in
// the watchlist or on a chart, go wherever the setup does, and say there that
// the source is missing.

// bridgeSettings are one of them as the settings keep it.
type bridgeSettings struct {
	Slug  string // what its markets go by, "@zerodha:RELIANCE": never changed
	Name  string `json:",omitempty"` // what it shows as, "" as it calls itself
	URL   string
	Key   string `json:",omitempty"` // in the vault where there is one, as TqPass is
	KeyIn string `json:",omitempty"`
}

const bridgeFirstURL = "http://127.0.0.1:8770"

// bridgeVaultName is where the vault has the key of the source slug.
func bridgeVaultName(slug string) string { return "bridge-" + slug }

// fixBridges leaves out what a damaged file has that names no source.
func fixBridges(list []bridgeSettings) []bridgeSettings {
	var out []bridgeSettings
	for _, b := range list {
		if market.BridgeSlugOK(b.Slug) && !slices.ContainsFunc(out, func(o bridgeSettings) bool { return o.Slug == b.Slug }) {
			out = append(out, b)
		}
	}
	return out
}

// A bridgeSource is one in use: what it has is the feed's to tell.
type bridgeSource struct {
	bridgeSettings
	feed    *market.Bridge
	loading bool
	asked   time.Time // when it was last asked what it has
	err     string    // why it did not say
	asking  string    // the query being searched for
	found   map[string][]market.Instrument
}

// bridge is the source slug, nil where this machine has none by that name.
func (a *application) bridge(slug string) *bridgeSource {
	for _, src := range a.bridgeList() {
		if src.Slug == slug {
			return src
		}
	}
	return nil
}

// bridgeList are the sources in use. Lookups off the main thread read it.
func (a *application) bridgeList() []*bridgeSource {
	if list := a.bridges.Load(); list != nil {
		return *list
	}
	return nil
}

// bridgeFeed is the feed of a source's market: for a source this machine does
// not have, one that says so.
func (a *application) bridgeFeed(sym string) *market.Bridge {
	slug := market.BridgeSlug(sym)
	if src := a.bridge(slug); src != nil {
		return src.feed
	}
	return &market.Bridge{Slug: slug}
}

// bridgeName is what the source slug shows as.
func (a *application) bridgeName(slug string) string {
	src := a.bridge(slug)
	switch {
	case src == nil:
		return slug
	case src.Name != "":
		return src.Name
	}
	if name := src.feed.Info().Name; name != "" {
		return name
	}
	return slug
}

// setBridges puts the settings' sources in use, one whose address and key
// stayed as it is.
func (a *application) setBridges() {
	var list []*bridgeSource
	for _, b := range a.set.Bridges {
		src := a.bridge(b.Slug)
		if src == nil || src.URL != b.URL || src.Key != b.Key {
			src = &bridgeSource{feed: &market.Bridge{Slug: b.Slug, Base: b.URL, Key: b.Key}, found: map[string][]market.Instrument{}}
			src.feed.Loaded = func() { a.post(func() { a.bridgeTold(src) }) }
		}
		src.bridgeSettings = b
		list = append(list, src)
	}
	a.bridges.Store(&list)
}

// applyBridges follows the settings' sources as they were confirmed: the
// charts of those added, changed or taken away load again.
func (a *application) applyBridges() {
	was := map[string]*bridgeSource{}
	for _, src := range a.bridgeList() {
		was[src.Slug] = src
	}
	a.setBridges()
	for slug := range was {
		if a.bridge(slug) == nil && vault != nil {
			vault.Delete(bridgeVaultName(slug))
		}
	}
	for _, src := range a.bridgeList() {
		if err := market.BridgeAddress(src.URL); err != nil {
			a.notify(lang.F("数据源 %s：%s", src.Slug, err), "")
		}
	}
	a.searchGen++
	a.loadBridges()
	a.watchQuotes()
	for _, cl := range a.allCells() {
		if slug := market.BridgeSlug(cl.symbol); market.IsBridge(cl.symbol) && a.bridge(slug) != was[slug] {
			a.on(cl, func() { a.open(cl.symbol, cl.interval) })
		}
	}
}

// loadBridges asks the sources what they have: those that have not said, or
// not for a while, as a new market may be listed.
func (a *application) loadBridges() {
	for _, src := range a.bridgeList() {
		if src.err != "" || time.Since(src.asked) > 10*time.Minute {
			a.loadBridge(src)
		}
	}
}

func (a *application) loadBridge(src *bridgeSource) {
	if src.loading {
		return
	}
	src.loading, src.err, src.asked = true, "", time.Now()
	a.searchGen++
	a.spawn(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err := src.feed.Load(ctx)
		cancel()
		a.post(func() {
			src.loading = false
			a.searchGen++
			if err != nil {
				src.err = shorten(errText(err), 300)
			}
		})
	})
}

// bridgeTold shows what src now tells of its markets: their names, price
// steps and sessions, on its charts too. A chart that failed while the bridge
// was not running loads again.
func (a *application) bridgeTold(src *bridgeSource) {
	src.err = ""
	a.searchGen++
	a.refreshWatch()
	for _, cl := range a.allCells() {
		if market.IsBridge(cl.symbol) && market.BridgeSlug(cl.symbol) == src.Slug {
			cl.schedKey = scheduleKey{}
			cl.repaintData()
			if cl.err != "" && len(cl.bars) == 0 {
				a.on(cl, func() { a.open(cl.symbol, cl.interval) })
			}
		}
	}
}

// bridgeMarkets are the sources' markets the search looks through for query:
// all of one that lists them, and what one too large to list found for it. The
// alias keeps the latter in, as if its code began with the query: the source
// may have matched what OpenBar does not see.
func (a *application) bridgeMarkets(query string) []market.Instrument {
	var out []market.Instrument
	for _, src := range a.bridgeList() {
		out = append(out, src.feed.Markets()...)
		for _, in := range src.found[query] {
			in.Alias = strings.NewReplacer("/", "", "-", "", " ", "", "_", "").Replace(query) + "~"
			out = append(out, in)
		}
	}
	return out
}

// searchBridges asks the sources too large to list for query, a moment after
// the typing stops, as searchUS does Yahoo.
func (a *application) searchBridges(query string) {
	q := strings.TrimSpace(query)
	for _, src := range a.bridgeList() {
		if q == "" || !src.feed.Info().Search || src.found[q] != nil || src.asking == q {
			continue
		}
		src.asking = q
		a.searchGen++
		a.spawn(func() {
			time.Sleep(searchUSDelay)
			a.post(func() {
				if src.asking != q { // typed on: that query asks
					return
				}
				a.spawn(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					got, err := src.feed.Search(ctx, q)
					a.post(func() {
						if src.asking == q {
							src.asking = ""
						}
						a.searchGen++
						if err != nil {
							src.err = shorten(errText(err), 300)
							return
						}
						if len(src.found) > 200 {
							clear(src.found)
						}
						src.found[q] = append([]market.Instrument{}, got...)
					})
				})
			})
		})
	}
}

// bridgeAsking is whether a source is being searched for q.
func (a *application) bridgeAsking(q string) bool {
	return slices.ContainsFunc(a.bridgeList(), func(src *bridgeSource) bool { return q != "" && src.asking == q })
}

// bridgeVenues are the sources as the search's exchanges, each the one its
// markets' names begin with.
func (a *application) bridgeVenues() []searchVenue {
	var out []searchVenue
	for _, src := range a.bridgeList() {
		out = append(out, searchVenue{option{"@" + src.Slug, a.bridgeName(src.Slug)}, ""})
	}
	return out
}

// bridgeNote says, with src picked in the search, why it has nothing to show
// yet, false when it has.
func (a *application) bridgeNote(t *ui.Theme, src *bridgeSource, query string) bool {
	info := src.feed.Info()
	text := ""
	switch {
	case src.err != "":
		text = src.err
	case info.Protocol == 0:
		text = lang.F("正在连接数据源 %s…", a.bridgeName(src.Slug))
	case info.Search && query == "":
		text = lang.F("%s 的品种太多，没有全部列出。输入代码或名称来搜索", a.bridgeName(src.Slug))
	default:
		return false
	}
	ui.Column().Style(s.Padding(4, 28, 12, 28), s.Gap(8)).Children(func() {
		ui.Text(text).Style(s.FontSize(12), s.TextColor(t.TextMuted))
		if src.err == "" {
			return
		}
		ui.Row().Style(s.Gap(8)).Children(func() {
			ui.Button(lang.T("重试")).OnClick(func() {
				a.loadBridge(src)
				a.publishUI()
			})
			a.bridgeSettingsButton(src.Slug)
		})
	})
	return true
}

// bridgeSettingsButton opens the settings at the sources.
func (a *application) bridgeSettingsButton(slug string) {
	ui.Button(lang.T("打开数据源设置")).OnClick(func() { a.openBridgeSettings(slug) })
}

// openBridgeSettings opens the settings at the sources, the one named slug
// ready to be added where this machine has none by that name.
func (a *application) openBridgeSettings(slug string) {
	a.symSearch = false
	a.openSettingsPage("数据源")
	a.bridgeForm.reveal = true
	if a.bridge(slug) == nil {
		a.bridgeForm.slug = slug
	}
	a.settingsRevision++
	a.publishUI()
}

// bridgeForm is the settings' sources being edited.
type bridgeForm struct {
	before []bridgeSettings // as the settings opened, for 取消
	slug   string           // the short name typed of one to add
	err    string
	reveal bool                    // the page, built again, scrolls to the sources
	checks map[string]*bridgeCheck // 测试连接, by short name
}

type bridgeCheck struct {
	busy  bool
	steps []market.BridgeStep
}

func (a *application) addBridge() {
	f := &a.bridgeForm
	slug := strings.TrimSpace(f.slug)
	switch {
	case !market.BridgeSlugOK(slug):
		f.err = lang.T("短名只能用小写字母、数字和短横线，最多 20 个字符")
	case slices.ContainsFunc(a.set.Bridges, func(b bridgeSettings) bool { return b.Slug == slug }):
		f.err = lang.F("已经有短名是 %s 的数据源了", slug)
	default:
		a.set.Bridges = append(a.set.Bridges, bridgeSettings{Slug: slug, URL: bridgeFirstURL})
		f.slug, f.err, f.reveal = "", "", true
		a.settingsRevision++
	}
	a.publishUI()
}

// checkBridge goes through the protocol with the source as it is typed.
func (a *application) checkBridge(b bridgeSettings) {
	check := &bridgeCheck{busy: true}
	a.bridgeForm.checks[b.Slug] = check
	feed := &market.Bridge{Slug: b.Slug, Base: strings.TrimSpace(b.URL), Key: strings.TrimSpace(b.Key)}
	a.spawn(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		steps := feed.Check(ctx)
		a.post(func() {
			if a.bridgeForm.checks[b.Slug] == check { // not typed on meanwhile
				a.bridgeForm.checks[b.Slug] = &bridgeCheck{steps: steps}
			}
		})
	})
}

// bridgeSection is the settings' data sources of the user's own.
func (a *application) bridgeSection(t *ui.Theme, k palette) {
	f := &a.bridgeForm
	top := ui.Box()
	if f.reveal {
		f.reveal = false
		top.ScrollIntoView(ui.ScrollIntoViewOptions{Align: s.Start})
	}
	section(t, "自定义数据源")
	sectionNote(t, "用你自己的行情：写一个小程序（桥接）把行情翻译成 OpenBar 的协议，在这里填上它的地址。桥接可以在这台电脑上，也可以在别的机器上，品种会出现在搜索、图表和自选里。")
	for i := range a.set.Bridges {
		a.bridgeCard(t, k, &a.set.Bridges[i])
	}
	row("添加数据源", func() {
		slug := ui.NewSignal(f.slug)
		ui.TextInput(slug).OnChange(func() { f.slug = slug.Peek() }).OnSubmit(a.addBridge).Placeholder(lang.T("短名，如 zerodha")).Key("bridge-new").
			Style(s.Grow(1), s.MinWidth(0), s.Height(32), s.FontSize(13), s.Background(k.field)).Label(lang.T("数据源短名"))
		ui.Button(lang.T("添加")).Key("bridge-add").OnClick(a.addBridge)
	})
	rowHint(func() {
		ui.DynamicOn(modelValue(a, func() string { return f.err }).Get, func(err string) {
			if err != "" {
				ui.Text(err).Style(s.FontSize(12), s.TextColor(k.down))
			}
		})
		ui.Text(lang.T("短名用来认品种，如 @zerodha:RELIANCE，加好后不能改。地址和密钥只留在这台电脑：密钥存在系统凭据库里（没有时存在设置文件里），导出和同步都不带走它们。")).Style(s.FontSize(12), s.TextColor(t.TextMuted))
		guide := "https://github.com/margbug01/OpenBar/blob/main/docs/custom-bridge.md"
		if lang.Chinese() {
			guide = "https://github.com/margbug01/OpenBar/blob/main/docs/custom-bridge.zh-CN.md"
		}
		ui.Link(lang.T("桥接怎么写：协议说明和 44 行示例"), guide)
	})
}

// bridgeCard is one source: its name, address and key, its test, and what
// takes it away.
func (a *application) bridgeCard(t *ui.Theme, k palette, b *bridgeSettings) {
	field := func(label, key, hint string, v *string, secret bool) {
		value := ui.NewSignal(*v)
		ui.TextInput(value).OnChange(func() {
			*v = value.Peek()
			delete(a.bridgeForm.checks, b.Slug)
			a.publishUI()
		}).Placeholder(hint).Password(secret).Key("bridge-"+key+"-"+b.Slug).
			Style(s.Grow(1), s.MinWidth(0), s.Height(32), s.FontSize(13), s.Background(k.field)).Label(b.Slug + " " + lang.T(label))
	}
	ui.Column().Key("bridge-"+b.Slug).Style(s.Width(s.Fill), s.Margin(0, 0, 10, 0), s.Padding(6, 12, 10, 12), s.Radius(8), s.BorderWidth(1), s.BorderColor(k.line)).Children(func() {
		ui.Row().Style(s.Width(s.Fill), s.MinHeight(36), s.Align(s.Center), s.Gap(8)).Children(func() {
			ui.Text("@"+b.Slug).Style(s.FontSize(13), s.FontWeight(600), s.Grow(1), s.MinWidth(0), s.SingleLine(true))
			ui.Button(lang.T("测试连接")).Key("bridge-check-" + b.Slug).Label(lang.F("测试数据源 %s", b.Slug)).OnClick(func() {
				a.checkBridge(*b)
				a.publishUI()
			})
			ui.Button(lang.T("删除")).Key("bridge-delete-" + b.Slug).Label(lang.F("删除数据源 %s", b.Slug)).OnClick(func() {
				slug := b.Slug
				a.set.Bridges = slices.DeleteFunc(slices.Clone(a.set.Bridges), func(o bridgeSettings) bool { return o.Slug == slug })
				a.bridgeForm.reveal = true
				a.settingsRevision++
				a.publishUI()
			})
		})
		row("地址", func() { field("地址", "url", bridgeFirstURL, &b.URL, false) })
		row("密钥", func() { field("密钥", "key", lang.T("桥接要密钥时才填"), &b.Key, true) })
		row("显示名", func() { field("显示名", "name", a.bridgeName(b.Slug), &b.Name, false) })
		ui.DynamicOn(modelValue(a, func() *bridgeCheck { return a.bridgeForm.checks[b.Slug] }).Get, func(c *bridgeCheck) {
			if c == nil {
				return
			}
			line := func(text string, col s.Color) {
				ui.Text(text).Style(s.Width(s.Fill), s.FontSize(12), s.TextColor(col), s.Padding(2, 0))
			}
			if c.busy {
				line(lang.T("正在测试…"), t.TextMuted)
			}
			for _, step := range c.steps {
				if step.OK {
					line("✓ "+step.Text, paletteFor(t.Dark).up)
				} else {
					line("✗ "+step.Text, k.down)
				}
			}
		})
	})
}

// bridgeIntervals are the bar sizes sym's source has, "" for any other market.
func (a *application) bridgeIntervals(sym string) string {
	if !market.IsBridge(sym) {
		return ""
	}
	return strings.Join(a.bridgeFeed(sym).Info().Intervals, " ")
}
