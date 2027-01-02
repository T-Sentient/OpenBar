package market

import (
	"math"
	"testing"
	"time"
)

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("LoadLocation(%q): %v", name, err)
	}
	return loc
}

func ts(loc *time.Location, layout, val string) int64 {
	tm, err := time.ParseInLocation(layout, val, loc)
	if err != nil {
		panic(err)
	}
	return tm.UnixMilli()
}

// named is the market as its name alone tells, the zero one where it does not.
func named(id string) Instrument {
	in, ok := InstrumentOf(id)
	if !ok {
		in, _ = SpotSession(id)
	}
	return in
}

// A market's own session, a bridge's or a local history's, is what its bars
// open by: not the CME's, nor Binance's round the clock. A name starting with
// @ is never an exchange's, whatever its code ends with.
func TestScheduleOfTheMarketsOwnSession(t *testing.T) {
	kolkata := mustLoc(t, "Asia/Kolkata")
	day := Instrument{ID: "@zerodha:RELIANCE", Loc: kolkata, Opens: hm(9, 15), Closes: hm(15, 30)}
	local := Instrument{ID: "HIST:NIFTY", Loc: kolkata, Opens: hm(9, 15), Closes: hm(15, 30), Future: true}
	eve := Instrument{ID: "@cme:NQ", Loc: kolkata, Opens: hm(18, 0), Spot: 23 * time.Hour}
	late := Instrument{ID: "@mcx:GOLD", Loc: kolkata, Opens: hm(9, 0), Spot: 17 * time.Hour}
	const layout = "2006-01-02 15:04"
	for _, c := range []struct {
		in             Instrument
		iv, from, next string
	}{
		{day, "4h", "2026-06-05 13:15", "2026-06-08 09:15"}, // Friday to Monday
		{local, "4h", "2026-06-05 13:15", "2026-06-08 09:15"},
		{local, "1d", "2026-06-05 09:15", "2026-06-08 09:15"},
		{eve, "1h", "2026-06-05 16:00", "2026-06-07 18:00"}, // Monday's opens on Sunday
		{late, "1h", "2026-06-06 01:00", "2026-06-08 09:00"},
	} {
		got := ScheduleFor(c.in, c.iv, false, false).Step(ts(kolkata, layout, c.from), 1, 1)
		if got != ts(kolkata, layout, c.next) {
			t.Errorf("%s %s after %s: %s, want %s", c.in.ID, c.iv, c.from, time.UnixMilli(got).In(kolkata).Format(layout), c.next)
		}
	}
	if s := ScheduleFor(named("@x:BTC"), "1h", false, false); s.Active() {
		t.Error("a market with no session told closes")
	}
	week, _ := ParseInterval("1w")
	if got := eve.Starts(week, false, false)(ts(kolkata, layout, "2026-06-07 20:00")); got != ts(kolkata, layout, "2026-06-07 18:00") {
		t.Errorf("Sunday evening is in the week from %s", time.UnixMilli(got).In(kolkata).Format(layout))
	}
	if _, ok := ExchangeOf("@x:BTCUSDT.P"); ok || IsPerp("@x:BTCUSDT.P") || !IsListed("@x:BTCUSDT.P") {
		t.Error("@x:BTCUSDT.P is taken for an exchange's perpetual")
	}
}

func TestScheduleSSE30mOvernightAndMultiDay(t *testing.T) {
	sh := mustLoc(t, "Asia/Shanghai")
	sc := ScheduleFor(named("SSE:000001"), "30m", false, false)
	if !sc.Active() {
		t.Fatal("expected SSE:000001 30m schedule to be active")
	}
	const iv = 30 * 60_000
	// Monday 2026-12-28 14:30 is the last 30m bar of the day.
	base := ts(sh, "2006-01-02 15:04", "2026-12-28 14:30")

	cases := []struct {
		bars float64
		want string
	}{
		{0, "2026-12-28 14:30"},
		{1, "2026-12-29 09:30"},  // skips overnight
		{4, "2026-12-29 11:00"},  // end of morning session
		{5, "2026-12-29 13:00"},  // skips lunch break 11:30-13:00
		{6, "2026-12-29 13:30"},  // +6 bars: 12/29 afternoon
		{8, "2026-12-29 14:30"},  // end of 12/29
		{16, "2026-12-30 14:30"}, // end of 12/30
		{18, "2026-12-31 10:00"}, // +18 bars: 12/31 morning
		{24, "2026-12-31 14:30"}, // +24 bars: 12/31 close
		{32, "2027-01-01 14:30"}, // Friday
		{33, "2027-01-04 09:30"}, // skips Sat/Sun weekend
		{-1, "2026-12-28 14:00"},
		{-4, "2026-12-28 11:00"}, // skips lunch backward
		{-8, "2026-12-25 14:30"}, // skips weekend backward to Friday
	}
	for _, tc := range cases {
		want := ts(sh, "2006-01-02 15:04", tc.want)
		got := sc.Step(base, tc.bars, iv)
		if got != want {
			t.Errorf("Step(base, %v) = %s, want %s", tc.bars, time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"), tc.want)
		}
		off := sc.Offset(base, want, iv)
		if math.Abs(off-tc.bars) > 1e-9 {
			t.Errorf("Offset(base, %s) = %v, want %v", tc.want, off, tc.bars)
		}
	}
}

func TestScheduleSSEHoursAndMinutes(t *testing.T) {
	sh := mustLoc(t, "Asia/Shanghai")
	// 5m: 48 bars/day
	sc5 := ScheduleFor(named("SSE:000001"), "5m", false, false)
	base5 := ts(sh, "2006-01-02 15:04", "2026-12-28 14:55")
	if got := sc5.Step(base5, 1, 5*60_000); got != ts(sh, "2006-01-02 15:04", "2026-12-29 09:30") {
		t.Fatalf("5m +1 = %s, want 2026-12-29 09:30", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
	if got := sc5.Step(base5, 48, 5*60_000); got != ts(sh, "2006-01-02 15:04", "2026-12-29 14:55") {
		t.Fatalf("5m +48 = %s, want 2026-12-29 14:55", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}

	// 1h: 4 bars/day (09:30, 10:30, 13:00, 14:00)
	sc1h := ScheduleFor(named("SSE:000001"), "1h", false, false)
	base1h := ts(sh, "2006-01-02 15:04", "2026-12-28 14:00")
	want1h := []string{"2026-12-29 09:30", "2026-12-29 10:30", "2026-12-29 13:00", "2026-12-29 14:00"}
	for i, w := range want1h {
		if got := sc1h.Step(base1h, float64(i+1), 3_600_000); got != ts(sh, "2006-01-02 15:04", w) {
			t.Errorf("1h +%d = %s, want %s", i+1, time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"), w)
		}
	}

	// 4h: Eastmoney groups 4h into 1 bar/day at 09:30
	sc4h := ScheduleFor(named("SSE:000001"), "4h", false, false)
	base4h := ts(sh, "2006-01-02 15:04", "2026-12-28 09:30")
	if got := sc4h.Step(base4h, 1, 4*3_600_000); got != ts(sh, "2006-01-02 15:04", "2026-12-29 09:30") {
		t.Errorf("4h +1 = %s, want 2026-12-29 09:30", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
}

func TestScheduleUSStockDSTAndETH(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	scRTH := ScheduleFor(named("US:AAPL"), "1h", false, false)
	// Friday 2026-03-06 15:30 EST -> Monday 2026-03-09 09:30 EDT (crosses spring-forward DST!)
	base := ts(ny, "2006-01-02 15:04", "2026-03-06 15:30")
	wantMon := ts(ny, "2006-01-02 15:04", "2026-03-09 09:30")
	if got := scRTH.Step(base, 1, 3_600_000); got != wantMon {
		t.Fatalf("US RTH across DST +1 = %s, want %s", time.UnixMilli(got).In(ny), time.UnixMilli(wantMon).In(ny))
	}
	if off := scRTH.Offset(base, wantMon, 3_600_000); math.Abs(off-1) > 1e-9 {
		t.Fatalf("US RTH across DST Offset = %v, want 1", off)
	}

	scETH := ScheduleFor(named("US:AAPL"), "4h", true, false)
	// ETH 4h: 04:00, 08:00, 12:00, 16:00
	baseETH := ts(ny, "2006-01-02 15:04", "2026-12-28 16:00")
	if got := scETH.Step(baseETH, 1, 4*3_600_000); got != ts(ny, "2006-01-02 15:04", "2026-12-29 04:00") {
		t.Fatalf("US ETH 4h +1 = %s, want 2026-12-29 04:00", time.UnixMilli(got).In(ny).Format("2006-01-02 15:04"))
	}
}

func TestScheduleCMEAndCnFuturesOvernight(t *testing.T) {
	ny := mustLoc(t, "America/New_York")
	scCME := ScheduleFor(named("CME:NQ"), "4h", false, false)
	// Friday 14:00 NY -> Sunday 18:00 NY -> Sunday 22:00 NY -> Monday 02:00 NY
	baseCME := ts(ny, "2006-01-02 15:04", "2026-12-25 14:00")
	for i, want := range []string{"2026-12-27 18:00", "2026-12-27 22:00", "2026-12-28 02:00"} {
		got := scCME.Step(baseCME, float64(i+1), 4*3_600_000)
		if got != ts(ny, "2006-01-02 15:04", want) {
			t.Errorf("CME 4h +%d = %s, want %s", i+1, time.UnixMilli(got).In(ny).Format("2006-01-02 15:04"), want)
		}
	}

	// CN gold future (SHFE:au) trades night 21:00–02:30 (crosses midnight into Sat morning)
	sh := mustLoc(t, "Asia/Shanghai")
	scAU := ScheduleFor(named("SHFE:au"), "30m", false, false)
	baseAU := ts(sh, "2006-01-02 15:04", "2026-12-25 23:30") // Friday night
	if got := scAU.Step(baseAU, 1, 30*60_000); got != ts(sh, "2006-01-02 15:04", "2026-12-26 00:00") {
		t.Errorf("SHFE:au Fri 23:30 +1 = %s, want Sat 00:00", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
	// Sat 02:00 is the last 30m bar of Friday's night session -> next is Mon 09:00
	baseSat := ts(sh, "2006-01-02 15:04", "2026-12-26 02:00")
	if got := scAU.Step(baseSat, 1, 30*60_000); got != ts(sh, "2006-01-02 15:04", "2026-12-28 09:00") {
		t.Errorf("SHFE:au Sat 02:00 +1 = %s, want Mon 09:00", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
}

func TestScheduleDailyAndMultiDay(t *testing.T) {
	sh := mustLoc(t, "Asia/Shanghai")
	sc := ScheduleFor(named("SSE:000001"), "1d", false, false)
	fri := ts(sh, "2006-01-02 15:04", "2026-12-25 09:30")
	mon := ts(sh, "2006-01-02 15:04", "2026-12-28 09:30")
	wed := ts(sh, "2006-01-02 15:04", "2026-12-30 09:30")
	if got := sc.Step(fri, 1, 86_400_000); got != mon {
		t.Fatalf("1d Fri +1 = %s, want Mon", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
	if got := sc.Step(fri, 3, 86_400_000); got != wed {
		t.Fatalf("1d Fri +3 = %s, want Wed", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
	if off := sc.Offset(fri, wed, 86_400_000); math.Abs(off-3) > 1e-9 {
		t.Fatalf("1d Offset(Fri, Wed) = %v, want 3", off)
	}

	// Saudi Tadawul trades Sun–Thu, skips Fri–Sat.
	ry := mustLoc(t, "Asia/Riyadh")
	scSA := ScheduleFor(named("TADAWUL:2222"), "1d", false, false)
	thu := ts(ry, "2006-01-02 15:04", "2026-12-24 10:00")
	sun := ts(ry, "2006-01-02 15:04", "2026-12-27 10:00")
	if got := scSA.Step(thu, 1, 86_400_000); got != sun {
		t.Fatalf("TADAWUL 1d Thu +1 = %s, want Sun", time.UnixMilli(got).In(ry).Format("2006-01-02 15:04"))
	}

	// The CME's days, and those of the CFDs on them, open the evening before:
	// Friday's on Thursday, Monday's on Sunday.
	ny := mustLoc(t, "America/New_York")
	for _, sym := range []string{"CME:NQ", "OANDA:XAUUSD"} {
		sc := ScheduleFor(named(sym), "1d", false, false)
		fri, mon := ts(ny, "2006-01-02 15:04", "2026-12-17 18:00"), ts(ny, "2006-01-02 15:04", "2026-12-20 18:00")
		if got := sc.Step(fri, 1, 86_400_000); got != mon {
			t.Errorf("%s 1d Fri +1 = %s, want Sunday's evening", sym, time.UnixMilli(got).In(ny).Format("2006-01-02 15:04"))
		}
		if off := sc.Offset(fri, mon, 86_400_000); math.Abs(off-1) > 1e-9 {
			t.Errorf("%s 1d Offset(Fri, Mon) = %v, want 1", sym, off)
		}
	}
	// China's Monday opens on Friday's evening.
	scAU := ScheduleFor(named("SHFE:au"), "1d", false, false)
	if got, want := scAU.Step(ts(sh, "2006-01-02 15:04", "2026-12-24 21:00"), 1, 86_400_000), ts(sh, "2006-01-02 15:04", "2026-12-25 21:00"); got != want {
		t.Errorf("SHFE:au 1d Fri +1 = %s, want Friday's evening", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}

	// 2d skips weekends too.
	sc2d := ScheduleFor(named("SSE:000001"), "2d", false, false)
	tue := ts(sh, "2006-01-02 15:04", "2026-12-29 09:30")
	if got := sc2d.Step(fri, 1, 2*86_400_000); got != tue {
		t.Fatalf("2d Fri +1 = %s, want Tue", time.UnixMilli(got).In(sh).Format("2006-01-02 15:04"))
	}
	if off := sc2d.Offset(fri, tue, 2*86_400_000); math.Abs(off-1) > 1e-9 {
		t.Fatalf("2d Offset(Fri, Tue) = %v, want 1", off)
	}
}

func TestScheduleRoundTripAndPerformance(t *testing.T) {
	sh := mustLoc(t, "Asia/Shanghai")
	ny := mustLoc(t, "America/New_York")
	kar := mustLoc(t, "Asia/Karachi")
	msc := mustLoc(t, "Europe/Moscow")

	configs := []struct {
		sym, iv  string
		eth, rth bool
		base     int64
		ivMs     int64
	}{
		{"SSE:000001", "30m", false, false, ts(sh, "2006-01-02 15:04", "2026-12-28 14:30"), 30 * 60_000},
		{"SSE:000001", "30m", false, false, ts(sh, "2006-01-02 15:04", "2026-12-28 14:45"), 30 * 60_000}, // off-grid base
		{"SSE:000001", "5m", false, false, ts(sh, "2006-01-02 15:04", "2026-12-28 14:55"), 5 * 60_000},
		{"SSE:000001", "1d", false, false, ts(sh, "2006-01-02 15:04", "2026-12-25 09:30"), 86_400_000},
		{"SSE:000001", "2d", false, false, ts(sh, "2006-01-02 15:04", "2026-12-25 09:30"), 2 * 86_400_000},
		{"HKEX:00700", "2h", false, false, ts(sh, "2006-01-02 15:04", "2026-12-28 14:00"), 2 * 3_600_000},
		{"US:AAPL", "15m", false, false, ts(ny, "2006-01-02 15:04", "2026-03-06 15:45"), 15 * 60_000},
		{"CME:NQ", "1h", false, false, ts(ny, "2006-01-02 15:04", "2026-12-25 16:00"), 3_600_000},
		{"PSX:HBL", "30m", false, false, ts(kar, "2006-01-02 15:04", "2026-12-24 15:00"), 30 * 60_000},
		{"MOEX:SBER", "1h", false, false, ts(msc, "2006-01-02 15:04", "2026-12-25 22:50"), 3_600_000},
		{"SHFE:au", "15m", false, false, ts(sh, "2006-01-02 15:04", "2026-12-25 23:45"), 15 * 60_000},
		{"FX:EURUSD", "1h", false, false, ts(time.UTC, "2006-01-02 15:04", "2026-12-25 23:00"), 3_600_000},
		{"BTCUSDT", "1h", false, false, ts(time.UTC, "2006-01-02 15:04", "2026-12-28 14:00"), 3_600_000},
	}

	deltas := []float64{-10000, -50.25, -8, -1.75, -1, -0.5, -0.1, 0, 0.1, 0.5, 1, 1.75, 6, 18, 24, 50.25, 10000}
	for _, cfg := range configs {
		sc := ScheduleFor(named(cfg.sym), cfg.iv, cfg.eth, cfg.rth)
		for _, d := range deltas {
			tm := sc.Step(cfg.base, d, cfg.ivMs)
			got := sc.Offset(cfg.base, tm, cfg.ivMs)
			if math.Abs(got-d) > 1e-4 {
				t.Errorf("%s %s delta=%v: Offset(Step)=%v (t=%d)", cfg.sym, cfg.iv, d, got, tm)
			}
		}
	}
}

// Starts is where the chart's separators go: where each market's own hours,
// weeks and months open.
func TestInstrumentStarts(t *testing.T) {
	const at = "2006-01-02 15:04"
	sh, ny := mustLoc(t, "Asia/Shanghai"), mustLoc(t, "America/New_York")
	for _, c := range []struct {
		id, iv    string
		loc       *time.Location
		bar, want string
	}{
		{"SSE:600519", "1h", sh, "2026-12-29 13:30", "2026-12-29 13:00"}, // after lunch
		{"SHFE:au", "4h", sh, "2026-12-25 22:00", "2026-12-25 20:00"},
		{"SHFE:au", "1w", sh, "2026-12-25 22:00", "2026-12-25 21:00"}, // Friday's night is next week's
		{"SHFE:au", "1w", sh, "2026-12-25 14:00", "2026-12-18 21:00"},
		{"CME:NQ", "1w", ny, "2026-12-30 10:00", "2026-12-27 18:00"},
		{"US:AAPL", "1M", ny, "2026-12-30 10:00", "2026-12-01 09:30"},
	} {
		in, _ := InstrumentOf(c.id)
		iv, _ := ParseInterval(c.iv)
		if got := in.Starts(iv, false, false)(ts(c.loc, at, c.bar)); got != ts(c.loc, at, c.want) {
			t.Errorf("%s: the %s bar holding %s opens at %s, want %s", c.id, c.iv, c.bar, time.UnixMilli(got).In(c.loc).Format(at), c.want)
		}
	}
}
