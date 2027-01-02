package market

import (
	"strings"
	"time"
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

// bridgeOf is what the name of a bridge's market alone tells: its code. Until
// the bridge says otherwise it trades round the clock, its day UTC's.
func bridgeOf(id string) (Instrument, bool) {
	_, code, _ := strings.Cut(id, ":")
	if !IsBridge(id) || code == "" {
		return Instrument{}, false
	}
	return Instrument{ID: id, Code: code, Loc: time.UTC, Closes: 24 * time.Hour}, true
}
