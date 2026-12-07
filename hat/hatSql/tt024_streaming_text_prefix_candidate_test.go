package hatSql

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// tt024CurrentTextContainsPrefix freezes the current scan matcher for parity
// checks and later same-source measurements.
func tt024CurrentTextContainsPrefix(value, prefix string) bool {
	prefixTokens := TextTokens(prefix)
	if len(prefixTokens) != 1 {
		return false
	}
	for _, token := range TextTokens(value) {
		if strings.HasPrefix(token, prefixTokens[0]) {
			return true
		}
	}
	return false
}

// tt024StreamingTextContainsPrefix is a test-only prototype that scans the
// value without allocating its lower-cased string and distinct-token set.
func tt024StreamingTextContainsPrefix(value, prefix string) bool {
	prefixTokens := TextTokens(prefix)
	if len(prefixTokens) != 1 {
		return false
	}
	prefixToken := prefixTokens[0]
	for index := 0; index < len(value); {
		runeValue, size := utf8.DecodeRuneInString(value[index:])
		if !tt024IsTextTokenRune(runeValue) {
			index += size
			continue
		}

		tokenStart := index
		for index < len(value) {
			runeValue, size = utf8.DecodeRuneInString(value[index:])
			if !tt024IsTextTokenRune(runeValue) {
				break
			}
			index += size
		}
		if tt024StreamingTokenHasPrefix(value[tokenStart:index], prefixToken) {
			return true
		}
	}
	return false
}

func tt024IsTextTokenRune(runeValue rune) bool {
	return unicode.IsLetter(runeValue) || unicode.IsNumber(runeValue)
}

func tt024StreamingTokenHasPrefix(token, prefix string) bool {
	tokenIndex, prefixIndex := 0, 0
	for prefixIndex < len(prefix) {
		if tokenIndex >= len(token) {
			return false
		}
		tokenRune, tokenSize := utf8.DecodeRuneInString(token[tokenIndex:])
		prefixRune, prefixSize := utf8.DecodeRuneInString(prefix[prefixIndex:])
		if unicode.ToLower(tokenRune) != unicode.ToLower(prefixRune) {
			return false
		}
		tokenIndex += tokenSize
		prefixIndex += prefixSize
	}
	return true
}

func TestTT024StreamingTextPrefixCandidateParity(t *testing.T) {
	malformed := string([]byte{0xff})
	tests := []struct {
		name   string
		value  string
		prefix string
		want   bool
	}{
		{name: "ASCII case-insensitive prefix", value: "Cacheable record", prefix: "CAC", want: true},
		{name: "token after punctuation", value: "pre-cacheable", prefix: "cache", want: true},
		{name: "must begin at token boundary", value: "precacheable", prefix: "cache", want: false},
		{name: "multiple value tokens", value: "ordinary database cache", prefix: "cache", want: true},
		{name: "repeated identical query token", value: "CACHE index", prefix: "cache cache", want: true},
		{name: "multiple distinct query tokens", value: "cache index", prefix: "cache index", want: false},
		{name: "Unicode case folding", value: "Résumé café", prefix: "RÉSU", want: true},
		{name: "Unicode number token", value: "رقم ١٢٣", prefix: "١٢", want: true},
		{name: "Unicode mixed token scan", value: "Ωmega 東京 café", prefix: "東京", want: true},
		{name: "prefix longer than token", value: "cache", prefix: "cacheable", want: false},
		{name: "empty query", value: "cache", prefix: "", want: false},
		{name: "punctuation-only query", value: "cache", prefix: "!!!", want: false},
		{name: "malformed UTF-8 in value", value: malformed + "Cache", prefix: "cac", want: true},
		{name: "malformed UTF-8 query has no token", value: "cache", prefix: malformed, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			want := tt024CurrentTextContainsPrefix(test.value, test.prefix)
			if want != test.want {
				t.Fatalf("frozen matcher = %t, want %t", want, test.want)
			}
			got := textContainsPrefix(test.value, test.prefix)
			if got != want {
				t.Errorf("production matcher = %t, frozen matcher = %t", got, want)
			}
			candidate := tt024StreamingTextContainsPrefix(test.value, test.prefix)
			if candidate != want {
				t.Errorf("streaming candidate = %t, frozen matcher = %t", candidate, want)
			}
		})
	}
}
