package stamp

import (
	"errors"
	"strings"
)

// The errors of parseKey complete the sentence "The Idempotency-Key header".
var (
	errMultipleKeys = errors.New("must be sent once")
	errKeySyntax    = errors.New(`must be a quoted string of printable ASCII characters, such as "8e03978e-40d5-43e8-bc93-6894a57f9324"`)
	errKeyEmpty     = errors.New("must not be empty")
	errKeyLength    = errors.New("must not be longer than 255 characters")
)

// maxHeader bounds the header value that parseKey looks at: a key of
// MaxKeyLength escaped characters, its quotes and some parameters.
const maxHeader = 4 * MaxKeyLength

// parseKey returns the key in a header value: a String item of RFC 9651,
// whose parameters are ignored, since the draft defines none. If bare is
// set, a value that does not start with a quote is the key itself, if it is
// made of printable ASCII characters other than space, quotes, commas,
// semicolons and backslashes.
func parseKey(value string, bare bool) (string, error) {
	if len(value) > maxHeader {
		return "", errKeyLength
	}
	value = strings.Trim(value, " ")
	key, rest, ok := sfString(value)
	switch {
	case ok:
		if !sfParams(rest) {
			return "", errKeySyntax
		}
	case value == "":
		return "", errKeyEmpty
	case bare && !strings.ContainsFunc(value, func(r rune) bool { return r <= ' ' || r >= 0x7f || strings.ContainsRune("\",;\\", r) }):
		key = value
	default:
		return "", errKeySyntax
	}
	if key == "" {
		return "", errKeyEmpty
	}
	if len(key) > MaxKeyLength {
		return "", errKeyLength
	}
	return key, nil
}

// sfString reads a String of RFC 9651 at the start of s.
func sfString(s string) (value, rest string, ok bool) {
	if s == "" || s[0] != '"' {
		return "", s, false
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"':
			return b.String(), s[i+1:], true
		case c == '\\':
			i++
			if i == len(s) || s[i] != '"' && s[i] != '\\' {
				return "", s, false
			}
			b.WriteByte(s[i])
		case c < 0x20 || c > 0x7e:
			return "", s, false
		default:
			b.WriteByte(c)
		}
	}
	return "", s, false
}

// sfParams reports whether s is a sequence of parameters. It checks their
// names and the extent of their values, not every rule for the values.
func sfParams(s string) bool {
	for s != "" {
		if s[0] != ';' {
			return false
		}
		s = strings.TrimLeft(s[1:], " ")
		n := span(s, func(c byte) bool {
			return c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.IndexByte("_-.*", c) >= 0
		})
		if n == 0 || s[0] != '*' && (s[0] < 'a' || s[0] > 'z') {
			return false
		}
		s = s[n:]
		if s == "" || s[0] != '=' {
			continue
		}
		s = s[1:]
		if s != "" && s[0] == '"' {
			var ok bool
			if _, s, ok = sfString(s); !ok {
				return false
			}
			continue
		}
		n = span(s, func(c byte) bool { return c > ' ' && c < 0x7f && strings.IndexByte("\",;", c) < 0 })
		if n == 0 {
			return false
		}
		s = s[n:]
	}
	return true
}

func span(s string, in func(byte) bool) int {
	n := 0
	for n < len(s) && in(s[n]) {
		n++
	}
	return n
}
