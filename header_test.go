package stamp

import (
	"strings"
	"testing"
)

func TestParseKey(t *testing.T) {
	long := strings.Repeat("k", MaxKeyLength)
	for _, tt := range []struct {
		value string
		bare  bool
		key   string
		err   error
	}{
		{`"8e03978e-40d5-43e8-bc93-6894a57f9324"`, false, "8e03978e-40d5-43e8-bc93-6894a57f9324", nil},
		{`  "a b"  `, false, "a b", nil},
		{`"a\"b\\c"`, false, `a"b\c`, nil},
		{`"tenant-4821:1007"`, true, "tenant-4821:1007", nil},
		{`"k";a;b=1;c="x;\"y";d=tok/en;e=:YWJj:; *f=?1;g=@12;h=1.5`, false, "k", nil},
		{`"` + long + `"`, false, long, nil},
		{`"` + strings.Repeat(`\"`, MaxKeyLength) + `"`, false, strings.Repeat(`"`, MaxKeyLength), nil},
		{`"` + long + `k"`, false, "", errKeyLength},
		{long + "k", true, "", errKeyLength},
		{strings.Repeat("k", maxHeader+1), true, "", errKeyLength},
		{``, false, "", errKeyEmpty},
		{` `, true, "", errKeyEmpty},
		{`""`, false, "", errKeyEmpty},
		{`k`, false, "", errKeySyntax},
		{`k`, true, "k", nil},
		{`8e03978e-40d5-43e8-bc93-6894a57f9324`, true, "8e03978e-40d5-43e8-bc93-6894a57f9324", nil},
		{`a, b`, true, "", errKeySyntax},
		{`a;b`, true, "", errKeySyntax},
		{`a"b`, true, "", errKeySyntax},
		{`a\b`, true, "", errKeySyntax},
		{"é", true, "", errKeySyntax},
		{`"k`, true, "", errKeySyntax},
		{`"k\`, true, "", errKeySyntax},
		{`"k\n"`, false, "", errKeySyntax},
		{"\"k\t\"", false, "", errKeySyntax},
		{`"é"`, false, "", errKeySyntax},
		{`"a", "b"`, true, "", errKeySyntax},
		{`"a" ;b`, false, "", errKeySyntax},
		{`"a";`, false, "", errKeySyntax},
		{`"a";B`, false, "", errKeySyntax},
		{`"a";1b`, false, "", errKeySyntax},
		{`"a";b=`, false, "", errKeySyntax},
		{`"a";b="x`, false, "", errKeySyntax},
		{`"a";b=1,"c"`, false, "", errKeySyntax},
	} {
		if key, err := parseKey(tt.value, tt.bare); key != tt.key || err != tt.err {
			t.Errorf("parseKey(%q, %v) = %q, %v, want %q, %v", tt.value, tt.bare, key, err, tt.key, tt.err)
		}
	}
}

func FuzzParseKey(f *testing.F) {
	for _, s := range []string{`"key"`, `key`, `"a\"b";c=1`, `"a";b="c"`, `""`, "\"\xff\""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, value string) {
		key, err := parseKey(value, false)
		if err != nil {
			if key != "" {
				t.Fatalf("key %q with an error", key)
			}
			return
		}
		if checkName("key", key) != nil {
			t.Fatalf("accepted %q", key)
		}
		quoted := `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(key) + `"`
		if again, err := parseKey(quoted, false); err != nil || again != key {
			t.Fatalf("%q does not survive quoting: %q, %v", key, again, err)
		}
		if same, err := parseKey(value, true); err != nil || same != key {
			t.Fatalf("%q reads %q, %v if bare keys are allowed", value, same, err)
		}
	})
}

func FuzzDecodeResponse(f *testing.F) {
	f.Add(encodeResponse(201, map[string][]string{"Location": {"/orders/1"}}, []byte("body")))
	f.Add([]byte{})
	f.Add([]byte{1, 0xff, 0xff, 0xff, 0xff, '{'})
	f.Add(encodeResponse(20, nil, nil))
	f.Fuzz(func(t *testing.T, data []byte) {
		status, header, body, err := decodeResponse(data)
		if err != nil {
			return
		}
		s2, h2, b2, err := decodeResponse(encodeResponse(status, header, body))
		if err != nil || s2 != status || len(h2) != len(header) || string(b2) != string(body) {
			t.Fatalf("%d %v %q becomes %d %v %q, %v", status, header, body, s2, h2, b2, err)
		}
	})
}
