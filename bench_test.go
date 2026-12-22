package stamp_test

import (
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/luminyra/stamp"
)

func BenchmarkDo(b *testing.B) {
	b.Run("fresh", func(b *testing.B) {
		s := newStamper(b, newMemory(b, b.N+1<<20), stamp.Config{})
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			i++
			if _, _, err := s.Do(b.Context(), request(strconv.Itoa(i), "p"), value("result")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("replay", func(b *testing.B) {
		s := newStamper(b, nil, stamp.Config{})
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := s.Do(b.Context(), request("k", "p"), value("result")); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkMiddlewareReplay(b *testing.B) {
	a := newAPI(b, nil, stamp.Config{}, stamp.HTTPConfig{}, created)
	body := strings.Repeat("x", 1024)
	b.ReportAllocs()
	for b.Loop() {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, post("/", testKey, body))
		if w.Code != 201 {
			b.Fatal(w.Code)
		}
	}
}

func BenchmarkFingerprintOf(b *testing.B) {
	params := map[string]any{"item": "tea", "count": 2, "address": strings.Repeat("a", 200)}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := stamp.FingerprintOf("order", params); err != nil {
			b.Fatal(err)
		}
	}
}
