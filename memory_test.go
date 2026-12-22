package stamp_test

import (
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/stamp"
	"github.com/luminyra/stamp/stamptest"
)

func newMemory(t testing.TB, limit int) *stamp.Memory {
	m, err := stamp.NewMemory(limit)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestMemory(t *testing.T) {
	stamptest.Run(t, stamptest.Harness{
		Synctest: true,
		New: func(t *testing.T) stamptest.Backend {
			return stamptest.Backend{Store: newMemory(t, 1000), Advance: time.Sleep}
		},
	})
}

func TestMemoryFull(t *testing.T) {
	if _, err := stamp.NewMemory(0); !errors.Is(err, stamp.ErrInvalid) {
		t.Fatalf("no room: %v", err)
	}
	synctest.Test(t, func(t *testing.T) {
		m := newMemory(t, 2)
		claim := func(key string) error {
			_, err := m.Claim(t.Context(), request(key, "p"), "a", time.Minute, time.Hour)
			return err
		}
		for i := range 2 {
			if err := claim(fmt.Sprint(i)); err != nil {
				t.Fatal(err)
			}
		}
		if err := claim("2"); !errors.Is(err, stamp.ErrFull) {
			t.Fatalf("third key: %v", err)
		}
		if err := claim("0"); err != nil {
			t.Fatalf("known key: %v", err)
		}
		time.Sleep(time.Hour)
		if err := claim("2"); err != nil {
			t.Fatalf("after the others ended: %v", err)
		}
	})
}

// A stored result must not change with the slices that callers hold.
func TestMemoryCopies(t *testing.T) {
	m := newMemory(t, 1)
	req := request("k", "p")
	if _, err := m.Claim(t.Context(), req, "a", time.Minute, time.Hour); err != nil {
		t.Fatal(err)
	}
	data := []byte("result")
	if err := m.Complete(t.Context(), req, "a", stamp.Result{Data: data}, time.Hour); err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	for range 2 {
		rec, err := m.Claim(t.Context(), req, "b", time.Minute, time.Hour)
		if err != nil || string(rec.Result) != "result" {
			t.Fatalf("%q, %v", rec.Result, err)
		}
		rec.Result[0] = 'X'
	}
}
