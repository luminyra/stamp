package stamp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/luminyra/stamp"
)

func Example() {
	store, err := stamp.NewMemory(10_000)
	if err != nil {
		log.Fatal(err)
	}
	keys, err := stamp.New(store, stamp.Config{})
	if err != nil {
		log.Fatal(err)
	}

	type Order struct {
		Item  string
		Count int
	}
	orders := 0
	place := func(tenant, key string, o Order) {
		fp, err := stamp.FingerprintOf("place order", o)
		if err != nil {
			log.Fatal(err)
		}
		req := stamp.Request{Scope: tenant, Key: key, Fingerprint: fp}
		id, replayed, err := keys.Do(context.Background(), req, func(context.Context) (string, error) {
			orders++
			return fmt.Sprintf("order-%d", orders), nil
		})
		fmt.Printf("%q replayed=%v err=%v\n", id, replayed, err)
	}
	place("acme", "k1", Order{"tea", 2})
	place("acme", "k1", Order{"tea", 2})   // a retry
	place("acme", "k1", Order{"tea", 3})   // the same key for another order
	place("globex", "k1", Order{"tea", 3}) // another tenant
	// Output:
	// "order-1" replayed=false err=<nil>
	// "order-1" replayed=true err=<nil>
	// "" replayed=false err=stamp: key was used with different parameters
	// "order-2" replayed=false err=<nil>
}

func ExampleStamper_Middleware() {
	store, _ := stamp.NewMemory(10_000)
	keys, _ := stamp.New(store, stamp.Config{})

	created := 0
	create := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		created++
		w.Header().Set("Location", fmt.Sprintf("/orders/%d", created))
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "order %d", created)
	})
	tenant := func(r *http.Request) (string, error) {
		// Set by the authentication outside this middleware.
		return r.Header.Get("X-Authenticated-Tenant"), nil
	}
	h := keys.Middleware(tenant, stamp.HTTPConfig{Docs: "https://developer.example.com/idempotency"})(create)

	send := func(key, body string) {
		r := httptest.NewRequest("POST", "/orders", strings.NewReader(body))
		r.Header.Set("X-Authenticated-Tenant", "acme")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code >= 400 {
			var p struct{ Title string }
			_ = json.Unmarshal(w.Body.Bytes(), &p)
			fmt.Println(w.Code, p.Title)
			return
		}
		fmt.Printf("%d %s replayed=%q\n", w.Code, w.Body, w.Header().Get("Idempotent-Replayed"))
	}
	send(`"8e03978e-40d5-43e8-bc93-6894a57f9324"`, "tea")
	send(`"8e03978e-40d5-43e8-bc93-6894a57f9324"`, "tea")
	send(`"8e03978e-40d5-43e8-bc93-6894a57f9324"`, "milk")
	send("", "tea")
	// Output:
	// 201 order 1 replayed=""
	// 201 order 1 replayed="true"
	// 422 Idempotency-Key is already used
	// 400 Idempotency-Key is missing
}

// When an attempt ended without an outcome, the next one is told, so that it
// can look for the work before doing it again.
func ExampleRecovered() {
	store, _ := stamp.NewMemory(10_000)
	keys, _ := stamp.New(store, stamp.Config{Lease: 20 * time.Millisecond}) // short, for the example

	charge := func(ctx context.Context) (string, error) {
		if stamp.Recovered(ctx) {
			fmt.Println("asking the provider about the earlier attempt")
			return "charge-1", nil
		}
		return "", fmt.Errorf("provider timed out: %w", stamp.ErrUncertain)
	}
	req := stamp.Request{Scope: "acme", Key: "k1", Fingerprint: stamp.FingerprintBytes([]byte("charge"), []byte("500 USD"))}
	for range 2 {
		id, _, err := keys.Do(context.Background(), req, charge)
		fmt.Printf("%q %v\n", id, err)
		time.Sleep(30 * time.Millisecond)
	}
	// Output:
	// "" provider timed out: stamp: outcome is uncertain
	// asking the provider about the earlier attempt
	// "charge-1" <nil>
}

// An interceptor for an RPC framework needs only Do: it records the encoded
// response, and business refusals with it. Any other error releases the key.
func ExampleStamper_Do_interceptor() {
	type handler func(ctx context.Context, req []byte) ([]byte, error)
	errDeclined := errors.New("card declined")

	intercept := func(keys *stamp.Stamper, tenant, key, method string, body []byte, next handler) ([]byte, error) {
		type outcome struct {
			Response []byte
			Declined bool
		}
		req := stamp.Request{Scope: tenant, Key: key, Fingerprint: stamp.FingerprintBytes([]byte(method), body)}
		out, _, err := keys.Do(context.Background(), req, func(ctx context.Context) (outcome, error) {
			res, err := next(ctx, body)
			if errors.Is(err, errDeclined) {
				return outcome{Declined: true}, nil
			}
			return outcome{Response: res}, err
		})
		if errors.Is(err, stamp.ErrUnrecorded) {
			log.Print(err) // the work is done, so answer the client
			err = nil
		}
		if err == nil && out.Declined {
			err = errDeclined
		}
		return out.Response, err
	}

	store, _ := stamp.NewMemory(10_000)
	keys, _ := stamp.New(store, stamp.Config{})
	for range 2 {
		_, err := intercept(keys, "acme", "k1", "/shop.Payments/Charge", []byte("500 USD"), func(context.Context, []byte) ([]byte, error) {
			fmt.Println("charging")
			return nil, errDeclined
		})
		fmt.Println(err)
	}
	// Output:
	// charging
	// card declined
	// card declined
}

func ExampleNewSQL() {
	// db is a *sql.DB opened with any driver for the dialect.
	var db stamp.DB = unopened{}
	store, err := stamp.NewSQL(db, stamp.SQLConfig{Dialect: stamp.SQLite})
	if err != nil {
		log.Fatal(err)
	}
	for _, stmt := range store.Schema() {
		fmt.Println(stmt + ";")
	}
	// Output:
	// CREATE TABLE IF NOT EXISTS stamp_keys (
	// 	scope       TEXT NOT NULL,
	// 	key         TEXT NOT NULL,
	// 	fingerprint BLOB NOT NULL,
	// 	owner       TEXT NOT NULL,
	// 	state       TEXT NOT NULL,
	// 	attempt     INTEGER NOT NULL,
	// 	result      BLOB,
	// 	lease_until INTEGER NOT NULL,
	// 	expires_at  INTEGER NOT NULL,
	// 	PRIMARY KEY (scope, key)
	// );
	// CREATE INDEX IF NOT EXISTS stamp_keys_expires_at ON stamp_keys (expires_at);
}

type unopened struct{ stamp.DB }

func ExampleFingerprintOf() {
	type Order struct {
		Item string
		Note string `json:",omitzero"`
	}
	a, _ := stamp.FingerprintOf("place order", Order{Item: "tea"})
	b, _ := stamp.FingerprintOf("place order", Order{Item: "tea"})
	c, _ := stamp.FingerprintOf("cancel order", Order{Item: "tea"})
	fmt.Println(a == b, a == c)
	// Output: true false
}
