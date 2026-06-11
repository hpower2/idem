package idem_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"

	"github.com/hpower2/idem"
)

// Example_paymentsRetries shows a POST /charge endpoint wrapped by the idem
// middleware. A flaky client retries the same charge N times (same
// Idempotency-Key), but the payment processor is invoked exactly once and every
// retry returns the same recorded response.
func Example_paymentsRetries() {
	// charges counts how many times money actually moved.
	var charges int64

	mux := http.NewServeMux()
	mux.HandleFunc("/charge", func(w http.ResponseWriter, r *http.Request) {
		// The real, non-idempotent side effect: charge the customer.
		n := atomic.AddInt64(&charges, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"charge_id":%d,"status":"succeeded"}`, n)
	})

	mw := idem.New(idem.NewMemoryStore())
	srv := httptest.NewServer(mw.Handler(mux))
	defer srv.Close()

	// The client retries the identical request 5 times (e.g. it never saw the
	// response because of a network blip) using one idempotency key.
	const retries = 5
	var lastBody string
	for i := 0; i < retries; i++ {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/charge",
			strings.NewReader(`{"amount":4200,"currency":"usd"}`))
		req.Header.Set("Idempotency-Key", "charge-7f3a")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			panic(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		lastBody = string(b)
	}

	fmt.Printf("charges=%d\n", atomic.LoadInt64(&charges))
	fmt.Printf("response=%s\n", lastBody)
	// Output:
	// charges=1
	// response={"charge_id":1,"status":"succeeded"}
}
