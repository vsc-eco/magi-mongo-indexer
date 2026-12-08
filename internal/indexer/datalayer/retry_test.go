package datalayer

import (
	"errors"
	"io"
	"testing"

	"github.com/lib/pq"
)

// Only database-side failures are retried; a refused row goes straight to
// the dead letters (INDEXER-INSERT-FAIL-LOST-1).
func TestRetryable(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&pq.Error{Code: "08006"}, true},  // connection failure
		{&pq.Error{Code: "57014"}, true},  // statement timeout
		{&pq.Error{Code: "57P01"}, true},  // admin shutdown
		{&pq.Error{Code: "40P01"}, true},  // deadlock
		{&pq.Error{Code: "53300"}, true},  // too many connections
		{&pq.Error{Code: "22021"}, false}, // NUL / bad UTF-8 in text
		{&pq.Error{Code: "22P02"}, false}, // bad numeric
		{&pq.Error{Code: "23514"}, false}, // check violation
		{&pq.Error{Code: "42703"}, false}, // missing column
		{io.EOF, true},
		{errors.New("driver: bad connection"), true},
	}
	for _, c := range cases {
		if got := retryable(c.err); got != c.want {
			t.Errorf("retryable(%v) = %v, want %v", c.err, got, c.want)
		}
	}
	calls := 0
	_ = WriteWithRetry(func() error { calls++; return &pq.Error{Code: "23514"} })
	if calls != 1 {
		t.Errorf("a refused row was written %d times, want 1", calls)
	}
	calls = 0
	_ = WriteWithRetry(func() error { calls++; return &pq.Error{Code: "08006"} })
	if calls != 1+len(writeBackoff) {
		t.Errorf("a connection failure was tried %d times, want %d", calls, 1+len(writeBackoff))
	}
}
