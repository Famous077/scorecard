// Copyright 2026 OpenSSF Scorecard Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clients

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// tooManyRequestsServer responds with HTTP 429 to the first `limited`
// requests and with HTTP 200 after that. It counts requests, the connections
// the client opens, and the connections it closes.
type tooManyRequestsServer struct {
	*httptest.Server
	requests    atomic.Int32
	openedConns atomic.Int32
	closedConns atomic.Int32
}

func newTooManyRequestsServer(t *testing.T, limited int32) *tooManyRequestsServer {
	t.Helper()
	srv := &tooManyRequestsServer{}
	srv.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if srv.requests.Add(1) <= limited {
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			srv.openedConns.Add(1)
		case http.StateClosed:
			srv.closedConns.Add(1)
		default:
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func TestExpBackoffTransport_CancelledDuringBackoff(t *testing.T) {
	t.Parallel()
	srv := newTooManyRequestsServer(t, 1<<30)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("http.NewRequestWithContext: %v", err)
	}

	start := time.Now()
	resp, err := (&expBackoffTransport{numRetries: 3}).RoundTrip(req)
	elapsed := time.Since(start)
	if resp != nil {
		resp.Body.Close()
		t.Errorf("expected no response, got status %d", resp.StatusCode)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded, got %v", err)
	}
	// The first backoff is one second; a cancelled request must not wait for it.
	if elapsed >= 500*time.Millisecond {
		t.Errorf("expected RoundTrip to return promptly after cancellation, took %s", elapsed)
	}
}

func TestExpBackoffTransport_ExhaustsRetries(t *testing.T) {
	t.Parallel()
	srv := newTooManyRequestsServer(t, 1<<30)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("http.NewRequestWithContext: %v", err)
	}

	start := time.Now()
	resp, err := (&expBackoffTransport{numRetries: 2}).RoundTrip(req)
	elapsed := time.Since(start)
	if resp != nil {
		resp.Body.Close()
		t.Errorf("expected no response, got status %d", resp.StatusCode)
	}
	if !errors.Is(err, errTooManyRequests) {
		t.Errorf("expected errTooManyRequests, got %v", err)
	}
	if got := srv.requests.Load(); got != 2 {
		t.Errorf("expected 2 requests, got %d", got)
	}
	// Backoff waits of 1s and 2s follow the two attempts.
	if elapsed < 3*time.Second {
		t.Errorf("expected backoff of at least 3s, took %s", elapsed)
	}
	// Closing a discarded 429 response either closes its connection or lets the
	// next attempt reuse it. Either way, at most the last connection is still
	// open; a response left unclosed keeps its connection open and unusable.
	if open := srv.openedConns.Load() - srv.closedConns.Load(); open > 1 {
		t.Errorf("expected at most 1 open connection, got %d", open)
	}
}

func TestExpBackoffTransport_RetriesUntilSuccess(t *testing.T) {
	t.Parallel()
	srv := newTooManyRequestsServer(t, 1)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("http.NewRequestWithContext: %v", err)
	}

	resp, err := (&expBackoffTransport{numRetries: 3}).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}
	if got := srv.requests.Load(); got != 2 {
		t.Errorf("expected 2 requests, got %d", got)
	}
}
