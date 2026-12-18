package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
)

func newServerForTest(base context.Context) (*server, *bytes.Buffer) {
	var buf bytes.Buffer
	s := &server{
		out:      &writer{w: bufio.NewWriter(&buf)},
		base:     base,
		inflight: map[int64]context.CancelFunc{},
	}
	return s, &buf
}

func repliesFrom(t *testing.T, buf *bytes.Buffer) map[int64]reply {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(buf.Bytes()))
	out := map[int64]reply{}
	for {
		var r reply
		err := dec.Decode(&r)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out[r.ID] = r
	}
}

func inflightCount(s *server) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.inflight)
}

func TestServerCancelQueuedSettings(t *testing.T) {
	blocker := make(chan struct{})
	called := make(chan struct{}, 2)
	original := methods["saveSettings"]
	methods["saveSettings"] = method{inline: false, run: func(*server, context.Context, params) (any, error) {
		called <- struct{}{}
		return "ok", nil
	}}
	defer func() {
		methods["saveSettings"] = original
	}()

	base, stop := context.WithCancel(context.Background())
	defer stop()
	s, buf := newServerForTest(base)
	s.settingsDone = blocker
	s.handle(request{ID: 1, Method: "saveSettings"})
	s.handle(request{ID: 2, Method: "saveSettings"})
	s.handle(request{ID: 3, Method: "cancel", Params: json.RawMessage(`{"request":1}`)})
	close(blocker)
	s.wg.Wait()

	select {
	case <-called:
	default:
		t.Fatal("settings request did not dispatch")
	}
	select {
	case <-called:
		t.Fatal("canceled settings request dispatched")
	default:
	}
	replies := repliesFrom(t, buf)
	if replies[1].Error != "已取消" {
		t.Fatalf("canceled request reply: %+v", replies[1])
	}
	if replies[2].Error != "" || replies[2].Result != "ok" {
		t.Fatalf("next request reply: %+v", replies[2])
	}
	if replies[3].Error != "" || replies[3].Result != nil {
		t.Fatalf("cancel reply: %+v", replies[3])
	}
	if n := inflightCount(s); n != 0 {
		t.Fatalf("inflight requests left: %d", n)
	}
}

func TestServerCancelRunning(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan error, 1)
	original := methods["getSettings"]
	methods["getSettings"] = method{inline: false, run: func(_ *server, ctx context.Context, _ params) (any, error) {
		close(started)
		<-ctx.Done()
		err := ctx.Err()
		stopped <- err
		return nil, err
	}}
	defer func() {
		methods["getSettings"] = original
	}()

	base, stop := context.WithCancel(context.Background())
	defer stop()
	s, buf := newServerForTest(base)
	s.handle(request{ID: 7, Method: "getSettings"})
	<-started
	s.handle(request{ID: 8, Method: "cancel", Params: json.RawMessage(`{"request":7}`)})
	if err := <-stopped; !errors.Is(err, context.Canceled) {
		t.Fatalf("running request context error: %v", err)
	}
	s.wg.Wait()

	replies := repliesFrom(t, buf)
	if replies[7].Error != "已取消" {
		t.Fatalf("canceled request reply: %+v", replies[7])
	}
	if replies[8].Error != "" || replies[8].Result != nil {
		t.Fatalf("cancel reply: %+v", replies[8])
	}
	if n := inflightCount(s); n != 0 {
		t.Fatalf("inflight requests left: %d", n)
	}
}

func TestServerCancelUnknownAndZero(t *testing.T) {
	base, stop := context.WithCancel(context.Background())
	defer stop()
	s, buf := newServerForTest(base)
	s.handle(request{ID: 10, Method: "cancel", Params: json.RawMessage(`{"request":99}`)})
	s.handle(request{ID: 11, Method: "cancel", Params: json.RawMessage(`{"request":0}`)})

	replies := repliesFrom(t, buf)
	for _, id := range []int64{10, 11} {
		if replies[id].Error != "" || replies[id].Result != nil {
			t.Fatalf("cancel reply %d: %+v", id, replies[id])
		}
	}
	if n := inflightCount(s); n != 0 {
		t.Fatalf("inflight requests left: %d", n)
	}
}
