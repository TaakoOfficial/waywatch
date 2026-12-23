package api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/TaakoOfficial/waywatch/internal/providers"
)

type artSource struct {
	calls atomic.Int64
	size  int
	wait  chan struct{}
	err   error
}

func (a *artSource) Image(ctx context.Context, id, kind string, w int) (io.ReadCloser, string, error) {
	a.calls.Add(1)
	if a.wait != nil {
		<-a.wait
	}
	if a.err != nil {
		return nil, "", a.err
	}
	return io.NopCloser(bytes.NewReader(make([]byte, a.size))), "image/jpeg", nil
}

func TestArtworkIsReadOncePerImage(t *testing.T) {
	var a artwork
	src := &artSource{size: 1000, wait: make(chan struct{})}
	k := artKey{from: src, id: "1", kind: "primary", width: 300}

	// The first browser leaves before the image arrives; the others get it.
	ctx, cancel := context.WithCancel(context.Background())
	gone := make(chan error)
	go func() { _, _, err := a.get(ctx, k); gone <- err }()
	cancel()
	if err := <-gone; err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if b, ct, err := a.get(context.Background(), k); err != nil || len(b) != 1000 || ct != "image/jpeg" {
				t.Errorf("got %d bytes, %q, %v", len(b), ct, err)
			}
		})
	}
	close(src.wait)
	wg.Wait()
	if n := src.calls.Load(); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
	// Another size and another server instance are other images.
	for _, k := range []artKey{{src, "1", "primary", 600}, {&artSource{size: 5}, "1", "primary", 300}} {
		if _, _, err := a.get(context.Background(), k); err != nil {
			t.Fatal(err)
		}
	}
	if n := src.calls.Load(); n != 2 {
		t.Fatalf("%d requests, want 2", n)
	}
}

func TestArtworkMemoryIsBounded(t *testing.T) {
	var a artwork
	src := &artSource{size: 1 << 20}
	for i := range 80 {
		_, _, _ = a.get(context.Background(), artKey{from: src, id: fmt.Sprint(i)})
	}
	if a.size > artMaxBytes || len(a.entries) != a.order.Len() || len(a.entries) < 20 {
		t.Fatalf("size %d, %d entries, %d ordered", a.size, len(a.entries), a.order.Len())
	}
	big := &artSource{size: artMaxImage + 1}
	if b, _, err := a.get(context.Background(), artKey{from: big}); err != nil || len(b) != big.size {
		t.Fatalf("large image: %d bytes, %v", len(b), err)
	}
	if _, ok := a.entries[artKey{from: big}]; ok {
		t.Fatal("a large image was kept")
	}
	huge := &artSource{size: artLimit + 1}
	if _, _, err := a.get(context.Background(), artKey{from: huge}); err == nil {
		t.Fatal("an image over the limit was served")
	}
}

func TestArtworkRemembersMissingImages(t *testing.T) {
	var a artwork
	src := &artSource{err: &providers.Error{Kind: providers.ErrNotFound, Op: "image"}}
	for range 5 {
		if _, _, err := a.get(context.Background(), artKey{from: src, id: "x"}); err == nil {
			t.Fatal("want an error")
		}
	}
	if n := src.calls.Load(); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
}
