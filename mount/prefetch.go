package mount

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/progrium/dotfs/fsproto"
)

// fetchers is how many files are fetched at once in the background.
const fetchers = 8

// startFetches starts fetching, in the background, every file flagged p or
// r (or below a directory flagged so) that is not cached yet, files
// flagged r first. It returns once the files flagged r are cached, or with
// an error naming those it could not fetch. Files flagged p keep coming
// after it returns.
func (f *FS) startFetches(ctx context.Context) error {
	req, opt := f.collect("/")
	if f.cfg.NoPrefetch {
		opt = nil
	}
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		failed []string
	)
	wg.Add(len(req))
	// One queue, so the required files take the first slots.
	f.fetch(append(req, opt...), func(i int, e fsproto.Entry, err error) {
		if i >= len(req) {
			return
		}
		if err != nil {
			mu.Lock()
			failed = append(failed, fmt.Sprintf("%s: %v", e.Path, err))
			mu.Unlock()
		}
		wg.Done()
	})
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if len(failed) > 0 {
		const show = 5
		more := ""
		if len(failed) > show {
			more = fmt.Sprintf(" (and %d more)", len(failed)-show)
			failed = failed[:show]
		}
		return fmt.Errorf("mount: could not fetch %d of %d required files (flag r): %s%s", len(failed), len(req), strings.Join(failed, "; "), more)
	}
	if len(req) > 0 {
		f.logf("fetched %d required files", len(req))
	}
	return nil
}

// fetchBelow fetches the files at or below p that are flagged p or r, or
// are below a directory flagged so, and are not cached yet.
func (f *FS) fetchBelow(p string) {
	req, opt := f.collect(p)
	if !f.cfg.NoPrefetch {
		req = append(req, opt...)
	}
	f.fetch(req, nil)
}

// stopFetches cancels the background fetches and waits for them to end.
func (f *FS) stopFetches() {
	f.bgCancel()
	f.bgWG.Wait()
}

// collect returns the uncached files at or below p that are required (flag
// r on them or a directory above them) and those only to be prefetched
// (flag p).
func (f *FS) collect(p string) (req, opt []fsproto.Entry) {
	req, opt = f.flaggedBelow(p)
	return f.uncached(req), f.uncached(opt)
}

func (f *FS) uncached(es []fsproto.Entry) []fsproto.Entry {
	out := es[:0]
	for _, e := range es {
		if !f.cache.has(key(e)) {
			out = append(out, e)
		}
	}
	return out
}

// flaggedBelow is collect without the cache check, under f.mu.
func (f *FS) flaggedBelow(p string) (req, opt []fsproto.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.t.root
	r, pre := flagged(n.e.Flags)
	for _, c := range split(p) {
		if n = n.kids[c]; n == nil {
			return nil, nil
		}
		nr, np := flagged(n.e.Flags)
		r, pre = r || nr, pre || np
	}
	var rec func(p string, n *node, r, pre bool)
	rec = func(p string, n *node, r, pre bool) {
		nr, np := flagged(n.e.Flags)
		r, pre = r || nr, pre || np
		if n.e.Type == fsproto.TypeFile && (r || pre) {
			e := n.e
			e.Path = p
			if r {
				req = append(req, e)
			} else {
				opt = append(opt, e)
			}
		}
		for name, k := range n.kids {
			rec(fsproto.Join(p, name), k, r, pre)
		}
	}
	rec(p, n, r, pre)
	return req, opt
}

// flagged reports whether flags require (r) or prefetch (p or r) content.
func flagged(fl fsproto.Flags) (req, pre bool) {
	return fl.Has(fsproto.FlagRequire), fl.Prefetch()
}

// fetch downloads es into the cache in the background, at most fetchers
// at a time and in order, and calls done, if not nil, for each with the
// result. A fetch that ends because the FS is closing reports its error.
func (f *FS) fetch(es []fsproto.Entry, done func(int, fsproto.Entry, error)) {
	if len(es) == 0 {
		return
	}
	f.bgWG.Add(1)
	go func() {
		defer f.bgWG.Done()
		got := 0
		var mu sync.Mutex
		var wg sync.WaitGroup
		for i, e := range es {
			select {
			case f.fetchSem <- struct{}{}:
			case <-f.bg.Done():
				if done != nil {
					for j := i; j < len(es); j++ {
						done(j, es[j], f.bg.Err())
					}
				}
				wg.Wait()
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := f.cache.get(f.bg, f.conn, e)
				<-f.fetchSem
				if err == nil {
					mu.Lock()
					got++
					mu.Unlock()
				} else if !errors.Is(err, context.Canceled) {
					f.logf("prefetch %s: %v", e.Path, err)
				}
				if done != nil {
					done(i, e, err)
				}
			}()
		}
		wg.Wait()
		if got > 1 {
			f.logf("prefetched %d files", got)
		}
	}()
}
