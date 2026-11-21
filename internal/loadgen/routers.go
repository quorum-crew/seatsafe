package loadgen

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	seatsafev1 "github.com/quorum-crew/seatsafe/gen/seatsafe/v1"
)

// Routers is a connection pool to each of several routers, one of which is
// current. Every call goes to the current router. A call that fails in a way
// that says the router may be gone (UNAVAILABLE, which is also what a refused
// or broken connection gives, or DEADLINE_EXCEEDED, the attempt's own
// timeout) makes the next router current, so the retry of that order, with
// the same request_id, goes there. Several calls failing on one router move
// on only once.
type Routers struct {
	addrs []string
	pools []*Pool
	cur   atomic.Uint64
	moves atomic.Int64
}

// ParseRouters splits a comma-separated list of addresses.
func ParseRouters(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

// DialRouters opens conns connections to each router; the current one is
// first, modulo their number.
func DialRouters(addrs []string, first, conns int, opts ...grpc.DialOption) (*Routers, error) {
	if len(addrs) == 0 {
		return nil, errors.New("loadgen: no router address")
	}
	r := &Routers{addrs: addrs}
	for _, a := range addrs {
		p, err := Dial(a, conns, opts...)
		if err != nil {
			r.Close()
			return nil, err
		}
		r.pools = append(r.pools, p)
	}
	r.cur.Store(uint64(first % len(addrs)))
	return r, nil
}

// Close closes every connection.
func (r *Routers) Close() {
	for _, p := range r.pools {
		p.Close()
	}
}

// Current is the address calls go to now.
func (r *Routers) Current() string { return r.addrs[r.cur.Load()%uint64(len(r.addrs))] }

// Moves is how many times the current router changed.
func (r *Routers) Moves() int64 { return r.moves.Load() }

func (r *Routers) pick() (uint64, *Pool) {
	i := r.cur.Load()
	return i, r.pools[i%uint64(len(r.pools))]
}

// after moves on from router i if err says it may be gone and no other call
// moved on from it already.
func (r *Routers) after(i uint64, err error) {
	if len(r.pools) < 2 || err == nil {
		return
	}
	if c := status.Code(err); c != codes.Unavailable && c != codes.DeadlineExceeded {
		return
	}
	if r.cur.CompareAndSwap(i, i+1) {
		r.moves.Add(1)
	}
}

// Book makes one BookSeats call on the current router.
func (r *Routers) Book(ctx context.Context, req *seatsafev1.BookSeatsRequest) (*seatsafev1.BookSeatsResponse, error) {
	i, p := r.pick()
	resp, err := p.Book(ctx, req)
	r.after(i, err)
	return resp, err
}

// List reads one section's free seats from the current router.
func (r *Routers) List(ctx context.Context, s Section) ([]string, error) {
	i, p := r.pick()
	free, err := p.List(ctx, s)
	r.after(i, err)
	return free, err
}
