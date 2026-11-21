package loadgen

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	seatsafev1 "github.com/quorum-crew/seatsafe/gen/seatsafe/v1"
)

// stubRouter answers BookSeats as its mode says: "ok", "down"
// (UNAVAILABLE) or "hang" (until the call's deadline). It records the
// request ids it saw.
type stubRouter struct {
	seatsafev1.UnimplementedBookingServiceServer
	mode atomic.Value
	mu   sync.Mutex
	seen []string
}

func (s *stubRouter) BookSeats(ctx context.Context, req *seatsafev1.BookSeatsRequest) (*seatsafev1.BookSeatsResponse, error) {
	s.mu.Lock()
	s.seen = append(s.seen, req.GetRequestId())
	s.mu.Unlock()
	switch s.mode.Load() {
	case "down":
		return nil, status.Error(codes.Unavailable, "router going away")
	case "hang":
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &seatsafev1.BookSeatsResponse{Outcome: seatsafev1.BookingOutcome_BOOKING_OUTCOME_CONFIRMED}, nil
}

func (s *stubRouter) requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.seen...)
}

// stubRouters serves one stubRouter per name over bufconn and returns the
// dial option that reaches them by name.
func stubRouters(t *testing.T, names ...string) (map[string]*stubRouter, grpc.DialOption) {
	t.Helper()
	stubs, lis := map[string]*stubRouter{}, map[string]*bufconn.Listener{}
	for _, n := range names {
		s := &stubRouter{}
		s.mode.Store("ok")
		l := bufconn.Listen(1 << 20)
		gs := grpc.NewServer()
		seatsafev1.RegisterBookingServiceServer(gs, s)
		go func() { _ = gs.Serve(l) }()
		t.Cleanup(gs.Stop)
		stubs[n], lis[n] = s, l
	}
	return stubs, grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) { return lis[addr].DialContext(ctx) })
}

func dialStubs(t *testing.T, dial grpc.DialOption, first int, names ...string) *Routers {
	t.Helper()
	var addrs []string
	for _, n := range names {
		addrs = append(addrs, "passthrough:///"+n)
	}
	r, err := DialRouters(addrs, first, 2, dial, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

// A worker starts on its own router, and an order whose router answers
// UNAVAILABLE or times out is retried, with the same request_id, on the
// next one, which then takes the worker's later orders too.
func TestRoutersMoveOn(t *testing.T) {
	stubs, dial := stubRouters(t, "r1", "r2", "r3")
	if got := dialStubs(t, dial, 1, "r1", "r2", "r3").Current(); got != "passthrough:///r2" {
		t.Fatalf("worker 1 starts on %s, want r2", got)
	}
	if got := dialStubs(t, dial, 4, "r1", "r2", "r3").Current(); got != "passthrough:///r2" {
		t.Fatalf("worker 4 of 3 routers starts on %s, want r2", got)
	}

	r := dialStubs(t, dial, 0, "r1", "r2", "r3")
	c := &Client{Call: r.Book, CallTimeout: 200 * time.Millisecond, RetryBudget: 5 * time.Second, sleep: func(time.Duration) {}}
	order := Order{Seats: []Seat{{"e", "s", "1"}}}

	stubs["r1"].mode.Store("down")
	res := c.Book(1, order)
	if res.Outcome != OutcomeConfirmed || res.Retries != 1 {
		t.Fatalf("down router: %+v", res)
	}
	if a, b := stubs["r1"].requests(), stubs["r2"].requests(); len(a) != 1 || len(b) != 1 || a[0] != b[0] || a[0] != res.RequestID {
		t.Fatalf("r1 saw %v, r2 saw %v; want the one request %s on each", a, b, res.RequestID)
	}
	if r.Current() != "passthrough:///r2" || r.Moves() != 1 {
		t.Fatalf("now on %s after %d moves", r.Current(), r.Moves())
	}

	// A router that hangs: the call times out, and the retry goes on.
	stubs["r2"].mode.Store("hang")
	res = c.Book(1, order)
	if res.Outcome != OutcomeConfirmed || r.Current() != "passthrough:///r3" || r.Moves() != 2 {
		t.Fatalf("hung router: %+v, on %s after %d moves", res, r.Current(), r.Moves())
	}
	if got := stubs["r3"].requests(); len(got) != 1 || got[0] != res.RequestID {
		t.Fatalf("r3 saw %v", got)
	}

	// From r3, the next is r1 again. A final error (not UNAVAILABLE or a
	// timeout) does not move on.
	stubs["r3"].mode.Store("down")
	stubs["r1"].mode.Store("ok")
	if res = c.Book(1, order); res.Outcome != OutcomeConfirmed || r.Current() != "passthrough:///r1" {
		t.Fatalf("wrap around: %+v, on %s", res, r.Current())
	}
	r.after(r.cur.Load(), status.Error(codes.InvalidArgument, "bad"))
	r.after(r.cur.Load(), context.Canceled)
	if r.Current() != "passthrough:///r1" || r.Moves() != 3 {
		t.Fatalf("moved on a final error: on %s after %d moves", r.Current(), r.Moves())
	}
}

// Many calls failing on one router at once move the worker on by one
// router, not one per call.
func TestRoutersMoveOnOnce(t *testing.T) {
	stubs, dial := stubRouters(t, "r1", "r2", "r3")
	r := dialStubs(t, dial, 0, "r1", "r2", "r3")
	stubs["r1"].mode.Store("hang")
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			_, _ = r.Book(ctx, &seatsafev1.BookSeatsRequest{RequestId: NewRequestID()})
		}()
	}
	wg.Wait()
	if r.Current() != "passthrough:///r2" || r.Moves() != 1 {
		t.Fatalf("on %s after %d moves, want r2 after 1", r.Current(), r.Moves())
	}
}

func TestParseRouters(t *testing.T) {
	got := ParseRouters(" a:7000, b:7000 ,,c:7000")
	if len(got) != 3 || got[0] != "a:7000" || got[2] != "c:7000" {
		t.Fatalf("%q", got)
	}
	if ParseRouters("") != nil {
		t.Fatal("empty list should be nil")
	}
}
