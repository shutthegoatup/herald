package webhooks

import (
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// A name with an address the guard allows, though unreachable, is that address's failure,
// to be retried; only one whose every address is refused is ErrPrivateAddress.
func TestARefusalIsOnlyEveryAddresses(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(l.Addr().String())
	l.Close() // nothing listens there now
	refuse := func(prefix string, refused, allowed *atomic.Int32) func(string, string, syscall.RawConn) error {
		return func(_, address string, _ syscall.RawConn) error {
			if strings.HasPrefix(address, prefix) {
				refused.Add(1)
				return errors.New("refused")
			}
			allowed.Add(1)
			return nil
		}
	}
	var refused, allowed atomic.Int32
	_, err = guardedDialer(time.Second, refuse("[::1]", &refused, &allowed))(t.Context(), "tcp", "localhost:"+port)
	if refused.Load() == 0 || allowed.Load() == 0 {
		t.Skipf("localhost resolves to one address here (%d refused, %d allowed)", refused.Load(), allowed.Load())
	}
	if err == nil || errors.Is(err, ErrPrivateAddress) {
		t.Errorf("an allowed address unreachable: %v, want its own failure", err)
	}
	_, err = guardedDialer(time.Second, refuse("", new(atomic.Int32), new(atomic.Int32)))(t.Context(), "tcp", "localhost:"+port)
	if !errors.Is(err, ErrPrivateAddress) {
		t.Errorf("every address refused: %v, want ErrPrivateAddress", err)
	}
}
