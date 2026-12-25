package webhooks

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

// twoAddresses is a resolver that answers every name with 127.0.0.1 and ::1.
func twoAddresses() *net.Resolver {
	return &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go answer(server)
		return client, nil
	}}
}

// answer serves one DNS query over a stream: a 2-byte length, then the message.
func answer(c net.Conn) {
	defer c.Close()
	var n uint16
	if binary.Read(c, binary.BigEndian, &n) != nil {
		return
	}
	q := make([]byte, n)
	if _, err := io.ReadFull(c, q); err != nil {
		return
	}
	end := 12
	for q[end] != 0 {
		end += int(q[end]) + 1
	}
	end += 5 // the root label, type and class
	qtype := binary.BigEndian.Uint16(q[end-4:])
	rdata := []byte{127, 0, 0, 1}
	if qtype == 28 {
		rdata = net.IPv6loopback
	}
	r := append([]byte{}, q[:end]...)
	copy(r[2:], []byte{0x81, 0x80, 0, 1, 0, 1, 0, 0, 0, 0})
	r = append(r, 0xc0, 12) // the question's name
	r = binary.BigEndian.AppendUint16(r, qtype)
	r = append(r, 0, 1, 0, 0, 0, 60)
	r = binary.BigEndian.AppendUint16(r, uint16(len(rdata)))
	r = append(r, rdata...)
	_ = binary.Write(c, binary.BigEndian, uint16(len(r)))
	_, _ = c.Write(r)
}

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
	var tried []string
	refuseV6 := func(_, address string, _ syscall.RawConn) error {
		tried = append(tried, address)
		if strings.HasPrefix(address, "[") {
			return errors.New("refused")
		}
		return nil
	}
	_, err = guardedDialer(time.Second, twoAddresses(), refuseV6)(t.Context(), "tcp", "two.example:"+port)
	if len(tried) != 2 {
		t.Fatalf("tried %v, want both addresses", tried)
	}
	if err == nil || errors.Is(err, ErrPrivateAddress) {
		t.Errorf("an allowed address unreachable: %v, want its own failure", err)
	}
	refuseAll := func(string, string, syscall.RawConn) error { return errors.New("refused") }
	_, err = guardedDialer(time.Second, twoAddresses(), refuseAll)(t.Context(), "tcp", "two.example:"+port)
	if !errors.Is(err, ErrPrivateAddress) {
		t.Errorf("every address refused: %v, want ErrPrivateAddress", err)
	}
}
