package uot

import (
	"bytes"
	"errors"
	"net"
	"os"
	"testing"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

// recordConn records each Write; it isn't a vectorised writer.
type recordConn struct {
	net.Conn
	writes [][]byte
}

func (c *recordConn) Write(b []byte) (int, error) {
	c.writes = append(c.writes, bytes.Clone(b))
	return len(b), nil
}

func packet(payload string) *buf.Buffer {
	b := buf.New()
	b.WriteString(payload)
	return b
}

// A batch is framed exactly as WritePacket frames each packet, and reaches a
// plain conn in one Write.
func TestWritePacketBatchFramesAsWritePacket(t *testing.T) {
	dests := []M.Socksaddr{M.ParseSocksaddr("1.2.3.4:53"), M.ParseSocksaddr("[2001:db8::1]:443"), M.ParseSocksaddr("example.com:80")}
	payloads := []string{"one", "", "three three"}
	for _, isConnect := range []bool{false, true} {
		single := &recordConn{}
		singleConn := NewConn(single, Request{IsConnect: isConnect, Destination: dests[0]})
		for i, p := range payloads {
			if err := singleConn.WritePacket(packet(p), dests[i]); err != nil {
				t.Fatal(err)
			}
		}
		batch := &recordConn{}
		batchConn := NewConn(batch, Request{IsConnect: isConnect, Destination: dests[0]})
		buffers := []*buf.Buffer{packet(payloads[0]), packet(payloads[1]), packet(payloads[2])}
		if err := batchConn.WritePacketBatch(buffers, dests); err != nil {
			t.Fatal(err)
		}
		if len(batch.writes) != 1 {
			t.Fatalf("isConnect=%v: batch took %d writes, want 1", isConnect, len(batch.writes))
		}
		if want := bytes.Join(single.writes, nil); !bytes.Equal(batch.writes[0], want) {
			t.Fatalf("isConnect=%v: batch wrote %x, packets one by one %x", isConnect, batch.writes[0], want)
		}
	}
}

// What a batch writes reads back as its packets and destinations.
func TestWritePacketBatchRoundTrip(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	writer := NewConn(client, Request{})
	reader := NewConn(server, Request{})
	dests := []M.Socksaddr{M.ParseSocksaddr("1.2.3.4:53"), M.ParseSocksaddr("5.6.7.8:443")}
	payloads := []string{"first", "second packet"}
	errc := make(chan error, 1)
	go func() {
		errc <- writer.WritePacketBatch([]*buf.Buffer{packet(payloads[0]), packet(payloads[1])}, dests)
	}()
	for i := range payloads {
		b := buf.New()
		dest, err := reader.ReadPacket(b)
		if err != nil {
			t.Fatal(err)
		}
		if string(b.Bytes()) != payloads[i] || dest != dests[i] {
			t.Fatalf("packet %d: %q to %v, want %q to %v", i, string(b.Bytes()), dest, payloads[i], dests[i])
		}
		b.Release()
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// A batch larger than batchWriteLimit goes out in several writes, none over
// the limit, together framed as the packets one by one.
func TestWritePacketBatchSplitsLargeBatches(t *testing.T) {
	dest := M.ParseSocksaddr("1.2.3.4:443")
	var buffers []*buf.Buffer
	var dests []M.Socksaddr
	single := &recordConn{}
	singleConn := NewConn(single, Request{})
	for range 64 {
		payload := string(bytes.Repeat([]byte{'x'}, 1400))
		singleConn.WritePacket(packet(payload), dest)
		buffers = append(buffers, packet(payload))
		dests = append(dests, dest)
	}
	batch := &recordConn{}
	if err := NewConn(batch, Request{}).WritePacketBatch(buffers, dests); err != nil {
		t.Fatal(err)
	}
	if len(batch.writes) < 2 {
		t.Fatalf("a %d-byte batch went out in %d write", len(bytes.Join(single.writes, nil)), len(batch.writes))
	}
	for i, w := range batch.writes {
		if len(w) > batchWriteLimit {
			t.Fatalf("write %d is %d bytes, over %d", i, len(w), batchWriteLimit)
		}
	}
	if !bytes.Equal(bytes.Join(batch.writes, nil), bytes.Join(single.writes, nil)) {
		t.Fatal("split batch isn't framed as the packets one by one")
	}
}

// Mismatched buffers and destinations fail without writing; an empty batch
// writes nothing.
func TestWritePacketBatchValidates(t *testing.T) {
	c := &recordConn{}
	conn := NewConn(c, Request{})
	err := conn.WritePacketBatch([]*buf.Buffer{packet("a"), packet("b")}, []M.Socksaddr{M.ParseSocksaddr("1.2.3.4:53")})
	if !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("mismatched batch: %v, want os.ErrInvalid", err)
	}
	if err := conn.WritePacketBatch(nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(c.writes) != 0 {
		t.Fatalf("%d writes, want none", len(c.writes))
	}
}
