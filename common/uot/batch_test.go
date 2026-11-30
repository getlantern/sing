package uot

import (
	"bytes"
	"net"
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
