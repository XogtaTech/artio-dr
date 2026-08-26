package transfer

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"
)

// The SASL-protected data-transfer conns are stream transports: a caller reads
// in whatever chunk size it wants, which rarely lines up with the SASL frames
// underneath. Reading a block does exactly this — small reads for packet
// headers against 64 KiB frames — while the write path only ever sends whole
// control messages, so a fault in remainder handling shows up on reads alone.
//
// Both conns returned only the byte count from the frame they had just fetched,
// discarding bytes already copied out of the previous frame's remainder. The
// caller then believed fewer bytes had arrived and read again over them, which
// surfaces far downstream as "proto: cannot parse invalid wire-format data".

// crossedConns wires two protected conns together over an in-memory pipe, with
// the keys crossed so each side decodes what the other encodes.
func crossedConns(t *testing.T, privacy bool) (client, server digestMD5Conn) {
	t.Helper()
	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

	kic := bytes.Repeat([]byte{0x11}, 16) // client-to-server signing key
	kis := bytes.Repeat([]byte{0x22}, 16) // server-to-client signing key
	if !privacy {
		return newDigestMD5IntegrityConn(clientSide, kic, kis),
			newDigestMD5IntegrityConn(serverSide, kis, kic)
	}
	kcc := bytes.Repeat([]byte{0x33}, 16) // client-to-server sealing key
	kcs := bytes.Repeat([]byte{0x44}, 16) // server-to-client sealing key
	return newDigestMD5PrivacyConn(clientSide, kic, kis, kcc, kcs),
		newDigestMD5PrivacyConn(serverSide, kis, kic, kcs, kcc)
}

func TestProtectedConnReadsAcrossFrameBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		privacy bool
	}{
		{"integrity", false},
		{"privacy", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := crossedConns(t, tc.privacy)

			// Three frames, each larger than the reads below, so every read
			// after the first starts on a remainder.
			const frameSize = 100
			var want []byte
			for i := 0; i < 3; i++ {
				frame := bytes.Repeat([]byte{byte('A' + i)}, frameSize)
				want = append(want, frame...)
			}

			writeErr := make(chan error, 1)
			go func() {
				for i := 0; i < 3; i++ {
					frame := bytes.Repeat([]byte{byte('A' + i)}, frameSize)
					if _, err := server.Write(frame); err != nil {
						writeErr <- err
						return
					}
				}
				writeErr <- nil
			}()

			// Read in chunks that do not divide the frame size, which is what
			// a block read does and what leaves a remainder behind.
			got := make([]byte, 0, len(want))
			buf := make([]byte, 60)
			done := make(chan error, 1)
			go func() {
				for len(got) < len(want) {
					n, err := client.Read(buf)
					got = append(got, buf[:n]...)
					if err != nil {
						done <- err
						return
					}
				}
				done <- nil
			}()

			select {
			case err := <-done:
				if err != nil && err != io.EOF {
					t.Fatalf("read: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("read stalled after %d of %d bytes — a short count "+
					"leaves the caller waiting for bytes already delivered",
					len(got), len(want))
			}
			if err := <-writeErr; err != nil {
				t.Fatalf("write: %v", err)
			}

			if !bytes.Equal(got, want) {
				t.Fatalf("stream corrupted across frame boundaries\n got %d bytes: %q\nwant %d bytes: %q",
					len(got), truncate(got), len(want), truncate(want))
			}
		})
	}
}

// A single Read must report every byte it placed in the caller's buffer,
// including those taken from the previous frame's remainder. Reporting only the
// second half is what corrupts the stream.
func TestProtectedConnReadReportsEveryByteItWrote(t *testing.T) {
	client, server := crossedConns(t, false)

	go func() {
		_, _ = server.Write(bytes.Repeat([]byte{'A'}, 100))
		_, _ = server.Write(bytes.Repeat([]byte{'B'}, 100))
	}()

	// Drain 60 of the first frame, leaving 40 buffered.
	first := make([]byte, 60)
	if n, err := client.Read(first); err != nil || n != 60 {
		t.Fatalf("first read = %d, %v; want 60, nil", n, err)
	}

	// This read takes the 40-byte remainder AND part of the next frame. It
	// must report both.
	second := make([]byte, 60)
	n, err := client.Read(second)
	if err != nil && err != io.EOF {
		t.Fatalf("second read: %v", err)
	}
	if n < 40 {
		t.Fatalf("second read reported %d bytes but placed at least 40 from "+
			"the remainder; the caller will re-read over them", n)
	}
	if !bytes.Equal(second[:40], bytes.Repeat([]byte{'A'}, 40)) {
		t.Fatalf("remainder was not delivered first: %q", second[:40])
	}
	for i := 40; i < n; i++ {
		if second[i] != 'B' {
			t.Fatalf("byte %d of the second read = %q, want 'B'", i, second[i])
		}
	}
}

func truncate(b []byte) string {
	if len(b) > 48 {
		return string(b[:48]) + "..."
	}
	return string(b)
}
