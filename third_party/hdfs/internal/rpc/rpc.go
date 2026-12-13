// Package rpc implements some of the lower-level functionality required to
// communicate with the namenode and datanodes.
package rpc

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var errInvalidResponse = errors.New("invalid response from namenode")

// maxRPCPacketLength caps the size of a single RPC frame read from the wire
// (128 MiB, matching Hadoop's ipc.maximum.data.length headroom) to guard
// against OOM or 32-bit slice panics on malformed or hostile frames.
const maxRPCPacketLength = 128 << 20

// Used for client ID generation, below.
const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

func newClientID() []byte {
	id := make([]byte, 16)
	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err == nil {
		for i, b := range rnd {
			id[i] = chars[int(b)%len(chars)]
		}
		return id
	}

	for i := range id {
		id[i] = chars[i%len(chars)]
	}
	return id
}

func makeRPCPacket(msgs ...proto.Message) ([]byte, error) {
	// Precompute total wire size so the entire RPC frame is serialized in a
	// single allocation without intermediate buffers or copies.
	totalLen := 0
	sizes := make([]int, len(msgs))
	for i, msg := range msgs {
		sz := proto.Size(msg)
		sizes[i] = sz
		totalLen += protowire.SizeVarint(uint64(sz)) + sz
	}

	if uint64(totalLen) > math.MaxUint32 {
		return nil, errors.New("RPC packet exceeds maximum wire length")
	}

	packet := make([]byte, 4, 4+totalLen)
	binary.BigEndian.PutUint32(packet, uint32(totalLen))

	marshalOpts := proto.MarshalOptions{}
	var err error
	for i, msg := range msgs {
		packet = protowire.AppendVarint(packet, uint64(sizes[i]))
		packet, err = marshalOpts.MarshalAppend(packet, msg)
		if err != nil {
			return nil, err
		}
	}

	return packet, nil
}

func readRPCPacket(r io.Reader, msgs ...proto.Message) error {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return err
	}

	packetLength := binary.BigEndian.Uint32(lenBuf[:])
	if packetLength == 0 || packetLength > maxRPCPacketLength {
		return errInvalidResponse
	}

	packet := make([]byte, int(packetLength))
	if _, err := io.ReadFull(r, packet); err != nil {
		return err
	}

	return unmarshalRPCPacket(packet, msgs...)
}

// readRPCPacketFromSlice parses a length-prefixed RPC packet directly from an
// in-memory slice (e.g. a decrypted/unwrapped SASL payload) without copying.
func readRPCPacketFromSlice(buf []byte, msgs ...proto.Message) error {
	if len(buf) < 4 {
		return errInvalidResponse
	}

	packetLength := binary.BigEndian.Uint32(buf[:4])
	if packetLength == 0 || packetLength > maxRPCPacketLength || uint64(packetLength) > uint64(len(buf)-4) {
		return errInvalidResponse
	}

	return unmarshalRPCPacket(buf[4:4+packetLength], msgs...)
}

func unmarshalRPCPacket(packet []byte, msgs ...proto.Message) error {
	for i, msg := range msgs {
		// HDFS doesn't send all the response messages all the time (for example, if
		// the RpcResponseHeaderProto contains an error). The first message
		// (the header) must always be present.
		if len(packet) == 0 {
			if i == 0 {
				return errInvalidResponse
			}
			return nil
		}

		msgLength, n := binary.Uvarint(packet)
		if n <= 0 {
			return errInvalidResponse
		}
		packet = packet[n:]

		if msgLength > uint64(len(packet)) {
			return errInvalidResponse
		}

		if msgLength != 0 {
			if err := proto.Unmarshal(packet[:msgLength], msg); err != nil {
				return err
			}

			packet = packet[msgLength:]
		}
	}

	if len(packet) > 0 {
		return errInvalidResponse
	}

	return nil
}
