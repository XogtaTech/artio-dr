// Package transfer implements wire transfer with the datanodes.
package transfer

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	dataTransferVersion = 0x1c
	writeBlockOp        = 0x50
	readBlockOp         = 0x51
	checksumBlockOp     = 0x55
)

var errInvalidResponse = errors.New("invalid response from datanode")

func makePrefixedMessage(msg proto.Message) ([]byte, error) {
	sz := proto.Size(msg)
	buf := make([]byte, 0, protowire.SizeVarint(uint64(sz))+sz)
	buf = protowire.AppendVarint(buf, uint64(sz))
	return proto.MarshalOptions{}.MarshalAppend(buf, msg)
}

func readPrefixedMessage(r io.Reader, msg proto.Message) error {
	return readPrefixedMessageBuf(r, msg, nil)
}

// readPrefixedMessageBuf reads a varint-prefixed protobuf message, optionally
// reusing the caller's scratch buffer to avoid per-message allocations on hot
// paths such as ackPackets.
func readPrefixedMessageBuf(r io.Reader, msg proto.Message, scratch *[]byte) error {
	// Read the varint length prefix a byte at a time. Reading a fixed
	// MaxVarintLen32 window would block on valid short messages (for example a
	// BlockOpResponseProto carrying only a status), because io.ReadAtLeast
	// would wait for bytes the datanode never sends.
	const maxResponseSize = 64 << 20 // 64 MiB

	var respLength uint64
	if br, ok := r.(io.ByteReader); ok {
		var err error
		respLength, err = binary.ReadUvarint(br)
		if err != nil {
			if err == io.EOF {
				return io.ErrUnexpectedEOF
			}
			return err
		}
	} else {
		var shift uint
		var one [1]byte
		for {
			if _, err := io.ReadFull(r, one[:]); err != nil {
				if err == io.EOF {
					return io.ErrUnexpectedEOF
				}
				return err
			}

			b := one[0]
			if shift >= 64 || (shift == 63 && b > 1) {
				return errInvalidResponse
			}
			respLength |= uint64(b&0x7f) << shift
			if b&0x80 == 0 {
				break
			}
			shift += 7
		}
	}

	if respLength > maxResponseSize {
		return errInvalidResponse
	}

	n := int(respLength)
	var respBytes []byte
	if scratch != nil {
		if cap(*scratch) < n {
			*scratch = make([]byte, n)
		}
		respBytes = (*scratch)[:n]
	} else {
		respBytes = make([]byte, n)
	}

	if _, err := io.ReadFull(r, respBytes); err != nil {
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}

	return proto.Unmarshal(respBytes, msg)
}

// A op request to a datanode:
// +-----------------------------------------------------------+
// |  Data Transfer Protocol Version, int16                    |
// +-----------------------------------------------------------+
// |  Op code, 1 byte                                          |
// +-----------------------------------------------------------+
// |  varint length + OpReadBlockProto                         |
// +-----------------------------------------------------------+
func writeBlockOpRequest(w io.Writer, op uint8, msg proto.Message) error {
	sz := proto.Size(msg)
	req := make([]byte, 3, 3+protowire.SizeVarint(uint64(sz))+sz)
	req[0] = 0x00
	req[1] = dataTransferVersion
	req[2] = op
	req = protowire.AppendVarint(req, uint64(sz))
	var err error
	req, err = proto.MarshalOptions{}.MarshalAppend(req, msg)
	if err != nil {
		return err
	}

	_, err = w.Write(req)
	return err
}

// The initial response from a datanode, in the case of reads and writes:
// +-----------------------------------------------------------+
// |  varint length + BlockOpResponseProto                     |
// +-----------------------------------------------------------+
func readBlockOpResponse(r io.Reader) (*hdfs.BlockOpResponseProto, error) {
	resp := &hdfs.BlockOpResponseProto{}
	err := readPrefixedMessage(r, resp)

	return resp, err
}

func getDatanodeAddress(datanode *hdfs.DatanodeIDProto, useHostname bool) string {
	var host string
	if useHostname {
		host = datanode.GetHostName()
	} else {
		host = datanode.GetIpAddr()
	}

	return net.JoinHostPort(host, strconv.FormatUint(uint64(datanode.GetXferPort()), 10))
}
