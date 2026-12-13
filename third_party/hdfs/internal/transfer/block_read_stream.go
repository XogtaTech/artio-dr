package transfer

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

var errInvalidChecksum = errors.New("invalid checksum")

// maxPacketDataLength caps the payload size of a single datanode packet (64 MiB)
// to prevent integer overflow or OOM allocations on malformed packet headers.
const maxPacketDataLength = 64 << 20
const maxChecksumSize = 64

// blockReadStream implements io.Reader for reading a packet stream for a single
// block from a single datanode.
type blockReadStream struct {
	reader       io.Reader
	checksumTab  *crc32.Table
	chunkSize    int
	checksumSize int

	// Reusable buffers to avoid per-packet heap allocations on the read hot path.
	lenBuf       [6]byte
	headerBuf    []byte
	packetHeader hdfs.PacketHeaderProto
	checksums    []byte
	chunkBuf     []byte
	chunkOff     int
	chunkLen     int

	packetLength int
	chunkIndex   int
	numChunks    int
	lastPacket   bool
}

func newBlockReadStream(reader io.Reader, chunkSize int, checksumTab *crc32.Table, checksumSize int) *blockReadStream {
	if chunkSize <= 0 || chunkSize > maxPacketDataLength {
		chunkSize = outboundChunkSize
	}
	if checksumSize < 0 || checksumSize > maxChecksumSize {
		checksumSize = 0
	}
	return &blockReadStream{
		reader:       reader,
		chunkSize:    chunkSize,
		checksumTab:  checksumTab,
		checksumSize: checksumSize,
	}
}

func (s *blockReadStream) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}

	// Drain any buffered bytes from a previous small read first, before
	// checking for end-of-packet / EOF, so trailing bytes in the final chunk
	// are never silently truncated.
	if s.chunkOff < s.chunkLen {
		n := copy(b, s.chunkBuf[s.chunkOff:s.chunkLen])
		s.chunkOff += n
		if s.chunkOff == s.chunkLen && s.chunkIndex == s.numChunks && s.lastPacket {
			return n, io.EOF
		}
		return n, nil
	}

	// Advance past completed or empty packets (Hadoop sends an empty terminal
	// packet with dataLen == 0 and lastPacketInBlock == true).
	for s.chunkIndex == s.numChunks {
		if s.lastPacket {
			return 0, io.EOF
		}

		if err := s.startPacket(); err != nil {
			return 0, err
		}
	}

	remainingInPacket := s.packetLength - (s.chunkIndex * s.chunkSize)
	if remainingInPacket <= 0 || remainingInPacket > maxPacketDataLength {
		return 0, errInvalidResponse
	}

	// For small reads, buffer a single chunk so we can verify its full CRC
	// before delivering bytes to the caller.
	if len(b) < s.chunkSize {
		chunkSize := s.chunkSize
		if chunkSize > remainingInPacket {
			chunkSize = remainingInPacket
		}
		if chunkSize <= 0 || chunkSize > maxPacketDataLength {
			return 0, errInvalidResponse
		}

		if cap(s.chunkBuf) < chunkSize {
			s.chunkBuf = make([]byte, chunkSize)
		}
		chunk := s.chunkBuf[:chunkSize]
		if _, err := io.ReadFull(s.reader, chunk); err != nil {
			return 0, err
		}

		if err := s.validateChecksum(chunk); err != nil {
			return 0, err
		}

		s.chunkIndex++
		n := copy(b, chunk)
		s.chunkOff = n
		s.chunkLen = chunkSize
		if s.chunkOff == s.chunkLen && s.chunkIndex == s.numChunks && s.lastPacket {
			return n, io.EOF
		}
		return n, nil
	}

	// Always align reads to a chunk boundary. This makes the code much simpler,
	// and with readers that pick sane read sizes (like io.Copy), should be
	// efficient.
	var amountToRead int
	var chunksToRead int
	if len(b) >= remainingInPacket {
		chunksToRead = s.numChunks - s.chunkIndex
		amountToRead = remainingInPacket
	} else {
		chunksToRead = len(b) / s.chunkSize
		amountToRead = chunksToRead * s.chunkSize
	}

	n, err := io.ReadFull(s.reader, b[:amountToRead])
	if err != nil {
		// Never return unverified bytes to the caller on a mid-packet I/O
		// failure; returning 0 lets BlockReader fail over cleanly from the
		// exact same offset.
		return 0, err
	}

	// Validate the bytes we just read into b against the packet checksums.
	for i := 0; i < chunksToRead; i++ {
		chunkOff := i * s.chunkSize
		chunkEnd := chunkOff + s.chunkSize
		if chunkEnd > n {
			chunkEnd = n
		}

		if err := s.validateChecksum(b[chunkOff:chunkEnd]); err != nil {
			return chunkOff, err
		}

		s.chunkIndex++
	}

	// EOF would be returned by the next call to Read anyway, but it's nice to
	// return it here.
	if s.chunkIndex == s.numChunks && s.lastPacket {
		err = io.EOF
	}

	return n, err
}

func (s *blockReadStream) validateChecksum(b []byte) error {
	if s.checksumTab == nil {
		return nil
	}

	checksumOffset := 4 * s.chunkIndex
	if checksumOffset < 0 || checksumOffset+4 > len(s.checksums) {
		return errInvalidChecksum
	}
	checksum := binary.BigEndian.Uint32(s.checksums[checksumOffset : checksumOffset+4])

	crc := crc32.Checksum(b, s.checksumTab)
	if crc != checksum {
		return errInvalidChecksum
	}

	return nil
}

func (s *blockReadStream) startPacket() error {
	header, err := s.readPacketHeader()
	if err != nil {
		return err
	}

	dataLength := int(header.GetDataLen())
	if dataLength < 0 || dataLength > maxPacketDataLength {
		return errInvalidResponse
	}

	chunkSize := s.chunkSize
	if chunkSize <= 0 || chunkSize > maxPacketDataLength {
		return errInvalidResponse
	}

	numChunks := 0
	if dataLength > 0 {
		numChunks = (dataLength-1)/chunkSize + 1
	}

	checksumSize := s.checksumSize
	if checksumSize < 0 || checksumSize > maxChecksumSize {
		return errInvalidResponse
	}

	checksumsLength := numChunks * checksumSize
	if checksumsLength > 0 {
		if checksumsLength > maxPacketDataLength {
			return errInvalidResponse
		}
		if cap(s.checksums) < checksumsLength {
			s.checksums = make([]byte, checksumsLength)
		}
		s.checksums = s.checksums[:checksumsLength]
		if _, err = io.ReadFull(s.reader, s.checksums); err != nil {
			return err
		}
	} else {
		s.checksums = s.checksums[:0]
	}

	s.packetLength = dataLength
	s.numChunks = numChunks
	s.chunkIndex = 0
	s.lastPacket = header.GetLastPacketInBlock()

	return nil
}

func (s *blockReadStream) readPacketHeader() (*hdfs.PacketHeaderProto, error) {
	if _, err := io.ReadFull(s.reader, s.lenBuf[:]); err != nil {
		return nil, err
	}

	// We don't actually care about the total length.
	packetHeaderLength := int(binary.BigEndian.Uint16(s.lenBuf[4:]))
	if cap(s.headerBuf) < packetHeaderLength {
		s.headerBuf = make([]byte, packetHeaderLength)
	}
	headerBytes := s.headerBuf[:packetHeaderLength]
	if _, err := io.ReadFull(s.reader, headerBytes); err != nil {
		return nil, err
	}

	s.packetHeader.Reset()
	if err := proto.Unmarshal(headerBytes, &s.packetHeader); err != nil {
		return nil, err
	}

	return &s.packetHeader, nil
}
