package hdfs

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"os"
	"time"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"github.com/xogtatech/artio-dr/third_party/hdfs/internal/transfer"
	"google.golang.org/protobuf/proto"
)

var ErrReplicating = errors.New("replication in progress")

// IsErrReplicating returns true if the passed error is an os.PathError wrapping
// ErrReplicating.
func IsErrReplicating(err error) bool {
	pe, ok := err.(*os.PathError)
	return ok && pe.Err == ErrReplicating
}

// A FileWriter represents a writer for an open file in HDFS. It implements
// Writer and Closer, and can only be used for writes. For reads, see
// FileReader and Client.Open.
type FileWriter struct {
	client      *Client
	name        string
	replication int
	blockSize   int64
	fileId      *uint64
	crypto      cipher.Stream

	blockWriter *transfer.BlockWriter
	deadline    time.Time
}

// Create opens a new file in HDFS with the default replication, block size,
// and permissions (0644), and returns an io.WriteCloser for writing
// to it. Because of the way that HDFS writes are buffered and acknowledged
// asynchronously, it is very important that Close is called after all data has
// been written.
func (c *Client) Create(name string) (*FileWriter, error) {
	_, err := c.getFileInfo(name)
	err = interpretException(err)
	if err == nil {
		return nil, &os.PathError{"create", name, os.ErrExist}
	} else if !os.IsNotExist(err) {
		return nil, &os.PathError{"create", name, err}
	}

	defaults, err := c.fetchDefaults()
	if err != nil {
		return nil, err
	}

	replication := int(defaults.GetReplication())
	blockSize := int64(defaults.GetBlockSize())
	return c.CreateFile(name, replication, blockSize, 0644)
}

// CreateFile opens a new file in HDFS with the given replication, block size,
// and permissions, and returns an io.WriteCloser for writing to it. Because of
// the way that HDFS writes are buffered and acknowledged asynchronously, it is
// very important that Close is called after all data has been written.
func (c *Client) CreateFile(name string, replication int, blockSize int64, perm os.FileMode) (*FileWriter, error) {
	createReq := &hdfs.CreateRequestProto{
		Src:          proto.String(name),
		Masked:       &hdfs.FsPermissionProto{Perm: proto.Uint32(uint32(perm))},
		ClientName:   proto.String(c.namenode.ClientName),
		CreateFlag:   proto.Uint32(1),
		CreateParent: proto.Bool(false),
		Replication:  proto.Uint32(uint32(replication)),
		BlockSize:    proto.Uint64(uint64(blockSize)),
		CryptoProtocolVersion: []hdfs.CryptoProtocolVersionProto{
			hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES,
		},
	}
	createResp := &hdfs.CreateResponseProto{}

	err := c.namenode.Execute("create", createReq, createResp)
	if err != nil {
		return nil, &os.PathError{"create", name, interpretCreateException(err)}
	}

	if createResp.GetFs() == nil {
		return nil, &os.PathError{"create", name, errors.New("namenode returned no file status")}
	}

	writer := &FileWriter{
		client:      c,
		name:        name,
		replication: replication,
		blockSize:   blockSize,
		fileId:      createResp.GetFs().FileId,
	}
	fileEncryption := createResp.GetFs().GetFileEncryptionInfo()
	if fileEncryption == nil {
		if c.options.RequireEncryption {
			c.abortCreatedFile(name)
			return nil, &os.PathError{"create", name, errors.New("target is not inside an HDFS encryption zone")}
		}
		return writer, nil
	}
	if err := c.checkEncryptionKey(fileEncryption); err != nil {
		c.abortCreatedFile(name)
		return nil, &os.PathError{"create", name, err}
	}

	stream, err := c.newEncryptionStream(fileEncryption, 0)
	if err != nil {
		c.abortCreatedFile(name)
		return nil, &os.PathError{"create", name, err}
	}
	writer.crypto = stream
	return writer, nil
}

func (c *Client) newEncryptionStream(info *hdfs.FileEncryptionInfoProto, offset int64) (cipher.Stream, error) {
	if info.GetCryptoProtocolVersion() != hdfs.CryptoProtocolVersionProto_ENCRYPTION_ZONES {
		return nil, fmt.Errorf("unsupported HDFS crypto protocol %s", info.GetCryptoProtocolVersion())
	}
	if info.GetSuite() != hdfs.CipherSuiteProto_AES_CTR_NOPADDING {
		return nil, fmt.Errorf("unsupported HDFS cipher suite %s", info.GetSuite())
	}
	if c.options.EDEKDecryptor == nil {
		return nil, errors.New("file is encrypted but no EDEK decryptor is configured")
	}
	if len(info.GetIv()) != aes.BlockSize {
		return nil, fmt.Errorf("invalid HDFS encryption IV length %d", len(info.GetIv()))
	}

	key, err := c.options.EDEKDecryptor.DecryptEDEK(FileEncryptionInfo{
		KeyName:          info.GetKeyName(),
		KeyVersionName:   info.GetEzKeyVersionName(),
		IV:               append([]byte(nil), info.GetIv()...),
		EncryptedDataKey: append([]byte(nil), info.GetKey()...),
	})
	if err != nil {
		return nil, fmt.Errorf("decrypt HDFS EDEK: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("invalid HDFS data encryption key: %w", err)
	}
	if offset < 0 {
		return nil, fmt.Errorf("invalid HDFS encryption stream offset %d", offset)
	}
	counter := append([]byte(nil), info.GetIv()...)
	addToCounter(counter, uint64(offset/aes.BlockSize))
	stream := cipher.NewCTR(block, counter)
	if remainder := int(offset % aes.BlockSize); remainder != 0 {
		stream.XORKeyStream(make([]byte, remainder), make([]byte, remainder))
	}
	return stream, nil
}

func addToCounter(counter []byte, increment uint64) {
	for index := len(counter) - 1; index >= 0 && increment != 0; index-- {
		sum := uint64(counter[index]) + (increment & 0xff)
		counter[index] = byte(sum)
		increment = (increment >> 8) + (sum >> 8)
	}
}

// checkEncryptionKey enforces ClientOptions.ExpectedEncryptionKey.
func (c *Client) checkEncryptionKey(info *hdfs.FileEncryptionInfoProto) error {
	expected := c.options.ExpectedEncryptionKey
	if expected == "" || info.GetKeyName() == expected {
		return nil
	}
	return fmt.Errorf(
		"encryption zone uses key %q, not the expected %q",
		info.GetKeyName(), expected)
}

func (c *Client) abortCreatedFile(name string) {
	req := &hdfs.DeleteRequestProto{Src: proto.String(name), Recursive: proto.Bool(false)}
	_ = c.namenode.Execute("delete", req, &hdfs.DeleteResponseProto{})
}

// Append opens an existing file in HDFS and returns an io.WriteCloser for
// writing to it. Because of the way that HDFS writes are buffered and
// acknowledged asynchronously, it is very important that Close is called after
// all data has been written.
func (c *Client) Append(name string) (*FileWriter, error) {
	_, err := c.getFileInfo(name)
	if err != nil {
		return nil, &os.PathError{"append", name, interpretException(err)}
	}

	appendReq := &hdfs.AppendRequestProto{
		Src:        proto.String(name),
		ClientName: proto.String(c.namenode.ClientName),
	}
	appendResp := &hdfs.AppendResponseProto{}

	err = c.namenode.Execute("append", appendReq, appendResp)
	if err != nil {
		return nil, &os.PathError{"append", name, interpretException(err)}
	}
	if appendResp.GetStat() == nil {
		return nil, &os.PathError{"append", name, errors.New("namenode returned no file status")}
	}

	f := &FileWriter{
		client:      c,
		name:        name,
		replication: int(appendResp.Stat.GetBlockReplication()),
		blockSize:   int64(appendResp.Stat.GetBlocksize()),
		fileId:      appendResp.Stat.FileId,
	}
	fileEncryption := appendResp.GetStat().GetFileEncryptionInfo()
	if fileEncryption == nil {
		if c.options.RequireEncryption {
			return nil, &os.PathError{"append", name, errors.New("target is not inside an HDFS encryption zone")}
		}
	} else {
		if err := c.checkEncryptionKey(fileEncryption); err != nil {
			return nil, &os.PathError{"append", name, err}
		}
		stream, err := c.newEncryptionStream(fileEncryption, int64(appendResp.GetStat().GetLength()))
		if err != nil {
			return nil, &os.PathError{"append", name, err}
		}
		f.crypto = stream
	}

	// This returns nil if there are no blocks (it's an empty file) or if the
	// last block is full (so we have to start a fresh block).
	block := appendResp.GetBlock()
	if block == nil {
		return f, nil
	}

	dialFunc, err := f.client.wrapDatanodeDial(
		f.client.options.DatanodeDialFunc,
		block.GetBlockToken())
	if err != nil {
		return nil, err
	}

	f.blockWriter = &transfer.BlockWriter{
		ClientName:          f.client.namenode.ClientName,
		Block:               block,
		BlockSize:           f.blockSize,
		Offset:              int64(block.B.GetNumBytes()),
		Append:              true,
		UseDatanodeHostname: f.client.options.UseDatanodeHostname,
		DialFunc:            dialFunc,
	}

	err = f.blockWriter.SetDeadline(f.deadline)
	if err != nil {
		return nil, err
	}

	return f, nil
}

// CreateEmptyFile creates a empty file at the given name, with the
// permissions 0644.
func (c *Client) CreateEmptyFile(name string) error {
	f, err := c.Create(name)
	if err != nil {
		return err
	}

	return f.Close()
}

// SetDeadline sets the deadline for future Write, Flush, and Close calls. A
// zero value for t means those calls will not time out.
//
// Note that because of buffering, Write calls that do not result in a blocking
// network call may still succeed after the deadline.
func (f *FileWriter) SetDeadline(t time.Time) error {
	f.deadline = t
	if f.blockWriter != nil {
		return f.blockWriter.SetDeadline(t)
	}

	// Return the error at connection time.
	return nil
}

// Write implements io.Writer for writing to a file in HDFS. Internally, it
// writes data to an internal buffer first, and then later out to HDFS. Because
// of this, it is important that Close is called after all data has been
// written.
func (f *FileWriter) Write(b []byte) (int, error) {
	if f.crypto != nil {
		encrypted := make([]byte, len(b))
		f.crypto.XORKeyStream(encrypted, b)
		b = encrypted
	}
	if f.blockWriter == nil {
		err := f.startNewBlock()
		if err != nil {
			return 0, err
		}
	}

	off := 0
	for off < len(b) {
		n, err := f.blockWriter.Write(b[off:])
		off += n
		if err == transfer.ErrEndOfBlock {
			err = f.startNewBlock()
		}

		if err != nil {
			return off, err
		}
	}

	return off, nil
}

// Flush flushes any buffered data out to the datanodes. Even immediately after
// a call to Flush, it is still necessary to call Close once all data has been
// written.
func (f *FileWriter) Flush() error {
	if f.blockWriter != nil {
		return f.blockWriter.Flush()
	}

	return nil
}

// Close closes the file, writing any remaining data out to disk and waiting
// for acknowledgements from the datanodes. It is important that Close is called
// after all data has been written.
//
// If the datanodes have acknowledged all writes but not yet to the namenode,
// it can return ErrReplicating (wrapped in an os.PathError). This indicates
// that all data has been written, but the lease is still open for the file.
// It is safe in this case to either ignore the error (and let the lease expire
// on its own) or to call Close multiple times until it completes without an
// error. The Java client, for context, always chooses to retry, with
// exponential backoff.
func (f *FileWriter) Close() error {
	var lastBlock *hdfs.ExtendedBlockProto
	if f.blockWriter != nil {
		lastBlock = f.blockWriter.Block.GetB()

		// Close the blockWriter, flushing any buffered packets.
		err := f.finalizeBlock()
		if err != nil {
			return err
		}
	}

	completeReq := &hdfs.CompleteRequestProto{
		Src:        proto.String(f.name),
		ClientName: proto.String(f.client.namenode.ClientName),
		Last:       lastBlock,
		FileId:     f.fileId,
	}
	completeResp := &hdfs.CompleteResponseProto{}

	err := f.client.namenode.Execute("complete", completeReq, completeResp)
	if err != nil {
		return &os.PathError{"create", f.name, err}
	} else if completeResp.GetResult() == false {
		return &os.PathError{"create", f.name, ErrReplicating}
	}

	return nil
}

func (f *FileWriter) startNewBlock() error {
	var previous *hdfs.ExtendedBlockProto
	if f.blockWriter != nil {
		previous = f.blockWriter.Block.GetB()

		// TODO: We don't actually need to wait for previous blocks to ack before
		// continuing.
		err := f.finalizeBlock()
		if err != nil {
			return err
		}
	}

	addBlockReq := &hdfs.AddBlockRequestProto{
		Src:        proto.String(f.name),
		ClientName: proto.String(f.client.namenode.ClientName),
		Previous:   previous,
		FileId:     f.fileId,
	}
	addBlockResp := &hdfs.AddBlockResponseProto{}

	err := f.client.namenode.Execute("addBlock", addBlockReq, addBlockResp)
	if err != nil {
		return &os.PathError{"create", f.name, interpretException(err)}
	}

	block := addBlockResp.GetBlock()
	dialFunc, err := f.client.wrapDatanodeDial(
		f.client.options.DatanodeDialFunc, block.GetBlockToken())
	if err != nil {
		return err
	}

	f.blockWriter = &transfer.BlockWriter{
		ClientName:          f.client.namenode.ClientName,
		Block:               block,
		BlockSize:           f.blockSize,
		UseDatanodeHostname: f.client.options.UseDatanodeHostname,
		DialFunc:            dialFunc,
	}

	return f.blockWriter.SetDeadline(f.deadline)
}

func (f *FileWriter) finalizeBlock() error {
	err := f.blockWriter.Close()
	if err != nil {
		return err
	}

	// Finalize the block on the namenode.
	lastBlock := f.blockWriter.Block.GetB()
	lastBlock.NumBytes = proto.Uint64(uint64(f.blockWriter.Offset))
	updateReq := &hdfs.UpdateBlockForPipelineRequestProto{
		Block:      lastBlock,
		ClientName: proto.String(f.client.namenode.ClientName),
	}
	updateResp := &hdfs.UpdateBlockForPipelineResponseProto{}

	err = f.client.namenode.Execute("updateBlockForPipeline", updateReq, updateResp)
	if err != nil {
		return err
	}

	f.blockWriter = nil
	return nil
}
