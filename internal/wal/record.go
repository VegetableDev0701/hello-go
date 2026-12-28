package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"

	"github.com/VegetableDev0701/hello-go/internal/checksum"
)

// Frame layout: masked CRC-32C of the payload (4 bytes LE), payload length
// (4 bytes LE), payload.
const (
	headerSize    = 8
	maxRecordSize = 64 << 20
)

// errTorn marks a frame that is incomplete or fails its checksum. At the tail
// of the newest segment this is the normal result of a crash mid-write.
var errTorn = errors.New("wal: torn or corrupt record")

func appendFrame(dst, payload []byte) []byte {
	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], checksum.Mask(checksum.Sum(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// frameReader decodes frames from a stream and tracks the end offset of the
// last good frame.
type frameReader struct {
	r      *bufio.Reader
	offset int64
}

func newFrameReader(r io.Reader) *frameReader {
	return &frameReader{r: bufio.NewReaderSize(r, 64<<10)}
}

// next returns the next payload. It returns io.EOF at a clean end of stream and
// errTorn if the remaining bytes do not form a valid frame.
func (fr *frameReader) next() ([]byte, error) {
	var hdr [headerSize]byte
	n, err := io.ReadFull(fr.r, hdr[:])
	if err == io.EOF && n == 0 {
		return nil, io.EOF
	}
	if err != nil {
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return nil, errTorn
		}
		return nil, err
	}
	want := binary.LittleEndian.Uint32(hdr[0:4])
	length := binary.LittleEndian.Uint32(hdr[4:8])
	if length > maxRecordSize {
		return nil, errTorn
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(fr.r, payload); err != nil {
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			return nil, errTorn
		}
		return nil, err
	}
	if checksum.Unmask(want) != checksum.Sum(payload) {
		return nil, errTorn
	}
	fr.offset += int64(headerSize) + int64(length)
	return payload, nil
}
