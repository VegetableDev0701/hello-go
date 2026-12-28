package store

import (
	"errors"

	"github.com/VegetableDev0701/hello-go/internal/codec"
)

// Key spaces inside the LSM database. Every stored key starts with one byte
// naming its space, so user keys can never collide with metadata.
const (
	spaceData    = 'd' // 'd' + user key -> record
	spaceExpiry  = 'e' // 'e' + expiry(8 bytes, big endian) + user key -> empty
	spaceMeta    = 'm' // metadata
	spaceSession = 's' // 's' + client id(8 bytes, big endian) -> session
)

var (
	metaApplied = []byte("mapplied")
	metaClock   = []byte("mclock")
)

// record is what the data space stores for a key.
type record struct {
	ModRev    uint64 // revision of the last write
	CreateRev uint64 // revision at which this incarnation of the key was created
	Expiry    int64  // unix nanos on the logical clock; 0 means never
	Value     []byte
}

const recordVersion = 1

var errBadRecord = errors.New("store: corrupt record")

func (r record) encode() []byte {
	b := make([]byte, 0, 16+len(r.Value))
	b = append(b, recordVersion)
	b = codec.AppendUvarint(b, r.ModRev)
	b = codec.AppendUvarint(b, r.CreateRev)
	b = codec.AppendUvarint(b, uint64(r.Expiry))
	return append(b, r.Value...)
}

func decodeRecord(b []byte) (record, error) {
	if len(b) == 0 || b[0] != recordVersion {
		return record{}, errBadRecord
	}
	rd := codec.NewReader(b[1:])
	r := record{ModRev: rd.Uvarint(), CreateRev: rd.Uvarint(), Expiry: int64(rd.Uvarint())}
	if rd.Err() != nil {
		return record{}, errBadRecord
	}
	r.Value = append([]byte(nil), rd.Rest()...)
	return r, nil
}

func (r record) expired(now int64) bool { return r.Expiry != 0 && r.Expiry <= now }

func dataKey(user []byte) []byte {
	k := make([]byte, 0, len(user)+1)
	return append(append(k, spaceData), user...)
}

func userKey(dataKey []byte) []byte { return dataKey[1:] }

func expiryKey(expiry int64, user []byte) []byte {
	k := make([]byte, 0, 9+len(user))
	k = append(k, spaceExpiry)
	var be [8]byte
	for i := 0; i < 8; i++ {
		be[7-i] = byte(uint64(expiry) >> (8 * i))
	}
	k = append(k, be[:]...)
	return append(k, user...)
}

func parseExpiryKey(k []byte) (expiry int64, user []byte, ok bool) {
	if len(k) < 9 || k[0] != spaceExpiry {
		return 0, nil, false
	}
	var v uint64
	for _, c := range k[1:9] {
		v = v<<8 | uint64(c)
	}
	return int64(v), k[9:], true
}

func sessionKey(client uint64) []byte {
	k := []byte{spaceSession, 0, 0, 0, 0, 0, 0, 0, 0}
	for i := 0; i < 8; i++ {
		k[8-i] = byte(client >> (8 * i))
	}
	return k
}

// session remembers the last command of a client so retries are idempotent.
type session struct {
	LastSeq  uint64
	LastTime int64
	Response []byte
}

func (s session) encode() []byte {
	b := codec.AppendUvarint(nil, s.LastSeq)
	b = codec.AppendUint64(b, uint64(s.LastTime))
	return codec.AppendBytes(b, s.Response)
}

func decodeSession(b []byte) (session, error) {
	r := codec.NewReader(b)
	s := session{LastSeq: r.Uvarint(), LastTime: int64(r.Uint64())}
	s.Response = append([]byte(nil), r.Bytes()...)
	if r.Err() != nil || r.Len() != 0 {
		return session{}, errors.New("store: corrupt session")
	}
	return s, nil
}

// prefixEnd returns the smallest key greater than every key with the prefix.
func prefixEnd(prefix byte) []byte { return []byte{prefix + 1} }
