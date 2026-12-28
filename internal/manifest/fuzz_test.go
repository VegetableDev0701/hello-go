package manifest

import (
	"reflect"
	"testing"
)

// FuzzDecodeEdit: decoding never panics, and whatever decodes re-encodes to an
// edit that decodes to the same value.
func FuzzDecodeEdit(f *testing.F) {
	n := uint64(5)
	f.Add((&Edit{Add: []TableMeta{{Num: 1, Level: 2, Size: 3, Entries: 4, Smallest: []byte("a"), Largest: []byte("z")}}, Delete: []TableRef{{1, 9}}, NextFile: &n}).Encode())
	f.Add([]byte{})
	f.Add([]byte{1, 0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, data []byte) {
		e, err := DecodeEdit(data)
		if err != nil {
			return
		}
		again, err := DecodeEdit(e.Encode())
		if err != nil {
			t.Fatalf("re-decoding a decoded edit failed: %v", err)
		}
		if !reflect.DeepEqual(e, again) {
			t.Fatalf("edit changed across an encode/decode cycle:\n%+v\n%+v", e, again)
		}
	})
}
