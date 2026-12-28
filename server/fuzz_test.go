package server

import (
	"encoding/json"
	"testing"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/store"
)

// FuzzTxnConversion pushes arbitrary JSON through the same path a request body
// takes: decode into the API type, convert to a store command, validate and
// encode. None of it may panic, and an accepted command must survive its own
// wire encoding.
func FuzzTxnConversion(f *testing.F) {
	f.Add([]byte(`{"compare":[{"key":"YQ==","target":"value","op":"=","value":"MQ=="}],"success":[{"type":"put","key":"YQ==","value":"Mg==","ttl_ms":10}],"failure":[{"type":"delete","key":"Yg=="}]}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"success":[{"type":"delete_range","key":"YQ==","end":"eg=="}]}`))
	f.Fuzz(func(t *testing.T, body []byte) {
		var req api.TxnRequest
		if json.Unmarshal(body, &req) != nil {
			return
		}
		cmd, err := toStoreTxn(&req)
		if err != nil {
			return
		}
		if cmd.Validate() != nil {
			return
		}
		if _, err := store.DecodeCommand(cmd.Encode()); err != nil {
			t.Fatalf("a validated command failed its own wire round trip: %v", err)
		}
	})
}
