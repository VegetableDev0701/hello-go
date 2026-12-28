package config

import "testing"

// FuzzParsePeers: arbitrary text never panics; whatever parses must validate
// into well-formed peers.
func FuzzParsePeers(f *testing.F) {
	f.Add("1=a:7000@a:8000,2=b:7000@b:8000")
	f.Add("")
	f.Add("1=@,=,@=@")
	f.Fuzz(func(t *testing.T, s string) {
		peers, err := ParsePeers(s)
		if err != nil {
			return
		}
		for _, p := range peers {
			if p.ID == 0 || p.RaftAddr == "" || p.ClientAddr == "" {
				t.Fatalf("ParsePeers(%q) produced a malformed peer %+v", s, p)
			}
		}
	})
}

func FuzzParseTokens(f *testing.F) {
	f.Add("secret-token:admin,other-token:read")
	f.Add(":,:")
	f.Fuzz(func(t *testing.T, s string) {
		toks, err := ParseTokens(s)
		if err != nil {
			return
		}
		for tok := range toks {
			if tok == "" {
				t.Fatalf("ParseTokens(%q) produced an empty token", s)
			}
		}
	})
}
