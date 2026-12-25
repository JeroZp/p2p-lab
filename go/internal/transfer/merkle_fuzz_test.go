package transfer

import (
	"bytes"
	"testing"
)

func FuzzMerkle(f *testing.F) {
	f.Add([]byte("hello p2p world"), []byte("hello p2p"), uint8(4), uint16(1))

	f.Fuzz(func(t *testing.T, a, b []byte, cs uint8, idx uint16) {
		size := int(cs)%16 + 1 // small chunks, so short inputs make many leaves
		ca, _ := ChunkReader(bytes.NewReader(a), size)
		cb, _ := ChunkReader(bytes.NewReader(b), size)
		if len(ca) == 0 || len(cb) == 0 {
			return
		}
		la, lb := Hashes(ca), Hashes(cb)
		ta, _ := NewMerkleTree(la)
		tb, _ := NewMerkleTree(lb)

		// Property 1: valid proofs verify, forged leaves don't
		i := int(idx) % len(la)
		proof, err := ta.Proof(i)
		if err != nil {
			t.Fatal(err)
		}
		if !VerifyProof(la[i], proof, ta.Root()) {
			t.Fatalf("valid proof rejected: %d leaves, index %d", len(la), i)
		}
		forged := la[i]
		forged[0] ^= 0xFF
		if VerifyProof(forged, proof, ta.Root()) {
			t.Fatalf("forged leaf accepted")
		}

		// Property 2: different chunk lists never share a root
		if !sameLeaves(la, lb) && ta.Root() == tb.Root() {
			t.Fatalf("different chunk lists, same root: %d vs %d chunks\na=%q\nb=%q",
				len(la), len(lb), a, b)
		}
	})
}

func sameLeaves(a, b [][32]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
