package core

import (
	"crypto/ed25519"
	"crypto/rand"

	"github.com/JeroZp/p2p-lab/internal/common"
)

const (
	nonceSize    = 32
	proofContext = "p2p-lab handshake v1"
)

// newNonce returns a random challenge, used for a single connection.
func newNonce() []byte {
	nonce := make([]byte, nonceSize)
	rand.Read(nonce)
	return nonce
}

// proofData is what gets signed: a fixed label, the challenge we
// received, and who the proof is for.
func proofData(nonce []byte, to common.NodeID) []byte {
	data := []byte(proofContext)
	data = append(data, nonce...)
	return append(data, to[:]...)
}

// signProof answers a peer's challenge with our private key.
func signProof(key ed25519.PrivateKey, nonce []byte, to common.NodeID) []byte {
	return ed25519.Sign(key, proofData(nonce, to))
}

// verifyProof reports whether the owner of NodeID from signed our nonce for us.
func verifyProof(from common.NodeID, pub ed25519.PublicKey, nonce []byte, us common.NodeID, sig []byte) bool {
	if len(pub) != ed25519.PublicKeySize { // ed25519.Verify panics on a bad size
		return false
	}
	if common.DeriveNodeID(pub) != from {
		return false
	}
	return ed25519.Verify(pub, proofData(nonce, us), sig)
}
