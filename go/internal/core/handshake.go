package core

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log"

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

// handshakeMessage introduces us and challenges the peer on conn.
func (n *Node) handshakeMessage(conn *Conn) Message {
	payload, _ := json.Marshal(HandshakePayload{
		Addr:  n.Advertise,
		Key:   n.keyPair.Public,
		Nonce: conn.nonce,
	})
	return Message{Type: TypeHandshake, From: n.ID, ID: "handshake", Payload: payload}
}

// receiveHandshake stores who the peer claims to be and answers its
// challenge. The peer is not trusted yet: that needs its proof.
func (n *Node) receiveHandshake(conn *Conn, msg Message) error {
	if conn.key != nil {
		return nil // ignore duplicate handshakes
	}
	var hs HandshakePayload
	if err := json.Unmarshal(msg.Payload, &hs); err != nil {
		return err
	}
	if msg.From == n.ID {
		return errors.New("connected to ourselves")
	}
	if len(hs.Key) != ed25519.PublicKeySize || len(hs.Nonce) != nonceSize {
		return errors.New("bad key or nonce size")
	}
	conn.id, conn.addr, conn.key = msg.From, hs.Addr, hs.Key

	if err := conn.Send(n.handshakeMessage(conn)); err != nil {
		return err
	}
	proof, _ := json.Marshal(ProofPayload{Sig: signProof(n.keyPair.Private, hs.Nonce, conn.id)})
	return conn.Send(Message{Type: TypeProof, From: n.ID, ID: "proof", Payload: proof})
}

// receiveProof registers the peer if it proves it owns its NodeID.
func (n *Node) receiveProof(conn *Conn, msg Message) error {
	if msg.Type != TypeProof {
		return errors.New("expected a proof, got " + string(msg.Type))
	}
	var p ProofPayload
	if err := json.Unmarshal(msg.Payload, &p); err != nil {
		return err
	}
	if !verifyProof(conn.id, conn.key, conn.nonce, n.ID, p.Sig) {
		return errors.New("invalid proof")
	}

	n.addPeer(conn)
	log.Printf("peer connected: %s", conn.id)
	n.onConnectMu.RLock()
	defer n.onConnectMu.RUnlock()
	for _, f := range n.onConnect {
		f(conn.id)
	}
	return nil
}
