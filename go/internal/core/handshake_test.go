package core

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/JeroZp/p2p-lab/internal/common"
)

func TestHandshake_RejectsImpostor(t *testing.T) {
	server, _ := NewNode(t.TempDir() + "/server.key")
	victim, _ := NewNode(t.TempDir() + "/victim.key")
	defer server.Shutdown()
	defer victim.Shutdown()

	server.Listen("127.0.0.1:0")
	victim.Dial(server.Addr())
	time.Sleep(200 * time.Millisecond)

	server.mu.RLock()
	before := server.peers[victim.ID]
	server.mu.RUnlock()
	if before == nil {
		t.Fatal("victim never connected")
	}

	// The attacker has no key: it just claims the victim's NodeID.
	attacker, err := net.Dial("tcp", server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer attacker.Close()
	hello, _ := json.Marshal(HandshakePayload{Key: victim.keyPair.Public, Nonce: newNonce()})
	WriteMessage(attacker, Message{Type: TypeHandshake, From: victim.ID, ID: "handshake", Payload: hello})

	reply, err := ReadMessage(attacker) // the server's own handshake
	if err != nil {
		t.Fatal(err)
	}
	var hs HandshakePayload
	json.Unmarshal(reply.Payload, &hs)

	own, _ := common.GenerateKeyPair()
	proof, _ := json.Marshal(ProofPayload{Sig: signProof(own.Private, hs.Nonce, server.ID)})
	WriteMessage(attacker, Message{Type: TypeProof, From: victim.ID, ID: "proof", Payload: proof})
	time.Sleep(200 * time.Millisecond)

	server.mu.RLock()
	after := server.peers[victim.ID]
	server.mu.RUnlock()
	if after != before {
		t.Fatal("the attacker took the victim's place")
	}
}

func TestProof(t *testing.T) {
	node3, _ := common.GenerateKeyPair()
	attacker, _ := common.GenerateKeyPair()
	node3ID := common.DeriveNodeID(node3.Public)
	attackerID := common.DeriveNodeID(attacker.Public)
	node1ID := common.HashKey("node1")
	nonce := newNonce()

	valid := signProof(node3.Private, nonce, node1ID)
	forged := signProof(attacker.Private, nonce, node1ID)
	forAttacker := signProof(node3.Private, nonce, attackerID)

	tests := []struct {
		name  string
		pub   []byte
		nonce []byte
		sig   []byte
		want  bool
	}{
		{"valid proof", node3.Public, nonce, valid, true},
		{"old proof, new nonce", node3.Public, newNonce(), valid, false},
		{"attacker's own key", attacker.Public, nonce, forged, false},
		{"node3's key, attacker's signature", node3.Public, nonce, forged, false},
		{"proof made for someone else", node3.Public, nonce, forAttacker, false},
		{"empty public key", nil, nonce, valid, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := verifyProof(node3ID, tt.pub, tt.nonce, node1ID, tt.sig); got != tt.want {
				t.Fatalf("verifyProof = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestNode_ClosesPeerThatLiesAboutFrom(t *testing.T) {
	server, _ := NewNode(t.TempDir() + "/server.key")
	liar, _ := NewNode(t.TempDir() + "/liar.key")
	defer server.Shutdown()
	defer liar.Shutdown()

	server.Listen("127.0.0.1:0")
	liar.Dial(server.Addr())
	time.Sleep(200 * time.Millisecond)

	// Gossip may carry someone else's NodeID
	other := common.HashKey("node3")
	liar.Send(server.ID, Message{Type: TypeGossip, From: other, ID: "g1"})
	time.Sleep(100 * time.Millisecond)
	if !server.isConnected(liar.ID) {
		t.Fatal("forwarded gossip should be allowed")
	}

	// Anything else may not
	liar.Send(server.ID, Message{Type: TypePing, From: other, ID: "p1"})
	time.Sleep(100 * time.Millisecond)
	if server.isConnected(liar.ID) {
		t.Fatal("the liar should have been disconnected")
	}
}
