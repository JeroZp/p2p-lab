package core

import (
	"encoding/json"
	"log"
	"time"

	"github.com/JeroZp/p2p-lab/internal/common"
)

// peerExchangeInterval is a variable so tests can shorten it.
var peerExchangeInterval = 5 * time.Second

const maxKnownPeers = 100

// PeerInfo says where a peer can be reached.
type PeerInfo struct {
	ID   common.NodeID `json:"id"`
	Addr string        `json:"addr"`
}

// PeersPayload is the content of a "peers" message.
type PeersPayload struct {
	Peers []PeerInfo `json:"peers"`
}

// StartPeerExchange periodically tells every peer who else we know.
func (n *Node) StartPeerExchange() {
	n.wg.Add(1)
	go n.peerExchangeLoop()
}

func (n *Node) peerExchangeLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(peerExchangeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			n.sendPeerList()
		case <-n.ctx.Done():
			return
		}
	}
}

// sendPeerList sends the peers we are connected to, to all of them.
func (n *Node) sendPeerList() {
	n.mu.RLock()
	defer n.mu.RUnlock()

	var list []PeerInfo
	for id, conn := range n.peers {
		if conn.addr != "" {
			list = append(list, PeerInfo{ID: id, Addr: conn.addr})
		}
	}
	if len(list) == 0 {
		return
	}

	payload, _ := json.Marshal(PeersPayload{Peers: list})
	msg := Message{Type: TypePeers, From: n.ID, ID: "peers", Payload: payload}
	for _, conn := range n.peers {
		select {
		case conn.outbound <- msg:
		default: // busy peer: it will get the next list
		}
	}
}

// handlePeers remembers the peers another node told us about.
func (n *Node) handlePeers(msg Message) {
	var payload PeersPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		return
	}

	n.knownMu.Lock()
	defer n.knownMu.Unlock()
	for _, p := range payload.Peers {
		if p.ID == n.ID || p.Addr == "" {
			continue // that's us, or it can't be dialed
		}
		if _, ok := n.known[p.ID]; ok || len(n.known) >= maxKnownPeers {
			continue
		}
		n.known[p.ID] = p.Addr
		log.Printf("discovered peer %s at %s", p.ID.String()[:8], p.Addr)
	}
}