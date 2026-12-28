package core

import (
	"bytes"
	"encoding/json"
	"log"
	"time"

	"github.com/JeroZp/p2p-lab/internal/common"
)

// peerExchangeInterval is a variable so tests can shorten it.
var peerExchangeInterval = 5 * time.Second

const (
	maxKnownPeers = 100
	handshakeWait = 2 * time.Second // time for a dialed peer to introduce itself
	dialGrace     = 3 * time.Second // head start for the node that dials first
)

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

// target is an address we want to stay connected to.
type target struct {
	id           common.NodeID // who lives there; zero until we know
	seed         bool          // came from -dial, not discovered
	conn         *Conn         // last connection we opened to it
	backoff      time.Duration
	nextTry      time.Time
	missingSince time.Time // zero while connected
}

// addKnownPeers turns the peers we heard about into targets.
func (n *Node) addKnownPeers(targets map[string]*target) {
	n.knownMu.Lock()
	defer n.knownMu.Unlock()
	for id, addr := range n.known {
		if _, ok := targets[addr]; !ok {
			targets[addr] = &target{id: id}
		}
	}
}

// shouldDial decides whether to dial a target now.
func (n *Node) shouldDial(t *target) bool {
	if id, ok := n.registeredID(t.conn); ok {
		t.id = id
	}
	if n.isConnected(t.id) {
		t.backoff, t.nextTry, t.missingSince = 0, time.Time{}, time.Time{}
		return false
	}

	now := time.Now()
	if t.missingSince.IsZero() {
		t.missingSince = now
	}
	// The smaller NodeID dials first. The other one only steps in if
	// that hasn't worked after dialGrace.
	weAreBigger := bytes.Compare(n.ID[:], t.id[:]) > 0
	if !t.seed && weAreBigger && now.Sub(t.missingSince) < dialGrace {
		return false
	}
	return now.After(t.nextTry)
}

// isConnected reports whether we have a live connection to a NodeID,
// no matter which side opened it.
func (n *Node) isConnected(id common.NodeID) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	conn, ok := n.peers[id]
	return ok && conn.State() == StateConnected
}

// registeredID returns the NodeID that answered on conn, once the
// handshake is done.
func (n *Node) registeredID(conn *Conn) (common.NodeID, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for id, c := range n.peers {
		if c == conn {
			return id, true
		}
	}
	return common.NodeID{}, false
}
