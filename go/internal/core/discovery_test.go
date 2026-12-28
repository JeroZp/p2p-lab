package core

import (
	"fmt"
	"testing"
	"time"
)

func TestDiscovery_LearnsPeerThroughSeed(t *testing.T) {
	old := peerExchangeInterval
	peerExchangeInterval = 100 * time.Millisecond
	defer func() { peerExchangeInterval = old }()

	seed, _ := NewNode(t.TempDir() + "/seed.key")
	nodeA, _ := NewNode(t.TempDir() + "/a.key")
	nodeB, _ := NewNode(t.TempDir() + "/b.key")
	defer seed.Shutdown()
	defer nodeA.Shutdown()
	defer nodeB.Shutdown()
	nodeB.Advertise = "nodeB:7000"

	if err := seed.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	seed.StartPeerExchange()

	// A and B only know the seed
	if err := nodeA.Dial(seed.Addr()); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.Dial(seed.Addr()); err != nil {
		t.Fatal(err)
	}

	learned := func() bool {
		nodeA.knownMu.Lock()
		defer nodeA.knownMu.Unlock()
		return nodeA.known[nodeB.ID] == "nodeB:7000"
	}
	if !waitFor(3*time.Second, learned) {
		t.Fatal("A never learned about B through the seed")
	}
}

func TestDiscovery_MeshFormsFromOneSeed(t *testing.T) {
	old := peerExchangeInterval
	peerExchangeInterval = 100 * time.Millisecond
	defer func() { peerExchangeInterval = old }()

	var nodes []*Node
	for i := 0; i < 5; i++ {
		n, err := NewNode(fmt.Sprintf("%s/%d.key", t.TempDir(), i))
		if err != nil {
			t.Fatal(err)
		}
		defer n.Shutdown()

		n.Advertise = fmt.Sprintf("127.0.0.1:%d", 19200+i)
		if err := n.Listen(n.Advertise); err != nil {
			t.Fatal(err)
		}
		var seeds []string
		if i > 0 {
			seeds = []string{nodes[0].Advertise} // everyone only knows node 0
		}
		n.Maintain(seeds)
		n.StartPeerExchange()
		nodes = append(nodes, n)
	}

	fullMesh := func() bool {
		for _, n := range nodes {
			if len(n.Peers()) != 4 {
				return false
			}
		}
		return true
	}
	if !waitFor(10*time.Second, fullMesh) {
		t.Fatal("full mesh did not form from a single seed")
	}
}
