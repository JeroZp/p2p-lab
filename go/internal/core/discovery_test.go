package core

import (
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