package main

import (
	"context"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"encoding/json"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JeroZp/p2p-lab/internal/common"
	"github.com/JeroZp/p2p-lab/internal/core"
	"github.com/JeroZp/p2p-lab/internal/dht"
	"github.com/JeroZp/p2p-lab/internal/gossip"
	"github.com/JeroZp/p2p-lab/internal/transfer"
)

const maxUploadSize = 100 << 20 // 100 MB

func main() {
	addr := flag.String("addr", "127.0.0.1:7000", "P2P address to listen on")
	dialList := flag.String("dial", "", "comma-separated peer addresses to connect to")
	keyPath := flag.String("key", "node_data/node.key", "path to Ed25519 key file")
	advertise := flag.String("advertise", "", "address other nodes can dial, e.g. node3:7000")
	httpAddr := flag.String("metrics", "127.0.0.1:9100", "HTTP address for /metrics and the API")
	otelEndpoint := flag.String("otel", "", "OpenTelemetry collector endpoint (e.g. localhost:4318)")
	flag.Parse()

	// --- Identity and tracing ---
	node, err := core.NewNode(*keyPath)
	if err != nil {
		log.Fatalf("create node: %v", err)
	}

	if *otelEndpoint != "" {
		shutdown, err := common.InitTracing(context.Background(), node.ID.String()[:8], *otelEndpoint)
		if err != nil {
			log.Printf("tracing unavailable: %v", err)
		} else {
			defer shutdown(context.Background())
			log.Printf("tracing enabled → %s", *otelEndpoint)
		}
	}

	node.Advertise = *advertise
	if err := node.Listen(*addr); err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("node %s listening on %s", node.ID, *addr)

	// --- Subsystems: created BEFORE dialing so their subscriptions
	// exist when the first messages arrive ---
	gossipEngine := gossip.NewEngine(node)
	gossipEngine.Start()

	dhtNode := dht.NewDHTNode(node, *addr)
	dhtNode.Start()

	transferEngine := transfer.NewEngine(node, dhtNode, *addr)
	transferEngine.Start()

	// --- Connect to peers ---
	if *dialList != "" {
		var peers []string
		for _, p := range strings.Split(*dialList, ",") {
			peers = append(peers, strings.TrimSpace(p))
		}
		node.Maintain(peers)
	}
	node.StartPeerExchange()
	go bootstrapDHT(node, dhtNode)

	// --- HTTP: metrics + API ---
	gatherers := prometheus.Gatherers{
		node.Registry(),
		gossipEngine.Registry(),
		dhtNode.Registry(),
		transferEngine.Registry(),
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(gatherers, promhttp.HandlerOpts{}))
	mux.HandleFunc("POST /share", shareHandler(transferEngine))
	mux.HandleFunc("GET /fetch/{root}", fetchHandler(transferEngine))
	mux.HandleFunc("POST /gossip", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil {
			http.Error(w, "read fail: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := gossipEngine.Broadcast(body); err != nil {
			http.Error(w, "broadcast fail: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("POST /dht/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := dhtNode.Store(r.PathValue("key"), body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /dht/{key}", func(w http.ResponseWriter, r *http.Request) {
		values, ok := dhtNode.FindValue(r.PathValue("key"))
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		out := make([]string, len(values))
		for i, v := range values {
			out[i] = string(v)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	})

	go func() {
		log.Printf("HTTP (metrics + API) on http://%s", *httpAddr)
		if err := http.ListenAndServe(*httpAddr, mux); err != nil {
			log.Printf("http server error: %v", err)
		}
	}()

	go func() {
		for data := range gossipEngine.Received {
			fmt.Printf("[gossip] %s\n", data)
		}
	}()

	// --- Wait for shutdown ---
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down...")
	transferEngine.Stop()
	dhtNode.Stop()
	gossipEngine.Stop()
	node.Shutdown()
}

// bootstrapDHT keeps the routing table in sync with the connected peers.
// Peers that connect later (after this node started) are picked up on
// the next tick. Our DHT sends RPCs by NodeID, so the ID is enough.
func bootstrapDHT(node *core.Node, d *dht.Node) {
	time.Sleep(2 * time.Second)
	found := d.FindNode(node.ID)
	log.Printf("DHT bootstrap: %d peers connected, lookup found %d nodes", len(node.Peers()), len(found))
}

// shareHandler: POST /share with the file as the request body.
// Returns the Merkle root hash as hex.
func shareHandler(t *transfer.Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tmp, err := os.CreateTemp("", "share-*")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer os.Remove(tmp.Name())

		size, err := io.Copy(tmp, http.MaxBytesReader(w, r.Body, maxUploadSize))
		tmp.Close()
		if err != nil {
			http.Error(w, "upload failed: "+err.Error(), http.StatusBadRequest)
			return
		}

		m, err := t.Share(tmp.Name())
		if err != nil {
			http.Error(w, "share failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		log.Printf("shared %d bytes in %d chunks, root %x", size, len(m.Chunks), m.Root)
		fmt.Fprintf(w, "%x\n", m.Root)
	}
}

// fetchHandler: GET /fetch/<root-hex>. Returns the file bytes.
func fetchHandler(t *transfer.Engine) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, err := hex.DecodeString(r.PathValue("root"))
		if err != nil || len(raw) != 32 {
			http.Error(w, "root must be 64 hex characters", http.StatusBadRequest)
			return
		}
		var root [32]byte
		copy(root[:], raw)

		start := time.Now()
		data, err := t.FetchFile(root)
		if err != nil {
			http.Error(w, "fetch failed: "+err.Error(), http.StatusBadGateway)
			return
		}

		log.Printf("fetched %d bytes in %v", len(data), time.Since(start))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(data)
	}
}