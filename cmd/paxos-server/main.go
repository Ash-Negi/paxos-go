// Command paxos-server puts an HTTP API in front of a Paxos cluster.
//
// Two run modes:
//
//   - Local (no env vars): spawns 3 peers in this process on localhost.
//     Useful for poking at the protocol with curl.
//   - Distributed (PEERS set): runs as a single peer that talks to the
//     others over the network — one process per peer. This is what the
//     Kubernetes deployment uses. PEER_INDEX selects which peer this
//     process is; if unset, it is derived from the trailing ordinal of the
//     hostname (StatefulSet pods are named paxos-0, paxos-1, ...).
//
// Endpoints: POST /propose {"seq":0,"value":"x","peer":0}, GET
// /status?seq=0&peer=0, POST /done {"seq":0,"peer":0}, GET /min, GET /max,
// GET /cluster, GET /health. In distributed mode each process serves only
// its own peer and the peer parameter is optional.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Ash-Negi/paxos-go/paxos"
)

const (
	defaultLocalPeers    = 3
	defaultLocalBasePort = 9100
	defaultHTTPPort      = 8080
)

type app struct {
	peers       []*paxos.Paxos // length 1 in distributed mode, N in local mode
	peerIndex   int            // this process's peer index
	peerCount   int            // logical cluster size
	distributed bool
}

func main() {
	httpPort := intEnv("HTTP_PORT", defaultHTTPPort)

	var a *app
	var err error
	if peersCSV := os.Getenv("PEERS"); peersCSV != "" {
		a, err = startDistributed(peersCSV)
	} else {
		a, err = startLocal()
	}
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("listening on http://localhost:%d", httpPort)
	log.Fatal(http.ListenAndServe(fmt.Sprintf(":%d", httpPort), a.routes()))
}

// startDistributed runs this process as one peer of a networked cluster.
// PEERS is the comma-separated host:port list of all peers in cluster order.
func startDistributed(peersCSV string) (*app, error) {
	addrs := strings.Split(peersCSV, ",")
	for i := range addrs {
		addrs[i] = strings.TrimSpace(addrs[i])
	}
	me, err := peerIndex(len(addrs))
	if err != nil {
		return nil, err
	}

	px, err := paxos.New(addrs, me)
	if err != nil {
		return nil, err
	}
	log.Printf("paxos peer %d/%d on %s; cluster %v", me, len(addrs), addrs[me], addrs)
	return &app{
		peers:       []*paxos.Paxos{px},
		peerIndex:   me,
		peerCount:   len(addrs),
		distributed: true,
	}, nil
}

// startLocal brings up a whole cluster in this process.
func startLocal() (*app, error) {
	addrs := make([]string, defaultLocalPeers)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("localhost:%d", defaultLocalBasePort+i)
	}
	peers := make([]*paxos.Paxos, len(addrs))
	for i := range peers {
		px, err := paxos.New(addrs, i)
		if err != nil {
			return nil, err
		}
		peers[i] = px
	}
	log.Printf("paxos cluster: %d peers (local mode)", len(peers))
	return &app{peers: peers, peerCount: len(peers)}, nil
}

// peerIndex resolves this process's peer index from PEER_INDEX, falling
// back to the hostname's trailing ordinal (paxos-2 -> 2).
func peerIndex(peerCount int) (int, error) {
	s := os.Getenv("PEER_INDEX")
	if s == "" {
		host, err := os.Hostname()
		if err != nil {
			return 0, err
		}
		i := strings.LastIndex(host, "-")
		if i < 0 {
			return 0, fmt.Errorf("PEER_INDEX unset and hostname %q has no trailing ordinal", host)
		}
		s = host[i+1:]
	}
	me, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("bad peer index %q: %v", s, err)
	}
	if me < 0 || me >= peerCount {
		return 0, fmt.Errorf("peer index %d out of range for %d peers", me, peerCount)
	}
	return me, nil
}

func (a *app) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /propose", a.handlePropose)
	mux.HandleFunc("GET /status", a.handleStatus)
	mux.HandleFunc("POST /done", a.handleDone)
	mux.HandleFunc("GET /min", a.handleMin)
	mux.HandleFunc("GET /max", a.handleMax)
	mux.HandleFunc("GET /cluster", a.handleCluster)
	mux.HandleFunc("GET /health", a.handleHealth)
	return mux
}

// resolvePeer validates the requested peer (-1 means unspecified) and maps
// it to an index into a.peers. In distributed mode every request is served
// by the local peer.
func (a *app) resolvePeer(requested int) (*paxos.Paxos, int, error) {
	if a.distributed {
		if requested != -1 && requested != a.peerIndex {
			return nil, 0, fmt.Errorf("this process serves peer %d only", a.peerIndex)
		}
		return a.peers[0], a.peerIndex, nil
	}
	if requested == -1 {
		requested = 0
	}
	if requested < 0 || requested >= a.peerCount {
		return nil, 0, fmt.Errorf("peer must be 0-%d", a.peerCount-1)
	}
	return a.peers[requested], requested, nil
}

// ---- handlers --------------------------------------------------------------

func (a *app) handlePropose(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Seq   int    `json:"seq"`
		Value string `json:"value"`
		Peer  *int   `json:"peer"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		httpErr(w, http.StatusBadRequest, "bad JSON: "+err.Error())
		return
	}
	px, peer, err := a.resolvePeer(orMinusOne(body.Peer))
	if err != nil {
		httpErr(w, http.StatusBadRequest, err.Error())
		return
	}
	px.Start(body.Seq, body.Value)
	writeJSON(w, map[string]any{
		"started": true,
		"seq":     body.Seq,
		"peer":    peer,
		"value":   body.Value,
		"note":    "poll /status to see when decided",
	})
}

func (a *app) handleStatus(w http.ResponseWriter, r *http.Request) {
	seq := intQuery(r, "seq", -1)
	px, peer, err := a.resolvePeer(intQuery(r, "peer", -1))
	if err != nil {
		httpErr(w, http.StatusBadRequest, err.Error())
		return
	}

	// Brief poll so callers issuing propose-then-status usually see the
	// decision without their own retry loop.
	decided, value := px.Status(seq)
	for deadline := time.Now().Add(500 * time.Millisecond); !decided && time.Now().Before(deadline); {
		time.Sleep(25 * time.Millisecond)
		decided, value = px.Status(seq)
	}

	resp := map[string]any{"peer": peer, "seq": seq, "decided": decided, "value": nil}
	if decided {
		resp["value"] = fmt.Sprint(value)
	}
	writeJSON(w, resp)
}

func (a *app) handleDone(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Seq  int  `json:"seq"`
		Peer *int `json:"peer"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		httpErr(w, http.StatusBadRequest, "bad JSON: "+err.Error())
		return
	}
	px, peer, err := a.resolvePeer(orMinusOne(body.Peer))
	if err != nil {
		httpErr(w, http.StatusBadRequest, err.Error())
		return
	}
	px.Done(body.Seq)
	writeJSON(w, map[string]any{"peer": peer, "seq": body.Seq, "new_min": px.Min()})
}

func (a *app) handleMin(w http.ResponseWriter, r *http.Request) {
	px, peer, err := a.resolvePeer(intQuery(r, "peer", -1))
	if err != nil {
		httpErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]any{"peer": peer, "min": px.Min()})
}

func (a *app) handleMax(w http.ResponseWriter, r *http.Request) {
	px, peer, err := a.resolvePeer(intQuery(r, "peer", -1))
	if err != nil {
		httpErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, map[string]any{"peer": peer, "max": px.Max()})
}

// handleCluster reports min/max per peer. In distributed mode it only sees
// the local peer; hit each process (or the headless service) for a full
// picture.
func (a *app) handleCluster(w http.ResponseWriter, r *http.Request) {
	type peerInfo struct {
		Peer int `json:"peer"`
		Min  int `json:"min"`
		Max  int `json:"max"`
	}
	infos := make([]peerInfo, 0, len(a.peers))
	for i, px := range a.peers {
		peer := i
		if a.distributed {
			peer = a.peerIndex
		}
		infos = append(infos, peerInfo{Peer: peer, Min: px.Min(), Max: px.Max()})
	}
	writeJSON(w, infos)
}

func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{"ok": true, "peer": a.peerIndex})
}

// ---- helpers ---------------------------------------------------------------

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func httpErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func intQuery(r *http.Request, name string, dflt int) int {
	v, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil {
		return dflt
	}
	return v
}

func orMinusOne(p *int) int {
	if p == nil {
		return -1
	}
	return *p
}

func intEnv(name string, dflt int) int {
	v, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		return dflt
	}
	return v
}
