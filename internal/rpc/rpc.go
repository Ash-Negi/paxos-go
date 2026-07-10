// Package rpc is the TCP transport shared by the paxos and kvstore packages:
// one request per connection, a gob-encoded method name and argument struct
// in, a gob-encoded reply struct out.
//
// It exists so both packages share one wire format and one home for the
// fault-injection knobs (dropped requests, discarded replies, deaf server)
// that the test suites rely on.
package rpc

import (
	"encoding/gob"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"time"
)

// Handler dispatches one request. Implementations switch on method, decode
// the argument struct with decode, and return the reply struct to send back.
// A non-nil error abandons the connection without replying.
type Handler func(method string, decode func(args any) error) (reply any, err error)

// Server accepts TCP connections on one address and serves each request with
// a Handler.
type Server struct {
	lis        net.Listener
	handler    Handler
	dead       atomic.Bool
	deaf       atomic.Bool
	unreliable atomic.Bool
	requests   atomic.Int64
}

// Listen starts a server on addr ("host:port"). It binds all interfaces on
// addr's port: in cluster deployments the configured host is a DNS name for
// the machine itself and may not be bindable directly.
func Listen(addr string, h Handler) (*Server, error) {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return nil, err
	}
	s := &Server{lis: lis, handler: h}
	go s.acceptLoop()
	return s, nil
}

// Close shuts the listener down. In-flight requests are abandoned.
func (s *Server) Close() {
	s.dead.Store(true)
	s.lis.Close()
}

// SetDeaf makes the server hang up on every incoming connection. It keeps
// accepting, so clients see a hangup rather than a refused connection —
// this simulates a live host whose process has stopped listening.
func (s *Server) SetDeaf(v bool) { s.deaf.Store(v) }

// SetUnreliable makes the server randomly drop ~10% of requests before
// processing and discard the reply of a further ~20% after processing —
// the standard failure model from the MIT 6.824 labs. The second case is
// the nasty one: the request executes but the caller cannot know.
func (s *Server) SetUnreliable(v bool) { s.unreliable.Store(v) }

// Requests reports how many requests have been admitted for processing.
func (s *Server) Requests() int { return int(s.requests.Load()) }

func (s *Server) acceptLoop() {
	for {
		conn, err := s.lis.Accept()
		if err != nil {
			return // listener closed
		}
		if s.dead.Load() {
			conn.Close()
			return
		}
		if s.deaf.Load() || (s.unreliable.Load() && rand.IntN(10) == 0) {
			conn.Close()
			continue
		}
		s.requests.Add(1)
		discardReply := s.unreliable.Load() && rand.IntN(5) == 0
		go s.serve(conn, discardReply)
	}
}

func (s *Server) serve(conn net.Conn, discardReply bool) {
	defer conn.Close()
	dec := gob.NewDecoder(conn)
	var method string
	if err := dec.Decode(&method); err != nil {
		return
	}
	reply, err := s.handler(method, func(args any) error { return dec.Decode(args) })
	if err != nil || discardReply {
		return
	}
	gob.NewEncoder(conn).Encode(reply)
}

// Call sends one request to addr and decodes the response into reply.
// It reports false on any failure — connect error, timeout, or a server that
// processed the request but never replied. Callers must therefore treat
// false as "outcome unknown", not "not executed".
func Call(addr, method string, args, reply any, dialTimeout, replyTimeout time.Duration) bool {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return false
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(replyTimeout))
	enc := gob.NewEncoder(conn)
	if enc.Encode(method) != nil || enc.Encode(args) != nil {
		return false
	}
	return gob.NewDecoder(conn).Decode(reply) == nil
}
