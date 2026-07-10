// Package kvstore is a replicated key/value store built on the paxos
// package. Every replica owns one Paxos peer; the shared Paxos log defines
// the order in which operations apply, giving clients linearizable Get/Put
// and at-most-once Put even across retries.
package kvstore

import (
	"encoding/gob"
	"hash/fnv"
	"io"
	"strconv"
)

// Err values carried in RPC replies.
const (
	OK       = "OK"
	ErrNoKey = "ErrNoKey"
)

// Method names on the wire.
const (
	methodGet = "KV.Get"
	methodPut = "KV.Put"
)

// PutArgs asks a server to write Key. With DoHash set the stored value
// becomes hashChain(old, Value) and the reply carries the old value —
// which is what lets tests detect a Put applying twice.
type PutArgs struct {
	Key       string
	Value     string
	DoHash    bool
	RequestID int64
}

// PutReply carries the previous value for DoHash puts.
type PutReply struct {
	Err           string
	PreviousValue string
}

// GetArgs asks a server to read Key.
type GetArgs struct {
	Key       string
	RequestID int64
}

// GetReply carries the value, or Err == ErrNoKey.
type GetReply struct {
	Err   string
	Value string
}

// Op is the value proposed to Paxos for each client request. It is a plain
// comparable struct: the server decides whether the value decided at a slot
// is its own op by == comparison, so every field matters for equality.
type Op struct {
	Kind      string // "Get" or "Put"
	Key       string
	Value     string
	RequestID int64 // unique per client call; keys Put deduplication
	DoHash    bool
}

func init() {
	// Ops travel inside interface-typed fields of paxos messages.
	gob.Register(Op{})
}

// hashChain is the PutHash combining function: FNV-1a over prev+val,
// rendered as the decimal string of the 32-bit sum.
func hashChain(prev, val string) string {
	h := fnv.New32a()
	io.WriteString(h, prev+val)
	return strconv.FormatUint(uint64(h.Sum32()), 10)
}
