// Package hashchain implements the FNV-1a value-chaining scheme behind
// PutHash in both kvstore and shardkv: each hash folds in the previous
// value, so replaying the same PutHash twice produces a different result
// than applying it once — which is what makes an at-most-once violation
// observable in tests.
package hashchain

import (
	"hash/fnv"
	"io"
	"strconv"
)

// Next returns FNV-1a(prev+val), rendered as a decimal string to match
// Go's hash/fnv.New32a() output convention used elsewhere in this project.
func Next(prev, val string) string {
	h := fnv.New32a()
	io.WriteString(h, prev+val)
	return strconv.FormatUint(uint64(h.Sum32()), 10)
}
