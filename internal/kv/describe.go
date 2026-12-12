package kv

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	kvv1 "github.com/surya-8143/raftscope/gen/kv/v1"
)

// DescribeCommand summarizes a log entry payload for people, for example
// "put user:1 (12 bytes)". It is for dashboards and logs only.
func DescribeCommand(data []byte) string {
	if len(data) == 0 {
		return "no-op"
	}
	var cmd kvv1.Command
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return fmt.Sprintf("%d bytes (not a command)", len(data))
	}
	switch op := cmd.Op.(type) {
	case *kvv1.Command_Put:
		return fmt.Sprintf("put %s (%d bytes)", shortKey(op.Put.Key), len(op.Put.Value))
	case *kvv1.Command_Delete:
		return "delete " + shortKey(op.Delete.Key)
	case *kvv1.Command_CompareAndSwap:
		return fmt.Sprintf("cas %s (%d bytes)", shortKey(op.CompareAndSwap.Key), len(op.CompareAndSwap.Value))
	}
	return "unknown command"
}

func shortKey(k string) string {
	const max = 32
	if len(k) > max {
		return fmt.Sprintf("%q...", k[:max])
	}
	return fmt.Sprintf("%q", k)
}
