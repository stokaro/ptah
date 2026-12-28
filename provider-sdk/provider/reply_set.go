package provider

import (
	"slices"

	"google.golang.org/protobuf/proto"
)

// replySet indexes flat protocol messages by their known fields. Equal
// messages can have unknown fields in different orders, so keep those out
// of the index and use proto.Equal for collisions.
type replySet map[string][]proto.Message

func (seen replySet) duplicate(value proto.Message) bool {
	key := value
	if len(value.ProtoReflect().GetUnknown()) != 0 {
		key = proto.Clone(value)
		key.ProtoReflect().SetUnknown(nil)
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(key)
	if err != nil {
		// A reference can hold invalid UTF-8 before transport. Keep the
		// validator's equality rule even when the message cannot be encoded.
		data = nil
	}
	bucket := seen[string(data)]
	if slices.ContainsFunc(bucket, func(other proto.Message) bool { return proto.Equal(other, value) }) {
		return true
	}
	seen[string(data)] = append(bucket, value)
	return false
}
