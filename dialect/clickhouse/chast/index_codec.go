package chast

import (
	"ptah.run/core/schemaext"
	"ptah.run/internal/wireshape"
)

func indexCodec() schemaext.Codec {
	required := []string{"name", "expression", "index_type", "granularity"}
	return operationCodec(&AddSkippingIndex{},
		`{"type":"object","required":["name","expression","index_type","granularity"],
			"additionalProperties":false,"properties":{"name":{"type":"string","minLength":1},"expression":{"type":"string","minLength":1},"index_type":{"type":"string"},
			"granularity":{"type":"integer","minimum":0},"if_not_exists":{"type":"boolean"}},"defaults":{"index_type":"minmax","granularity":1}}`,
		wireshape.Object(schemaext.ObjectShape{Name: "ClickHouse ADD INDEX", Allowed: append(required, "if_not_exists"), Required: required}))
}

func dropIndexCodec() schemaext.Codec {
	keys := []string{"name"}
	return operationCodec(&DropSkippingIndex{},
		`{"type":"object","required":["name"],"additionalProperties":false,"properties":{"name":{"type":"string","minLength":1}}}`,
		wireshape.Object(schemaext.ObjectShape{Name: "ClickHouse DROP INDEX", Allowed: keys, Required: keys}))
}
