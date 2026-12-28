package yamlvalue

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"go.yaml.in/yaml/v3"
)

// DecodeDocument reads a strict configuration file. A trailing separator or
// empty map has no settings, but it cannot hide another document after it.
func DecodeDocument(body []byte, target any) error {
	decoder := yaml.NewDecoder(bytes.NewReader(body))
	decoder.KnownFields(true)
	if err := decoder.Decode(target); err != nil {
		return err
	}
	for {
		var next yaml.Node
		err := decoder.Decode(&next)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, node := range next.Content {
			if node.Kind == yaml.ScalarNode && node.Tag == "!!null" || node.Kind == yaml.MappingNode && len(node.Content) == 0 {
				continue
			}
			return fmt.Errorf("the file holds more than one document at line %d", node.Line)
		}
	}
}
