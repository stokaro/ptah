package projectconfig

import (
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/platform"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devreference"
)

func (p atlasParser) preparedDevURL(key atlasDockerBlockKey, block *hclsyntax.Block) (string, error) {
	engine, ok := platform.Lookup(key.typ)
	if !ok || !engine.CleanCheck.StartingPoint {
		return "", fmt.Errorf("dev database engine %q cannot restore a baseline", key.typ)
	}
	if len(block.Body.Blocks) != 0 {
		return "", unsupportedBlock(block)
	}
	for name, attr := range attributesInSourceOrder(block.Body.Attributes) {
		if name != "url" && name != "baseline" {
			return "", unsupportedAttr(name, attr)
		}
	}
	values, err := p.dockerStrings(block, "url", "baseline")
	if err != nil {
		return "", err
	}
	for _, name := range []string{"url", "baseline"} {
		if err := requireDockerValue(key.String(), block, values, name); err != nil {
			return "", err
		}
	}
	dst, err := url.Parse(values["url"])
	if err != nil || platform.NormalizeDialect(dst.Scheme) != platform.NormalizeDialect(key.typ) {
		return "", fmt.Errorf("%s requires a direct %s URL", key, key.typ)
	}
	if dst.Fragment != "" {
		return "", fmt.Errorf("%s URL must not have a fragment", key)
	}
	return devreference.Declare(values["url"], values["baseline"]), nil
}

func (p atlasParser) configureContainer(block *hclsyntax.Block, d *devdocker.Declaration) error {
	for _, key := range []string{"command", "init", "volumes"} {
		attr := block.Body.Attributes[key]
		if attr == nil {
			continue
		}
		values, err := p.stringOrStringListAttr(key, attr)
		if err != nil {
			return err
		}
		for _, value := range values {
			if strings.TrimSpace(value) == "" || strings.ContainsRune(value, 0) {
				return fmt.Errorf("docker %s requires nonempty values at %s", key, attr.NameRange)
			}
			switch key {
			case "command":
				d.Command = append(d.Command, value)
			case "init":
				d.Init = append(d.Init, value)
			case "volumes":
				volume, err := p.readOnlyMount(value)
				if err != nil {
					return fmt.Errorf("docker volumes at %s: %w", attr.NameRange, err)
				}
				d.Volumes = append(d.Volumes, volume)
			}
		}
	}
	return nil
}

// Only ordinary project files can be mounted. A colon in a source name
// could inject an additional Docker mount option, including write access.
func (p atlasParser) readOnlyMount(raw string) (string, error) {
	from, to, _ := strings.Cut(raw, ":")
	to = strings.TrimSuffix(to, ":ro")
	if !path.IsAbs(to) || path.Clean(to) != to || strings.ContainsAny(to, ":\\") || validateAtlasLocalPathValue(from) != nil {
		return "", fmt.Errorf("mount a relative project file at an absolute container path, optionally with :ro")
	}
	root, err := filepath.Abs(p.resolveExternalSchemaWorkingDir("."))
	if err != nil {
		return "", err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	file, err := filepath.EvalSymlinks(filepath.Join(root, filepath.FromSlash(from)))
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(root, file)
	if err != nil || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("mount source escapes the project directory")
	}
	info, err := os.Stat(file)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("mount source must be a regular project file")
	}
	return file + ":" + to + ":ro", nil
}
