package cli

import (
	"bytes"
	"fmt"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// planRestoreWorkspace decides where a restore writes the archive's
// workspace and, when that is not the path the archive's config names,
// rewrites the config the restore will write so it names the new path
// (#2725). It returns the directory to restore into.
//
//   - --workspace wins.
//   - A configured path under this home (or a ~ path) stays as it is.
//   - A path under the home the backup was taken in moves to the same place
//     under this home.
//   - Any other path outside this home is refused: writing there could
//     overwrite another user's or another install's files.
func planRestoreWorkspace(archive *archiveContents, home, flag string) (string, error) {
	archived, err := workspaceDirFromConfig(archive.Config)
	if err != nil {
		return "", fmt.Errorf("resolving workspace dir from the archive's config: %w", err)
	}
	target, err := restoreWorkspaceTarget(archived, archive.Manifest.Home, home, flag)
	if err != nil {
		return "", err
	}
	if target != archived && len(archive.Config) > 0 {
		cfg, rerr := setConfigWorkspace(archive.Config, target)
		if rerr != nil {
			return "", fmt.Errorf("pointing the restored config.yaml at %s: %w", target, rerr)
		}
		archive.Config = cfg
	}
	return target, nil
}

// restoreWorkspaceTarget is the path decision of planRestoreWorkspace.
func restoreWorkspaceTarget(archived, archivedHome, home, flag string) (string, error) {
	if flag != "" {
		return filepath.Abs(flag)
	}
	if strings.HasPrefix(archived, "~") || !filepath.IsAbs(archived) || within(home, archived) {
		return archived, nil
	}
	if archivedHome != "" && within(archivedHome, archived) {
		rel, err := filepath.Rel(archivedHome, archived)
		if err != nil {
			return "", err
		}
		return filepath.Join(home, rel), nil
	}
	return "", fmt.Errorf("the archive's workspace %s is outside this home (%s); "+
		"pass --workspace to choose where to restore it; nothing was restored", archived, home)
}

// within reports whether path is dir or under it.
func within(dir, path string) bool {
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(path))
	return err == nil && filepath.IsLocal(rel)
}

// setConfigWorkspace returns configData with its top-level workspace key
// set to dir, keeping every other key and comment.
func setConfigWorkspace(configData []byte, dir string) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(configData, &doc); err != nil {
		return nil, err
	}
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("config.yaml is not a mapping")
	}
	m := doc.Content[0]
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == "workspace" {
			m.Content[i+1].SetString(dir)
			return marshalNode(&doc)
		}
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: "workspace"},
		&yaml.Node{Kind: yaml.ScalarNode, Value: dir})
	return marshalNode(&doc)
}

// marshalNode writes doc with the two-space indent config.yaml uses.
func marshalNode(doc *yaml.Node) ([]byte, error) {
	var b bytes.Buffer
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
