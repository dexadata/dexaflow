package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// schemaPath is the dexaflow.yaml JSON Schema the compiler validates against.
const schemaPath = "internal/domain/schemas/leoflow-yaml-schema.json"

// projectDoc is the hand-written part of one dexaflow.yaml key's row: what the
// schema cannot say, such as links to the pages that explain the key.
type projectDoc struct {
	Type  string `yaml:"type"`
	Notes string `yaml:"notes"`
}

// projectKey is one top-level property of the dexaflow.yaml schema.
type projectKey struct {
	Name        string
	Required    bool
	Type        string
	Default     string
	Description string
}

// schemaProp is the part of a schema property the table renders.
type schemaProp struct {
	Type        string    `yaml:"type"`
	Description string    `yaml:"description"`
	Enum        []string  `yaml:"enum"`
	Minimum     *int      `yaml:"minimum"`
	Maximum     *int      `yaml:"maximum"`
	Default     yaml.Node `yaml:"default"`
}

// loadProjectKeys reads the schema's top-level properties in file order (the
// schema is JSON, which yaml.v3 reads, keeping the order a map would lose).
func loadProjectKeys(root string) ([]projectKey, error) {
	data, err := os.ReadFile(filepath.Join(root, schemaPath))
	if err != nil {
		return nil, fmt.Errorf("reading schema: %w", err)
	}
	var doc struct {
		Required   []string  `yaml:"required"`
		Properties yaml.Node `yaml:"properties"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", schemaPath, err)
	}
	required := map[string]bool{}
	for _, r := range doc.Required {
		required[r] = true
	}
	props := doc.Properties.Content
	keys := make([]projectKey, 0, len(props)/2)
	for i := 0; i+1 < len(props); i += 2 {
		var p schemaProp
		if err := props[i+1].Decode(&p); err != nil {
			return nil, fmt.Errorf("%s: property %s: %w", schemaPath, props[i].Value, err)
		}
		keys = append(keys, projectKey{
			Name:        props[i].Value,
			Required:    required[props[i].Value],
			Type:        schemaType(p),
			Default:     schemaDefault(p.Default),
			Description: p.Description,
		})
	}
	return keys, nil
}

func schemaType(p schemaProp) string {
	switch {
	case len(p.Enum) > 0:
		vals := make([]string, 0, len(p.Enum))
		for _, v := range p.Enum {
			vals = append(vals, "`"+v+"`")
		}
		return strings.Join(vals, ", ")
	case p.Type == "array":
		return "list"
	case p.Type == "integer" && p.Minimum != nil && p.Maximum != nil:
		return fmt.Sprintf("integer, %d to %d", *p.Minimum, *p.Maximum)
	default:
		return p.Type
	}
}

func schemaDefault(n yaml.Node) string {
	switch n.Kind {
	case yaml.ScalarNode:
		return "`" + n.Value + "`"
	case yaml.SequenceNode:
		vals := make([]string, 0, len(n.Content))
		for _, c := range n.Content {
			vals = append(vals, "`"+c.Value+"`")
		}
		return strings.Join(vals, ", ")
	case 0:
		return ""
	default:
		return "see the notes"
	}
}

// projectTable renders the dexaflow.yaml keys: names, types and defaults from
// the schema, notes from settings.yaml or else the schema's description.
func (g *generator) projectTable() (string, error) {
	var b strings.Builder
	b.WriteString("| Key | Type | Default | Notes |\n|---|---|---|---|")
	for _, k := range g.project {
		g.usedProject[k.Name]++
		doc := g.reg.Project[k.Name]
		notes := doc.Notes
		if notes == "" {
			notes = k.Description
		}
		if notes == "" {
			return "", fmt.Errorf("dexaflow.yaml key %s has no description: add one to %s or notes to %s",
				k.Name, schemaPath, registryPath)
		}
		typ := k.Type
		if doc.Type != "" {
			typ = doc.Type
		}
		name := "`" + k.Name + "`"
		if k.Required {
			name += " _(required)_"
		}
		def := k.Default
		if def == "" {
			def = "_(none)_"
		}
		fmt.Fprintf(&b, "\n| %s | %s | %s | %s |", name, cell(typ), cell(def), cell(notes))
	}
	return b.String(), nil
}

// projectCoverage reports dexaflow.yaml keys on no table or on several, and
// notes for keys the schema does not have.
func (g *generator) projectCoverage() []string {
	var problems []string
	known := map[string]bool{}
	for _, k := range g.project {
		known[k.Name] = true
		switch n := g.usedProject[k.Name]; n {
		case 0:
			problems = append(problems, fmt.Sprintf("dexaflow.yaml key %s is on no table: add a `project` block", k.Name))
		case 1:
		default:
			problems = append(problems, fmt.Sprintf("dexaflow.yaml key %s is on %d tables", k.Name, n))
		}
	}
	for name := range g.reg.Project {
		if !known[name] {
			problems = append(problems, fmt.Sprintf("%s has notes for %s, which is no key of %s", registryPath, name, schemaPath))
		}
	}
	return problems
}
