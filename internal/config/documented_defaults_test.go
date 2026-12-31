package config_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/config"
)

// The guards below compare the defaults the prose states with the defaults
// the code has. A default is usually written in more than one place: the
// chart's values.yaml comment (which helm-docs turns into the chart README and
// the Helm values page), the configuration reference's hand-written half
// (internal/tools/configref/settings.yaml) and the code. The generated tables
// cannot drift, but a sentence can, and docs-gap.sh cannot see it: it asks
// whether a change was documented, not whether every page that cites the old
// value was updated. That is how "the server's default of 30s" outlived the
// 0.5.9 change of ui.auto_refresh_interval_seconds to 5s in values.yaml.

// codeDefaults are the settings whose bound default is a sentinel the code
// replaces, with the value the code uses instead. The prose states that
// value, so it is what a claim is checked against.
var codeDefaults = map[string]string{
	// 0 falls back to the SPA polling constant (internal/api/ui.go).
	"ui.auto_refresh_interval_seconds": strconv.Itoa(api.DefaultUIAutoRefreshIntervalSeconds),
	// Empty runs every component in one process.
	"server.role": config.RoleAll,
}

// docValue is one value as prose writes it: a backticked literal, a quoted
// string, a quantity with an optional unit, or a word for a state.
const docValue = "(`[^`]+`" +
	`|"[^"]*"` +
	`|-?\b\d+(?:\.\d+)?\s?(?:ms|s|m|h|d|MiB|GiB|KiB)?\b` +
	`|\b(?:null|Null|empty|Empty|unset|Unset|true|True|false|False|on|On|ON|off|Off|OFF)\b)`

// serverClaims find a sentence that states the server's default.
var serverClaims = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bserver(?:'s)?(?: own)?(?: [a-z-]+)? default(?:s)?(?: of| is)?,?\s+` + docValue),
	regexp.MustCompile(`(?i)\bserver (?:keeps its default|falls back to(?: the)?)\s+` + docValue),
	regexp.MustCompile(`(?i)` + docValue + ` is the server's own default`),
}

// selfClaims find a sentence that names the default of the key it documents:
// "`envvar` (default)", "Null or 0 (default)", "`idp` (the default)".
var selfClaims = []*regexp.Regexp{
	regexp.MustCompile(docValue + `(?:\s+or\s+` + docValue + `)?\s*\((?:the )?default\b`),
}

// settingClaims are the shapes settings.yaml uses for the default of the
// setting a description belongs to.
var settingClaims = []*regexp.Regexp{
	regexp.MustCompile(`(?i)falls back to (?:the )?` + docValue + ` default`),
	regexp.MustCompile(`(?i)\bthe default is ` + docValue),
	regexp.MustCompile(`(?i)\bdefaults to ` + docValue),
	regexp.MustCompile(docValue + ` by default`),
	selfClaims[0],
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Join(filepath.Dir(thisFile), "..", "..")
}

// serverDefaultsByKey is the effective default of every server setting.
func serverDefaultsByKey() map[string]config.Setting {
	out := map[string]config.Setting{}
	for _, s := range config.ServerSettings() {
		if v, ok := codeDefaults[s.Key]; ok {
			s.Default = v
		}
		out[s.Key] = s
	}
	return out
}

// docComment is the comment block right above one key of values.yaml.
type docComment struct {
	path string
	line int
	text string
}

var valuesKeyRe = regexp.MustCompile(`^(\s*)([A-Za-z0-9_]+):`)

// valuesComments returns the comment above every key of a values document,
// with the dotted path of the key.
func valuesComments(raw string) []docComment {
	type level struct {
		indent int
		key    string
	}
	var out []docComment
	var stack []level
	var buf []string
	for i, line := range strings.Split(raw, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			buf = append(buf, strings.TrimSpace(strings.TrimLeft(trimmed, "#")))
			continue
		}
		m := valuesKeyRe.FindStringSubmatch(line)
		if m == nil {
			buf = nil
			continue
		}
		for len(stack) > 0 && stack[len(stack)-1].indent >= len(m[1]) {
			stack = stack[:len(stack)-1]
		}
		stack = append(stack, level{len(m[1]), m[2]})
		keys := make([]string, len(stack))
		for j, l := range stack {
			keys[j] = l.key
		}
		if len(buf) > 0 {
			out = append(out, docComment{strings.Join(keys, "."), i + 1, strings.Join(buf, " ")})
		}
		buf = nil
	}
	return out
}

// lookup returns the value at a dotted path of a decoded values document.
func lookup(doc map[string]any, path string) (any, bool) {
	var node any = doc
	for _, k := range strings.Split(path, ".") {
		m, ok := node.(map[string]any)
		if !ok {
			return nil, false
		}
		if node, ok = m[k]; !ok {
			return nil, false
		}
	}
	return node, true
}

var camelHump = regexp.MustCompile(`([a-z0-9])([A-Z])`)

// settingOf names the server setting a chart value documents: the one setting
// key its comment names in backticks, else the snake_case form of its path,
// with or without the chart's `config.` prefix.
func settingOf(c docComment, settings map[string]config.Setting) (string, bool) {
	snake := strings.ToLower(camelHump.ReplaceAllString(c.path, "${1}_${2}"))
	named := map[string]bool{}
	for _, m := range regexp.MustCompile("`([a-z0-9_.]+)`").FindAllStringSubmatch(c.text, -1) {
		if _, ok := settings[m[1]]; ok {
			named[m[1]] = true
		}
	}
	for _, k := range []string{snake, strings.TrimPrefix(snake, "config.")} {
		if _, ok := settings[k]; ok && (len(named) == 0 || named[k]) {
			return k, true
		}
	}
	if len(named) == 1 {
		for k := range named {
			return k, true
		}
	}
	return "", false
}

// unitScale converts a quantity's unit to seconds or bytes.
var unitScale = map[string]float64{
	"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400,
	"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30,
}

var quantityRe = regexp.MustCompile(`^(-?\d+(?:\.\d+)?)\s?(ms|s|m|h|d|KiB|MiB|GiB)?$`)

// canon turns a written value into a form two spellings of one value share.
// unit is the unit a bare number is in: "s" for a _seconds setting, "ms" for
// a _ms one, "" otherwise.
func canon(v, unit string) string {
	v = strings.Trim(strings.TrimSpace(v), "`\"")
	switch strings.ToLower(v) {
	case "", "null", "empty", "unset", "none", "[]", "{}":
		return "<empty>"
	case "true", "on":
		return "true"
	case "false", "off":
		return "false"
	}
	if d, err := time.ParseDuration(v); err == nil && strings.IndexFunc(v, func(r rune) bool { return r >= 'a' && r <= 'z' }) >= 0 {
		return strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
	}
	if m := quantityRe.FindStringSubmatch(v); m != nil {
		n, _ := strconv.ParseFloat(m[1], 64)
		u := m[2]
		if u == "" {
			u = unit
		}
		if scale, ok := unitScale[u]; ok {
			n *= scale
		}
		return strconv.FormatFloat(n, 'f', -1, 64)
	}
	return v
}

// settingUnit is the unit a bare number of a setting is in.
func settingUnit(s config.Setting) string {
	switch {
	case strings.HasSuffix(s.Key, "_seconds"):
		return "s"
	case strings.HasSuffix(s.Key, "_ms"):
		return "ms"
	}
	return ""
}

// canonValue is canon for a decoded YAML value.
func canonValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "<empty>"
	case []any:
		if len(x) == 0 {
			return "<empty>"
		}
		parts := make([]string, len(x))
		for i, e := range x {
			parts[i] = strconv.Quote(fmt.Sprint(e))
		}
		return "[" + strings.Join(parts, ",") + "]"
	case map[string]any:
		if len(x) == 0 {
			return "<empty>"
		}
		return fmt.Sprint(x)
	default:
		return canon(fmt.Sprint(x), "")
	}
}

// TestChartCommentsStateTheServerDefault: where a values.yaml comment says
// what the server does by default ("the server's default of 5s", "keeps the
// server default of 60s"), that is the server's actual default.
func TestChartCommentsStateTheServerDefault(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "helm", "dexaflow", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	settings := serverDefaultsByKey()
	checked := 0
	for _, c := range valuesComments(string(raw)) {
		for _, re := range serverClaims {
			for _, m := range re.FindAllStringSubmatch(c.text, -1) {
				key, ok := settingOf(c, settings)
				if !ok {
					t.Errorf("values.yaml:%d %s states a server default (%q) but names no server setting: name it in backticks so the claim can be checked", c.line, c.path, m[0])
					continue
				}
				s := settings[key]
				checked++
				if got, want := canon(m[1], settingUnit(s)), canon(s.Default, settingUnit(s)); got != want {
					t.Errorf("values.yaml:%d %s says the server default is %s, but %s defaults to %s%s", c.line, c.path, m[1], key, s.Default, settingUnit(s))
				}
			}
		}
	}
	t.Logf("checked %d server default claims", checked)
	if checked < 5 {
		t.Fatalf("checked %d server default claims in values.yaml, want the full set: the patterns no longer match", checked)
	}
}

// TestChartCommentsStateTheirOwnDefault: where a values.yaml comment marks a
// value as the default ("`envvar` (default)", "Null or 0 (default)"), that is
// the value values.yaml ships.
func TestChartCommentsStateTheirOwnDefault(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "helm", "dexaflow", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err = yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, c := range valuesComments(string(raw)) {
		v, ok := lookup(doc, c.path)
		if _, section := v.(map[string]any); !ok || section {
			// A section's comment speaks of the section, not of one value.
			continue
		}
		shipped := canonValue(v)
		for _, m := range selfClaims[0].FindAllStringSubmatch(c.text, -1) {
			checked++
			if canon(m[1], "") == shipped || (m[2] != "" && canon(m[2], "") == shipped) {
				continue
			}
			t.Errorf("values.yaml:%d %s marks %s as the default, but the value shipped is %v", c.line, c.path, strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(m[0]), "(default")), v)
		}
	}
	t.Logf("checked %d default markers", checked)
	if checked < 50 {
		t.Fatalf("checked %d default markers in values.yaml, want the full set: the pattern no longer matches", checked)
	}
}

// TestReferenceDescriptionsStateTheDefault: a description in settings.yaml
// that states its setting's default ("falls back to the 5s default", "the
// default is `2160h`") states the one the code has. The generated table's
// Default column cannot drift; the sentence beside it can.
func TestReferenceDescriptionsStateTheDefault(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "internal", "tools", "configref", "settings.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Settings map[string]struct {
			Description string `yaml:"description"`
		} `yaml:"settings"`
	}
	if err = yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	settings := serverDefaultsByKey()
	checked := 0
	for key, entry := range doc.Settings {
		s, ok := settings[key]
		if !ok {
			continue
		}
		for _, re := range settingClaims {
			for _, m := range re.FindAllStringSubmatch(entry.Description, -1) {
				checked++
				want := canon(s.Default, settingUnit(s))
				if canon(m[1], settingUnit(s)) == want || (len(m) > 2 && m[2] != "" && canon(m[2], settingUnit(s)) == want) {
					continue
				}
				t.Errorf("settings.yaml %s says %q, but its default is %s%s", key, m[0], s.Default, settingUnit(s))
			}
		}
	}
	t.Logf("checked %d default claims", checked)
	if checked < 10 {
		t.Fatalf("checked %d default claims in settings.yaml, want the full set: the patterns no longer match", checked)
	}
}
