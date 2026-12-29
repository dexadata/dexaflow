package domain

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// AlertPlaceholders names every substitution an alert message template may
// use, in the order the docs list them. internal/alerts renders exactly these
// (its Placeholders is this list), and template validation reads it here, so
// a placeholder added to the renderer and here is supported everywhere at
// once, and one added to only one of them fails the round-trip test.
var AlertPlaceholders = []string{"dag", "run_id", "logical_date", "task", "tasks"}

// ErrUnknownAlertPlaceholder reports an alert message template referencing a
// substitution Dexaflow does not perform.
var ErrUnknownAlertPlaceholder = errors.New("unknown alert placeholder")

// placeholderRe matches a {{name}} span, tolerating inner spaces so an
// Airflow-style "{{ ds }}" is reported by name rather than passing through as
// unrecognized text.
var placeholderRe = regexp.MustCompile(`\{\{\s*([^{}]*?)\s*\}\}`)

// validateAlertTemplates rejects a placeholder Render will not substitute.
//
// An unknown placeholder is not a rendering error — Render leaves it alone — so
// it survives compile and reaches the operator verbatim. "etl failed on
// {{taskk}}" is a silent misconfiguration that only shows itself in the alert
// that was supposed to explain an outage, which is the worst moment to find it.
//
// The check runs at compile, while the author is still looking at the file.
func (c *DexaflowConfig) validateAlertTemplates() error {
	if c.Alerts == nil {
		return nil
	}
	known := make(map[string]bool, len(AlertPlaceholders))
	for _, name := range AlertPlaceholders {
		known[name] = true
	}
	for i, rule := range c.Alerts.OnFailure {
		var unknown []string
		for _, m := range placeholderRe.FindAllStringSubmatch(rule.Message, -1) {
			if name := m[1]; !known[name] {
				unknown = append(unknown, name)
			}
		}
		if len(unknown) > 0 {
			return fmt.Errorf("%w in alerts.on_failure[%d].message: %s; supported: %s",
				ErrUnknownAlertPlaceholder, i, strings.Join(unknown, ", "), supportedList())
		}
	}
	return nil
}

// supportedList renders the placeholder vocabulary for an error message.
func supportedList() string {
	out := make([]string, 0, len(AlertPlaceholders))
	for _, name := range AlertPlaceholders {
		out = append(out, "{{"+name+"}}")
	}
	return strings.Join(out, " ")
}
