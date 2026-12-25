// SPDX-License-Identifier: Apache-2.0
package eventbridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/shared"
)

// event is the envelope that patterns match and targets receive, in AWS's key order.
type event struct {
	Version    string          `json:"version"`
	ID         string          `json:"id"`
	DetailType string          `json:"detail-type"`
	Source     string          `json:"source"`
	Account    string          `json:"account"`
	Time       string          `json:"time"`
	Region     string          `json:"region"`
	Resources  []string        `json:"resources"`
	Detail     json.RawMessage `json:"detail,omitempty"`
}

func (e event) json() (string, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(e)
	return strings.TrimSuffix(out.String(), "\n"), err
}

func eventTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }

// newEvent builds the envelope of a PutEvents or PutPartnerEvents entry. A
// rejected entry returns the ErrorCode and ErrorMessage to answer instead.
func newEvent(value any) (e event, code, message string) {
	entry, ok := value.(map[string]any)
	if !ok {
		return event{}, "InvalidArgument", "entry must be an object"
	}
	for _, name := range []string{"Source", "DetailType", "Detail"} {
		if text, _ := entry[name].(string); text == "" {
			return event{}, "InvalidArgument", "Parameter " + name + " is not valid. Reason: " + name + " is a required argument."
		}
	}
	detail := entry["Detail"].(string)
	var object map[string]json.RawMessage
	if err := json.Unmarshal([]byte(detail), &object); err != nil || object == nil {
		return event{}, "MalformedDetail", "Detail is malformed."
	}
	e = event{
		Version:    "0",
		ID:         shared.GenerateUUID(),
		DetailType: entry["DetailType"].(string),
		Source:     entry["Source"].(string),
		Account:    defaultAccountID,
		Time:       eventTime(time.Now()),
		Region:     shared.DefaultRegion,
		Resources:  []string{},
		Detail:     json.RawMessage(detail),
	}
	if seconds, ok := entry["Time"].(float64); ok {
		e.Time = eventTime(time.Unix(int64(seconds), 0))
	}
	resources, _ := entry["Resources"].([]any)
	for _, resource := range resources {
		if arn, ok := resource.(string); ok {
			e.Resources = append(e.Resources, arn)
		}
	}
	return e, "", ""
}

// enqueueEvent matches e against the rules of a bus and starts delivery to their targets.
func (p *Provider) enqueueEvent(busName string, e event) error {
	encoded, err := e.json()
	if err != nil {
		return err
	}
	rules, err := p.store.MatchingRules(busName, defaultAccountID, encoded)
	if err != nil {
		return err
	}
	type delivery struct {
		arn     string
		payload string
	}
	var deliveries []delivery
	for _, rule := range rules {
		targets, err := p.store.ListTargetsByRule(rule.Name, busName, defaultAccountID)
		if err != nil {
			return err
		}
		for _, target := range targets {
			payload, err := target.payload(rule, e, encoded)
			if err != nil {
				slog.Warn("EventBridge target input failed", "rule", rule.Name, "target", target.ARN, "error", err)
				continue
			}
			deliveries = append(deliveries, delivery{target.ARN, payload})
		}
	}
	if len(deliveries) > 0 && p.serverPort <= 0 {
		return errors.New("local delivery endpoint is unavailable")
	}
	for _, d := range deliveries {
		go p.dispatchToTarget(d.arn, []byte(d.payload))
	}
	return nil
}

type inputTransformer struct {
	InputPathsMap map[string]string `json:"InputPathsMap,omitempty"`
	InputTemplate string            `json:"InputTemplate"`
}

// validateInput returns why AWS would refuse the input settings of a target, or "".
func (t Target) validateInput() string {
	set := 0
	for _, used := range []bool{t.Input != "", t.InputPath != "", t.InputTransformer != nil} {
		if used {
			set++
		}
	}
	paths := []string{}
	if t.InputPath != "" {
		paths = append(paths, t.InputPath)
	}
	if t.InputTransformer != nil {
		for _, path := range t.InputTransformer.InputPathsMap {
			paths = append(paths, path)
		}
	}
	for _, path := range paths {
		if !jsonPathSyntax.MatchString(path) {
			return fmt.Sprintf("Invalid or unsupported JSON path %q for target %s.", path, t.TargetID)
		}
	}
	switch {
	case set > 1:
		return "Only one of Input, InputPath, or InputTransformer must be provided for target " + t.TargetID + "."
	case t.Input != "" && !json.Valid([]byte(t.Input)):
		return "JSON syntax error in input for target " + t.TargetID + "."
	case t.InputTransformer != nil && t.InputTransformer.InputTemplate == "":
		return "InputTemplate is required for target " + t.TargetID + "."
	case t.InputTransformer != nil && isTextTemplate(t.InputTransformer.InputTemplate) &&
		strings.ContainsAny(strings.TrimSpace(t.InputTransformer.InputTemplate)[:1], `{["`):
		return "Invalid InputTemplate for target " + t.TargetID + "."
	}
	return ""
}

// payload returns what the target receives for an event that rule matched.
func (t Target) payload(rule Rule, e event, encoded string) (string, error) {
	switch {
	case t.Input != "":
		return t.Input, nil
	case t.InputPath != "":
		value, ok := jsonPath(encoded, t.InputPath)
		if !ok {
			return "", fmt.Errorf("InputPath %q selects nothing in the event", t.InputPath)
		}
		return value, nil
	case t.InputTransformer == nil:
		return encoded, nil
	}
	ingested := eventTime(time.Now())
	metadata := e
	metadata.Detail = nil
	withoutDetail, err := metadata.json()
	if err != nil {
		return "", err
	}
	template := t.InputTransformer.InputTemplate
	return renderTemplate(template, isTextTemplate(template), func(name string) (string, bool) {
		switch name {
		case "aws.events.rule-arn":
			return strconv.Quote(ruleARN(rule.Name, rule.BusName, rule.AccountID)), true
		case "aws.events.rule-name":
			return strconv.Quote(rule.Name), true
		case "aws.events.event.ingestion-time":
			return strconv.Quote(ingested), true
		case "aws.events.event":
			return withoutDetail, true
		case "aws.events.event.json":
			return encoded, true
		}
		path, ok := t.InputTransformer.InputPathsMap[name]
		if !ok {
			return "", false
		}
		return jsonPath(encoded, path)
	}), nil
}

var templateVariable = regexp.MustCompile(`^<([\w.-]+)>`)

// isTextTemplate reports whether a template is plain text, such as the
// "<instance> is in state <status>" of the PutTargets reference, rather than
// one or more JSON values.
func isTextTemplate(template string) bool {
	rendered := renderTemplate(template, false, func(string) (string, bool) { return "null", true })
	decoder := json.NewDecoder(strings.NewReader(rendered))
	for {
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return !errors.Is(err, io.EOF)
		}
	}
}

// renderTemplate replaces the <variables> of a template with the JSON that
// lookup returns. A string loses its quotes inside a JSON string or in plain
// text, where AWS does not escape it, and an object there loses all of them. A
// variable without a value is an empty string.
func renderTemplate(template string, text bool, lookup func(name string) (string, bool)) string {
	var out strings.Builder
	quoted := false
	for i := 0; i < len(template); i++ {
		if variable := templateVariable.FindStringSubmatch(template[i:]); variable != nil {
			value, ok := lookup(variable[1])
			if !ok {
				value = `""`
			}
			if quoted || text {
				var plain string
				if json.Unmarshal([]byte(value), &plain) == nil && value != "null" {
					value = plain
				} else {
					value = strings.ReplaceAll(value, `"`, "")
				}
			}
			out.WriteString(value)
			i += len(variable[0]) - 1
			continue
		}
		out.WriteByte(template[i])
		switch {
		case quoted && template[i] == '\\' && i+1 < len(template):
			i++
			out.WriteByte(template[i])
		case template[i] == '"':
			quoted = !quoted
		}
	}
	return out.String()
}

// The JSON path syntax that EventBridge documents: dot notation, array indices and wildcards.
var (
	jsonPathStep   = regexp.MustCompile(`\.([\w/-]+|\*)|\[(\d+|\*)\]`)
	jsonPathSyntax = regexp.MustCompile(`^\$(` + jsonPathStep.String() + `)*$`)
)

// jsonPath returns the part of document that path selects, as written there. A
// path with a wildcard selects an array of every match.
func jsonPath(document, path string) (string, bool) {
	if !jsonPathSyntax.MatchString(path) { // v1.6.0 stored any InputPath
		return "", false
	}
	nodes, wildcard := []string{document}, false
	for _, step := range jsonPathStep.FindAllStringSubmatch(path, -1) {
		var next []string
		for _, node := range nodes {
			fields, _ := objectFields(json.RawMessage(node))
			var items []json.RawMessage
			_ = json.Unmarshal([]byte(node), &items)
			if step[1] == "*" || step[2] == "*" {
				wildcard = true
				for _, field := range fields {
					next = append(next, string(field.value))
				}
				for _, item := range items {
					next = append(next, string(item))
				}
				continue
			}
			for i := len(fields) - 1; i >= 0; i-- {
				if fields[i].name == step[1] {
					next = append(next, string(fields[i].value))
					break
				}
			}
			if index, err := strconv.Atoi(step[2]); err == nil && index < len(items) {
				next = append(next, string(items[index]))
			}
		}
		nodes = next
	}
	if wildcard {
		return "[" + strings.Join(nodes, ",") + "]", true
	}
	if len(nodes) == 0 {
		return "", false
	}
	return nodes[0], true
}
