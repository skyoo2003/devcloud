// SPDX-License-Identifier: Apache-2.0

package sfn

import (
	"encoding/json"
	"fmt"
	"slices"
)

// definitionError is one problem in an Amazon States Language definition.
type definitionError struct {
	code, message, location string
}

func (e *definitionError) Error() string {
	msg := fmt.Sprintf("Invalid State Machine Definition: '%s: %s", e.code, e.message)
	if e.location != "" {
		msg += " at " + e.location
	}
	return msg + "'"
}

func schemaError(location, format string, args ...any) *definitionError {
	return &definitionError{"SCHEMA_VALIDATION_FAILED", fmt.Sprintf(format, args...), location}
}

// checkDefinition returns the first problem it finds, or nil. It checks the
// structure and the transitions (https://states-language.net/spec.html), which
// JSONPath and JSONata share, and not the fields of each state type.
func checkDefinition(definition string) *definitionError {
	var machine any
	if err := json.Unmarshal([]byte(definition), &machine); err != nil {
		return &definitionError{"INVALID_JSON_DESCRIPTION", err.Error(), ""}
	}
	return checkMachine(machine, "")
}

// checkMachine checks one StartAt and States scope: the whole definition, a
// Parallel branch or a Map processor. A transition cannot leave its scope.
func checkMachine(v any, location string) *definitionError {
	// Maps, not structs: field names are case-sensitive in the States Language.
	machine, ok := v.(map[string]any)
	if !ok {
		return schemaError(location, "a state machine must be a JSON object")
	}
	states, _ := machine["States"].(map[string]any)
	if len(states) == 0 {
		return schemaError(location+"/States", "States must be an object with at least one state")
	}
	if err := checkTarget(states, machine, "StartAt", location); err != nil {
		return err
	}
	names := make([]string, 0, len(states))
	for name := range states {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if err := checkState(states, states[name], location+"/States/"+name); err != nil {
			return err
		}
	}
	return nil
}

func checkState(states map[string]any, v any, location string) *definitionError {
	state, ok := v.(map[string]any)
	if !ok {
		return schemaError(location, "a state must be a JSON object")
	}

	if end, ok := state["End"]; ok {
		if _, isBool := end.(bool); !isBool {
			return schemaError(location+"/End", "End must be a boolean")
		}
	}
	_, hasNext := state["Next"]
	if hasNext {
		if err := checkTarget(states, state, "Next", location); err != nil {
			return err
		}
	}

	stateType, _ := state["Type"].(string)
	switch stateType {
	case "Succeed", "Fail":
		return nil
	case "Choice":
		return checkChoice(states, state, location)
	case "Task", "Pass", "Wait", "Parallel", "Map":
	default:
		return schemaError(location+"/Type", "Type must be Task, Pass, Choice, Wait, Succeed, Fail, Parallel or Map")
	}

	if !hasNext && state["End"] != true {
		return schemaError(location, `a %s state needs Next or "End": true`, stateType)
	}
	if catch, ok := state["Catch"]; ok {
		if err := checkTransitions(states, catch, location+"/Catch"); err != nil {
			return err
		}
	}

	switch stateType {
	case "Parallel":
		branches, ok := state["Branches"].([]any)
		if !ok {
			return schemaError(location+"/Branches", "Branches must be an array")
		}
		for i, branch := range branches {
			if err := checkMachine(branch, fmt.Sprintf("%s/Branches[%d]", location, i)); err != nil {
				return err
			}
		}
	case "Map":
		field := "ItemProcessor"
		if _, ok := state["Iterator"]; ok {
			field = "Iterator" // the deprecated name, still accepted
		}
		return checkMachine(state[field], location+"/"+field)
	}
	return nil
}

func checkChoice(states, state map[string]any, location string) *definitionError {
	if state["End"] == true {
		return schemaError(location+"/End", "a Choice state cannot be an end state")
	}
	if choices, _ := state["Choices"].([]any); len(choices) == 0 {
		return schemaError(location+"/Choices", "Choices must be an array with at least one rule")
	}
	if err := checkTransitions(states, state["Choices"], location+"/Choices"); err != nil {
		return err
	}
	if _, ok := state["Default"]; ok {
		return checkTarget(states, state, "Default", location)
	}
	return nil
}

// checkTransitions checks a Choices or Catch array, where every entry has a Next.
func checkTransitions(states map[string]any, v any, location string) *definitionError {
	rules, ok := v.([]any)
	if !ok {
		return schemaError(location, "must be an array")
	}
	for i, r := range rules {
		at := fmt.Sprintf("%s[%d]", location, i)
		rule, ok := r.(map[string]any)
		if !ok {
			return schemaError(at, "must be a JSON object")
		}
		if err := checkTarget(states, rule, "Next", at); err != nil {
			return err
		}
	}
	return nil
}

func checkTarget(states, from map[string]any, field, location string) *definitionError {
	target, ok := from[field].(string)
	if !ok {
		return schemaError(location+"/"+field, "%s must be the name of a state", field)
	}
	if _, ok := states[target]; !ok {
		return &definitionError{"MISSING_TRANSITION_TARGET",
			fmt.Sprintf("Missing '%s' target: %s", field, target), location + "/" + field}
	}
	return nil
}
