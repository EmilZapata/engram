// Package syncdata defines semantic validation for data crossing sync JSON boundaries.
package syncdata

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
)

var ErrNUL = errors.New("sync data contains Unicode code point U+0000")

// Validate rejects U+0000 in any string reachable from value.
func Validate(value any) error {
	if containsNUL(reflect.ValueOf(value), make(map[visit]bool)) {
		return ErrNUL
	}
	return nil
}

// ValidateJSON rejects U+0000 in the semantic string values of a JSON document.
func ValidateJSON(payload []byte) error {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return fmt.Errorf("decode sync JSON: %w", err)
	}
	return Validate(value)
}

// ValidateMutationPayload also validates the inner document used by legacy
// double-encoded mutation payloads.
func ValidateMutationPayload(payload []byte) error {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return fmt.Errorf("decode sync mutation JSON: %w", err)
	}
	if err := Validate(value); err != nil {
		return err
	}
	if encoded, ok := value.(string); ok && json.Valid([]byte(encoded)) {
		return ValidateJSON([]byte(encoded))
	}
	return nil
}

// NULFieldsInMutationPayload returns top-level JSON fields containing U+0000.
// Legacy double-encoded payloads are decoded before inspection.
func NULFieldsInMutationPayload(payload []byte) ([]string, error) {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return nil, fmt.Errorf("decode sync mutation JSON: %w", err)
	}
	if encoded, ok := value.(string); ok && json.Valid([]byte(encoded)) {
		if err := json.Unmarshal([]byte(encoded), &value); err != nil {
			return nil, fmt.Errorf("decode nested sync mutation JSON: %w", err)
		}
	}
	fields := make([]string, 0)
	if object, ok := value.(map[string]any); ok {
		for name, fieldValue := range object {
			if strings.ContainsRune(name, '\x00') {
				fields = append(fields, "$key")
			}
			if containsSemanticNULKey(fieldValue) {
				fields = append(fields, name+".<key>")
			}
			if containsSemanticNUL(fieldValue) {
				fields = append(fields, name)
			}
		}
	} else if containsSemanticNUL(value) {
		fields = append(fields, "$")
	}
	sort.Strings(fields)
	unique := fields[:0]
	for _, field := range fields {
		if len(unique) == 0 || unique[len(unique)-1] != field {
			unique = append(unique, field)
		}
	}
	return unique, nil
}

// ReplaceNULInMutationPayload replaces semantic U+0000 values with U+FFFD while
// preserving whether a legacy mutation payload was double encoded.
func ReplaceNULInMutationPayload(payload []byte) ([]byte, int, error) {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return nil, 0, fmt.Errorf("decode sync mutation JSON: %w", err)
	}
	if encoded, ok := value.(string); ok && json.Valid([]byte(encoded)) {
		var inner any
		if err := json.Unmarshal([]byte(encoded), &inner); err != nil {
			return nil, 0, fmt.Errorf("decode nested sync mutation JSON: %w", err)
		}
		count := replaceNUL(&inner)
		if count == 0 {
			return append([]byte(nil), payload...), 0, nil
		}
		innerJSON, err := json.Marshal(inner)
		if err != nil {
			return nil, 0, fmt.Errorf("encode nested sync mutation JSON: %w", err)
		}
		outerJSON, err := json.Marshal(string(innerJSON))
		if err != nil {
			return nil, 0, fmt.Errorf("encode sync mutation JSON: %w", err)
		}
		return outerJSON, count, nil
	}
	count := replaceNUL(&value)
	if count == 0 {
		return append([]byte(nil), payload...), 0, nil
	}
	repaired, err := json.Marshal(value)
	if err != nil {
		return nil, 0, fmt.Errorf("encode sync mutation JSON: %w", err)
	}
	return repaired, count, nil
}

type visit struct {
	typ reflect.Type
	ptr uintptr
}

func containsNUL(value reflect.Value, seen map[visit]bool) bool {
	if !value.IsValid() {
		return false
	}
	if value.Kind() == reflect.Interface {
		return containsNUL(value.Elem(), seen)
	}
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return false
		}
		key := visit{typ: value.Type(), ptr: value.Pointer()}
		if seen[key] {
			return false
		}
		seen[key] = true
		return containsNUL(value.Elem(), seen)
	}
	switch value.Kind() {
	case reflect.String:
		return strings.ContainsRune(value.String(), '\x00')
	case reflect.Struct:
		for i := 0; i < value.NumField(); i++ {
			if containsNUL(value.Field(i), seen) {
				return true
			}
		}
	case reflect.Map:
		iter := value.MapRange()
		for iter.Next() {
			if containsNUL(iter.Key(), seen) || containsNUL(iter.Value(), seen) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < value.Len(); i++ {
			if containsNUL(value.Index(i), seen) {
				return true
			}
		}
	}
	return false
}

func replaceNUL(value *any) int {
	switch typed := (*value).(type) {
	case string:
		count := strings.Count(typed, "\x00")
		if count > 0 {
			*value = strings.ReplaceAll(typed, "\x00", "\uFFFD")
		}
		return count
	case []any:
		count := 0
		for i := range typed {
			count += replaceNUL(&typed[i])
		}
		return count
	case map[string]any:
		count := 0
		for key, item := range typed {
			count += replaceNUL(&item)
			typed[key] = item
		}
		return count
	default:
		return 0
	}
}

func containsSemanticNUL(value any) bool {
	switch typed := value.(type) {
	case string:
		return strings.ContainsRune(typed, '\x00')
	case []any:
		for _, item := range typed {
			if containsSemanticNUL(item) {
				return true
			}
		}
	case map[string]any:
		for _, item := range typed {
			if containsSemanticNUL(item) {
				return true
			}
		}
	}
	return false
}

func containsSemanticNULKey(value any) bool {
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			if containsSemanticNULKey(item) {
				return true
			}
		}
	case map[string]any:
		for key, item := range typed {
			if strings.ContainsRune(key, '\x00') || containsSemanticNULKey(item) {
				return true
			}
		}
	}
	return false
}
