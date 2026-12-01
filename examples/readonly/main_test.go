package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"
)

type formattedRecord struct {
	Empty string          `json:"empty,omitempty"`
	Text  string          `json:"text"`
	Raw   json.RawMessage `json:"raw"`
}

type customRecord struct{ err error }

func (c customRecord) MarshalJSON() ([]byte, error) {
	return []byte(` { "z": "<>&", "a": -0 } `), c.err
}

func TestFormatRecordDataLegacyBytesAndErrors(t *testing.T) {
	customErr := errors.New("custom fixture error")
	for _, value := range []any{
		nil, map[string]any(nil), map[string]any{}, []any(nil), []any{},
		map[string]any{"z": int64(math.MaxInt64), "a": []byte{}, "nil": []byte(nil), "float": math.Copysign(0, -1)},
		formattedRecord{Text: "<>&\u2028\u2029雪\xff", Raw: json.RawMessage(` { "b": 1e2, "a": null } `)},
		customRecord{}, customRecord{err: customErr},
		json.RawMessage(`{"broken":`), math.Inf(1), make(chan int),
	} {
		want, wantErr := json.MarshalIndent(value, "", "  ")
		got, gotErr := formatRecordData(value)
		if !bytes.Equal(got, want) || reflect.TypeOf(gotErr) != reflect.TypeOf(wantErr) || errorText(gotErr) != errorText(wantErr) {
			t.Errorf("%T: bytes/error = %q/%T %v; want %q/%T %v", value, got, gotErr, gotErr, want, wantErr, wantErr)
		}
		if errors.Is(gotErr, customErr) != errors.Is(wantErr, customErr) {
			t.Errorf("%T: custom error identity changed", value)
		}
		if len(got) > 0 && got[len(got)-1] == '\n' {
			t.Errorf("%T: formatter added a newline before the unchanged Println", value)
		}
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
