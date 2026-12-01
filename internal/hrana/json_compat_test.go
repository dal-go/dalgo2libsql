package hrana

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

type protocolFixtureTransport func(*http.Request) (*http.Response, error)

func (f protocolFixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

// Every request stays in memory; no libSQL endpoint or listener is used.
func protocolFixtureClient(t *testing.T, body io.Reader, inspect func([]byte)) *Client {
	t.Helper()
	client, err := New(Config{
		Endpoint: mustParse(t, "https://fixture.invalid"),
		HTTPClient: &http.Client{Transport: protocolFixtureTransport(func(r *http.Request) (*http.Response, error) {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read request: %v", err)
			}
			if inspect != nil {
				inspect(raw)
			}
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(body)}, nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestExecuteRequestLegacyBytes(t *testing.T) {
	const statement = "select '<>&\u2028\u2029雪'"
	statementJSON, err := json.Marshal(statement)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []any
		wire string
	}{
		{"nil args", nil, `[]`},
		{"empty args", []any{}, `[]`},
		{"null", []any{nil}, `[{"type":"null"}]`},
		{"bools", []any{false, true}, `[{"type":"integer","value":"0"},{"type":"integer","value":"1"}]`},
		{"integers", []any{int(0), int64(math.MinInt64), int64(math.MaxInt64)}, `[{"type":"integer","value":"0"},{"type":"integer","value":"-9223372036854775808"},{"type":"integer","value":"9223372036854775807"}]`},
		{"zero floats", []any{float64(0), math.Copysign(0, -1)}, `[{"type":"float","value":0},{"type":"float","value":-0}]`},
		{"empty text", []any{""}, `[{"type":"text","value":""}]`},
		{"special text", []any{"<>&\u2028\u2029雪\xff"}, `[{"type":"text","value":"\u003c\u003e\u0026\u2028\u2029雪�"}]`},
		{"empty blobs", []any{[]byte(nil), []byte{}}, `[{"type":"blob","base64":""},{"type":"blob","base64":""}]`},
		{"blob", []any{[]byte{0, 255}}, `[{"type":"blob","base64":"AP8="}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := `{"baton":null,"requests":[{"type":"execute","stmt":{"sql":` + string(statementJSON) + `,"args":` + tc.wire + `,"want_rows":true}},{"type":"close"}]}`
			called := false
			client := protocolFixtureClient(t, strings.NewReader(string(pipelineOK(stmtResult(nil)))), func(raw []byte) {
				called = true
				if string(raw) != want {
					t.Fatalf("request bytes = %s; want %s", raw, want)
				}
			})
			if _, err := client.Execute(context.Background(), statement, tc.args); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("transport was not called")
			}
		})
	}
}

func TestExecuteResponseLegacyCells(t *testing.T) {
	for _, tc := range []struct {
		name string
		cell string
		want Value
		err  string
	}{
		{"null", `{"type":"null"}`, Value{Kind: Null}, ""},
		{"null value present", `{"type":"null","value":null}`, Value{}, "a null cell carries a value"},
		{"empty text", `{"type":"text","value":""}`, Value{Kind: Text}, ""},
		{"case folding", `{"TYPE":"text","VALUE":"雪"}`, Value{Kind: Text, Text: "雪"}, ""},
		{"duplicates", `{"type":"integer","type":"text","value":"first","value":"last"}`, Value{Kind: Text, Text: "last"}, ""},
		{"invalid UTF8", "{\"type\":\"text\",\"value\":\"\xff\"}", Value{Kind: Text, Text: "\ufffd"}, ""},
		{"unpaired surrogate", `{"type":"text","value":"\ud800"}`, Value{Kind: Text, Text: "\ufffd"}, ""},
		{"empty blob", `{"type":"blob","base64":""}`, Value{Kind: Blob, Blob: []byte{}}, ""},
		{"raw base64", `{"type":"blob","base64":"AP8"}`, Value{Kind: Blob, Blob: []byte{0, 255}}, ""},
		{"null blob", `{"type":"blob","base64":null}`, Value{}, "a blob cell must be a JSON string"},
		{"cross field", `{"type":"blob","base64":"","value":null}`, Value{}, "a blob cell must carry only a base64 field"},
		{"min int", `{"type":"integer","value":"-9223372036854775808"}`, Value{Kind: Integer, Int: math.MinInt64}, ""},
		{"max int", `{"type":"integer","value":"9223372036854775807"}`, Value{Kind: Integer, Int: math.MaxInt64}, ""},
		{"int overflow", `{"type":"integer","value":"9223372036854775808"}`, Value{}, "an integer cell is malformed or out of range"},
		{"numeric integer", `{"type":"integer","value":0}`, Value{}, "an integer cell must be a JSON string"},
		{"negative zero", `{"type":"float","value":-0}`, Value{Kind: Float, Float: math.Copysign(0, -1)}, ""},
		{"float overflow", `{"type":"float","value":1e1000}`, Value{}, "a float cell must be a finite JSON number"},
		{"null float", `{"type":"float","value":null}`, Value{}, "a float cell must be a JSON number"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"baton":null,"results":[{"type":"ok","response":{"type":"execute","result":{"cols":[{"name":"x","decltype":null}],"rows":[[` + tc.cell + `]],"affected_row_count":0,"last_insert_rowid":null,"rows_read":0,"rows_written":0,"query_duration_ms":0}}},{"type":"ok","response":{"type":"close"}}]}`
			got, err := protocolFixtureClient(t, strings.NewReader(body), nil).Execute(context.Background(), "select x", nil)
			if tc.err != "" {
				wantErr := &Error{Op: "decode", Detail: tc.err}
				if got != nil || !reflect.DeepEqual(err, wantErr) {
					t.Fatalf("result/error = %#v/%#v; want nil/%#v", got, err, wantErr)
				}
				return
			}
			want := &Result{Columns: []Column{{Name: "x"}}, Rows: [][]Value{{tc.want}}}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("result/error = %#v/%v; want %#v", got, err, want)
			}
			if tc.name == "negative zero" && !math.Signbit(got.Rows[0][0].Float) {
				t.Fatal("negative zero lost its sign")
			}
		})
	}
}

type protocolReadFailure struct{}

func (protocolReadFailure) Read([]byte) (int, error) {
	return 0, errors.New("private response failure")
}

func TestExecuteResponseLegacyFraming(t *testing.T) {
	body := string(pipelineOK(stmtResult(nil)))
	invalid := &Error{Op: "decode", Detail: "the response is not valid JSON"}
	for i := 0; i < len(body); i++ {
		got, err := protocolFixtureClient(t, strings.NewReader(body[:i]), nil).Execute(context.Background(), "select 1", nil)
		if got != nil || !reflect.DeepEqual(err, invalid) {
			t.Fatalf("prefix %d: result/error = %#v/%#v", i, got, err)
		}
	}
	for _, suffix := range []string{"{}", "null", ",", "x"} {
		if _, err := protocolFixtureClient(t, strings.NewReader(body+suffix), nil).Execute(context.Background(), "select 1", nil); !reflect.DeepEqual(err, invalid) {
			t.Fatalf("suffix %q: %#v", suffix, err)
		}
	}
	if _, err := protocolFixtureClient(t, strings.NewReader(body+" \n\t"), nil).Execute(context.Background(), "select 1", nil); err != nil {
		t.Fatal(err)
	}
	_, err := protocolFixtureClient(t, io.MultiReader(strings.NewReader(body), protocolReadFailure{}), nil).Execute(context.Background(), "select 1", nil)
	if want := (&Error{Op: "transport", Detail: "the response body could not be read"}); !reflect.DeepEqual(err, want) {
		t.Fatalf("body read error = %v; want %v", err, want)
	}
}

func TestExecuteResponseLegacyMetadataNumbers(t *testing.T) {
	base := string(pipelineOK(stmtResult(nil)))
	for _, tc := range []struct{ field, raw, detail string }{
		{"affected_row_count", "9223372036854775808", "affected_row_count is out of range"},
		{"rows_read", "18446744073709551616", "rows_read must be a non-negative JSON integer"},
		{"rows_written", "0.0", "rows_written must be a non-negative JSON integer"},
		{"rows_read", "0e0", "rows_read must be a non-negative JSON integer"},
		{"affected_row_count", "null", "affected_row_count must be a non-negative JSON integer"},
		{"query_duration_ms", "1e1000", "query_duration_ms must be a finite JSON number"},
	} {
		t.Run(tc.field+tc.raw, func(t *testing.T) {
			body := strings.Replace(base, fmt.Sprintf(`"%s":0`, tc.field), fmt.Sprintf(`"%s":%s`, tc.field, tc.raw), 1)
			_, err := protocolFixtureClient(t, strings.NewReader(body), nil).Execute(context.Background(), "select 1", nil)
			if want := (&Error{Op: "decode", Detail: tc.detail}); !reflect.DeepEqual(err, want) {
				t.Fatalf("error = %#v; want %#v", err, want)
			}
		})
	}
}
