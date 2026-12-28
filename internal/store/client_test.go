package store

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStatusErrorNotApplied(t *testing.T) {
	yes, no := true, false
	for _, c := range []struct {
		applied *bool
		want    bool
	}{{nil, false}, {&yes, false}, {&no, true}} {
		e := &StatusError{Code: 503, Body: ErrorResp{Applied: c.applied}}
		if got := e.NotApplied(); got != c.want {
			t.Errorf("applied=%v: NotApplied = %v, want %v", c.applied, got, c.want)
		}
	}
}

// TestClientContentType checks that a request with a body says it is JSON
// and that a request with no body has no Content-Type and no body.
func TestClientContentType(t *testing.T) {
	type seen struct {
		method, ctype string
		body          int
	}
	var got []seen
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = append(got, seen{r.Method, r.Header.Get("Content-Type"), len(b)})
		_, _ = w.Write([]byte(`{"key":"k","value":"v"}`))
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	if err := c.Put(context.Background(), "k", "v"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("requests = %+v", got)
	}
	if got[0].method != "PUT" || got[0].ctype != "application/json" || got[0].body == 0 {
		t.Errorf("put request = %+v", got[0])
	}
	if got[1].method != "GET" || got[1].ctype != "" || got[1].body != 0 {
		t.Errorf("get request = %+v", got[1])
	}
}

// TestClientErrorBody checks how the client fills StatusError: the JSON
// error of the server when there is one, else the raw body text.
func TestClientErrorBody(t *testing.T) {
	body := ""
	code := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	for _, tc := range []struct {
		code      int
		body      string
		wantErr   string
		wantApply *bool
	}{
		{503, `{"error":"dropped","applied":false}`, "dropped", new(bool)},
		{504, `{"error":"timeout"}`, "timeout", nil},
		{502, "  bad gateway  \n", "bad gateway", nil},
	} {
		code, body = tc.code, tc.body
		err := c.Put(context.Background(), "k", "v")
		var se *StatusError
		if !errors.As(err, &se) {
			t.Fatalf("HTTP %d: err = %v, want StatusError", tc.code, err)
		}
		if se.Code != tc.code || se.Body.Error != tc.wantErr || (se.Body.Applied == nil) != (tc.wantApply == nil) {
			t.Errorf("HTTP %d: got %+v", tc.code, se)
		}
	}
	// A 409 is a valid answer of cas and fills the result.
	code, body = 409, `{"ok":false,"value":"cur"}`
	ok, cur, err := c.CAS(context.Background(), "k", "a", "b")
	if err != nil || ok || cur != "cur" {
		t.Fatalf("cas 409 = %v %q %v", ok, cur, err)
	}
	// A 409 is not a valid answer of put.
	if err := c.Put(context.Background(), "k", "v"); err == nil {
		t.Fatal("put accepted HTTP 409")
	}
	// A 200 with a body that is not JSON is an error when a result is expected.
	code, body = 200, "not json"
	if _, err := c.Get(context.Background(), "k"); err == nil {
		t.Fatal("get accepted a body that is not JSON")
	}
}
