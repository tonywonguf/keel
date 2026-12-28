package kvclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPClient(t *testing.T) {
	var got []string
	var bodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"id":2,"leader":1,"term":4,"commit":9,"applied":8,"members":[{"id":1,"peer_url":"http://a:2380"},{"id":2,"peer_url":"http://b:2380"}]}`))
		case "/members/add", "/members/promote", "/members/remove", "/leader/transfer":
			var m map[string]any
			if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			bodies = append(bodies, m)
			if r.URL.Path == "/leader/transfer" && m["to"].(float64) == 9 {
				http.Error(w, "no such member", http.StatusConflict)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := NewHTTPClient(2 * time.Second)
	ctx := context.Background()

	st, err := c.Status(ctx, srv.URL+"/")
	if err != nil {
		t.Fatal(err)
	}
	if st.ID != 2 || st.Leader != 1 || st.Term != 4 || st.Commit != 9 || st.Applied != 8 || len(st.Members) != 2 || st.Members[1].PeerURL != "http://b:2380" {
		t.Fatalf("bad status %+v", st)
	}
	if err := c.AddLearner(ctx, srv.URL, "http://d:2380"); err != nil {
		t.Fatal(err)
	}
	if err := c.Promote(ctx, srv.URL, 4); err != nil {
		t.Fatal(err)
	}
	if err := c.RemoveMember(ctx, srv.URL, 4); err != nil {
		t.Fatal(err)
	}
	if err := c.TransferLeader(ctx, srv.URL, 2); err != nil {
		t.Fatal(err)
	}
	if err := c.TransferLeader(ctx, srv.URL, 9); err == nil {
		t.Fatal("want error for HTTP 409")
	}
	want := []string{"GET /status", "POST /members/add", "POST /members/promote", "POST /members/remove", "POST /leader/transfer", "POST /leader/transfer"}
	if len(got) != len(want) {
		t.Fatalf("calls %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("call %d = %q, want %q", i, got[i], want[i])
		}
	}
	if bodies[0]["id"] != nil || bodies[0]["learner"] != true || bodies[0]["peer_url"] != "http://d:2380" {
		t.Fatalf("add body %v", bodies[0])
	}
	if bodies[1]["id"].(float64) != 4 {
		t.Fatalf("promote body %v", bodies[1])
	}
	if bodies[2]["id"].(float64) != 4 {
		t.Fatalf("remove body %v", bodies[2])
	}
	if bodies[3]["to"].(float64) != 2 {
		t.Fatalf("transfer body %v", bodies[3])
	}
}

func TestHTTPClientErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" && r.URL.Query().Get("x") == "" {
			_, _ = w.Write([]byte(`not json`))
			return
		}
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer srv.Close()
	c := NewHTTPClient(time.Second)
	if _, err := c.Status(context.Background(), srv.URL); err == nil {
		t.Fatal("want decode error")
	}
	if err := c.AddLearner(context.Background(), srv.URL, "u"); err == nil {
		t.Fatal("want HTTP 500 error")
	}
	srv.Close()
	if _, err := c.Status(context.Background(), srv.URL); err == nil {
		t.Fatal("want connection error")
	}
}

// TestHTTPClientSuccessRange checks that every 2xx answer is a success and
// that codes outside the range are errors.
func TestHTTPClientSuccessRange(t *testing.T) {
	code := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
	}))
	defer srv.Close()
	c := NewHTTPClient(time.Second)
	for _, tc := range []struct {
		code int
		ok   bool
	}{{200, true}, {202, true}, {299, true}, {300, false}, {404, false}} {
		code = tc.code
		err := c.TransferLeader(context.Background(), srv.URL, 2)
		if (err == nil) != tc.ok {
			t.Errorf("HTTP %d: err = %v, want ok=%v", tc.code, err, tc.ok)
		}
	}
}
