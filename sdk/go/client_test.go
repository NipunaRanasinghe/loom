package loom

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// recorded is one request the fake server received.
type recorded struct {
	method string
	path   string
	header http.Header
	body   map[string]any
}

// fakeServer answers every request with status and body, and records the request.
func fakeServer(t *testing.T, status int, body string, headers map[string]string) (*httptest.Server, *recorded) {
	t.Helper()
	rec := &recorded{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rec.method, rec.path, rec.header = r.Method, r.URL.Path, r.Header.Clone()
		if err := json.Unmarshal(raw, &rec.body); err != nil {
			t.Errorf("request body is not a JSON object: %s", raw)
		}
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

func newClient(srv *httptest.Server) *Client {
	return New(Config{BaseURL: srv.URL, APIKey: "tok", Org: "acme", Namespace: "support", Agent: "assistant"})
}

func assertBody(t *testing.T, rec *recorded, want map[string]any) {
	t.Helper()
	if !reflect.DeepEqual(rec.body, want) {
		t.Errorf("request body\n got: %v\nwant: %v", rec.body, want)
	}
}

func TestSetSendsTheIdentityKeyAndValue(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"memory_id":"m-1","version":1763500000123456789,"content_sha256":"abc","status":"active","noop":false}`, nil)

	out, err := newClient(srv).Set(context.Background(), "deploy_window", "Deploys run Tue and Thu only.",
		&SetOptions{Tags: []string{"ops"}})
	if err != nil {
		t.Fatal(err)
	}

	if rec.method != http.MethodPost || rec.path != "/v1/memory.set" {
		t.Errorf("request line: %s %s", rec.method, rec.path)
	}
	for name, want := range map[string]string{
		"Authorization": "Bearer tok",
		"Content-Type":  "application/json",
		"Accept":        "application/json",
		"User-Agent":    "loom-go/" + Version,
		"X-Loom-SDK":    "loom-go/" + Version,
	} {
		if got := rec.header.Get(name); got != want {
			t.Errorf("header %s = %q, want %q", name, got, want)
		}
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "support", "agent": "assistant",
		"memory_key": "deploy_window", "value": "Deploys run Tue and Thu only.",
		"tags": []any{"ops"},
	})
	want := SetResult{MemoryID: "m-1", Version: 1763500000123456789, ContentSHA256: "abc", Status: "active"}
	if *out != want {
		t.Errorf("result = %+v, want %+v", *out, want)
	}
}

func TestSetSendsAStructuredValueAsJSON(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"memory_id":"m-2","version":2}`, nil)

	value := map[string]any{"days": []string{"Tue", "Thu"}}
	if _, err := newClient(srv).Set(context.Background(), "deploy_window", value, &SetOptions{MemoryType: "procedural"}); err != nil {
		t.Fatal(err)
	}

	if got := rec.body["value"]; !reflect.DeepEqual(got, map[string]any{"days": []any{"Tue", "Thu"}}) {
		t.Errorf("value = %v", got)
	}
	if got := rec.body["memory_type"]; got != "procedural" {
		t.Errorf("memory_type = %v", got)
	}
}

func TestGetReturnsTheStoredValue(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"found":true,"memory_id":"m-1","value":{"days":["Tue","Thu"]},"memory_type":"semantic","version":7,"tags":["ops"]}`, nil)

	m, err := newClient(srv).Get(context.Background(), "deploy_window")
	if err != nil {
		t.Fatal(err)
	}

	if rec.path != "/v1/memory.get" {
		t.Errorf("path = %s", rec.path)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "namespace": "support", "agent": "assistant", "memory_key": "deploy_window"})
	if !m.Found || m.MemoryID != "m-1" || m.Version != 7 || m.MemoryType != "semantic" || !reflect.DeepEqual(m.Tags, []string{"ops"}) {
		t.Errorf("memory = %+v", m)
	}
	var value struct{ Days []string }
	if err := json.Unmarshal(m.Value, &value); err != nil || !reflect.DeepEqual(value.Days, []string{"Tue", "Thu"}) {
		t.Errorf("value = %s (%v)", m.Value, err)
	}
}

func TestGetOfAMissingKeyIsNotAnError(t *testing.T) {
	srv, _ := fakeServer(t, 200, `{"found":false,"memory_id":"","value":null,"memory_type":null,"version":null}`, nil)

	m, err := newClient(srv).Get(context.Background(), "nothing_here")
	if err != nil {
		t.Fatal(err)
	}
	if m.Found || m.Version != 0 || m.MemoryType != "" {
		t.Errorf("memory = %+v", m)
	}
}

func TestSearchSendsTheQueryAndReturnsTheHits(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"results":[
		{"memory_key":"deploy_window","memory_type":"semantic","content_excerpt":"Deploys run Tue and Thu only.","distance":0.1,"similarity":0.9,"version":7},
		{"memory_key":"freeze","memory_type":"semantic","content_excerpt":"No deploys in December.","distance":0.4,"similarity":0.6}
	]}`, nil)

	out, err := newClient(srv).Search(context.Background(), "when can I deploy?", &SearchOptions{TopK: 2, Tags: []string{"ops"}})
	if err != nil {
		t.Fatal(err)
	}

	if rec.path != "/v1/memory.search" {
		t.Errorf("path = %s", rec.path)
	}
	// Every agent's rows, as the server's default reads them, not the bound agent's.
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "support", "agent": "*",
		"query": "when can I deploy?", "top_k": float64(2), "tags": []any{"ops"},
	})
	want := []SearchHit{
		{MemoryKey: "deploy_window", MemoryType: "semantic", ContentExcerpt: "Deploys run Tue and Thu only.", Similarity: 0.9, Version: 7},
		{MemoryKey: "freeze", MemoryType: "semantic", ContentExcerpt: "No deploys in December.", Similarity: 0.6},
	}
	if !reflect.DeepEqual(out.Results, want) {
		t.Errorf("results\n got: %+v\nwant: %+v", out.Results, want)
	}
	if out.Degraded != nil {
		t.Errorf("degraded = %v, want nil for an answer without the key", out.Degraded)
	}
}

func TestSearchHitCarriesADecisionsOriginConfirmationAndCheckFlags(t *testing.T) {
	srv, _ := fakeServer(t, 200, `{"results":[
		{"memory_key":"d1","memory_type":"decision","content_excerpt":"Ship on Tuesday.","similarity":0.8,"version":1,
		 "origin":"meeting","confirmation":{"state":"unconfirmed","by":[]},
		 "check_flags":[{"category":"number","text":"Tuesday","field":"outcome","char_start":8,"char_end":15}]},
		{"memory_key":"f1","memory_type":"semantic","content_excerpt":"Deploys run Tue.","similarity":0.6},
		{"memory_key":"d2","memory_type":"decision","content_excerpt":"Use Postgres.","similarity":0.5,"version":1,
		 "origin":"recorded","confirmation":{"state":"confirmed","by":[]},"check_flags":[]}
	]}`, nil)

	out, err := newClient(srv).Search(context.Background(), "when do we ship?", nil)
	if err != nil {
		t.Fatal(err)
	}
	d := out.Results[0]
	byHit := map[SearchHit]string{d: "decision"}
	if byHit[out.Results[0]] != "decision" {
		t.Fatal("a copy of the hit could not retrieve its map entry")
	}
	if d.Origin != "meeting" || d.Confirmation == nil || d.Confirmation.State == nil || *d.Confirmation.State != "unconfirmed" {
		t.Errorf("decision hit = %+v, want an unconfirmed meeting decision", d)
	}
	if d.CheckFlags == nil || len(*d.CheckFlags) != 1 || (*d.CheckFlags)[0].Text != "Tuesday" {
		t.Errorf("check flags = %+v", d.CheckFlags)
	}
	f := out.Results[1]
	if f.Origin != "" || f.Confirmation != nil || f.CheckFlags != nil {
		t.Errorf("a row that is no decision carries no trust fields: %+v", f)
	}
	r := out.Results[2]
	if r.CheckFlags == nil || len(*r.CheckFlags) != 0 {
		t.Errorf("a decision not from a meeting has an empty list of check flags: %+v", r.CheckFlags)
	}
}

func TestSearchReturnsTheDegradedNotes(t *testing.T) {
	srv, _ := fakeServer(t, 200, `{"results":[],"degraded":["memory.search: read_your_writes_unchecked (Timeout)"]}`, nil)

	out, err := newClient(srv).Search(context.Background(), "deploys", nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"memory.search: read_your_writes_unchecked (Timeout)"}
	if !reflect.DeepEqual(out.Degraded, want) {
		t.Errorf("degraded\n got: %v\nwant: %v", out.Degraded, want)
	}
	if len(out.Results) != 0 {
		t.Errorf("results = %+v, want none", out.Results)
	}
}

func TestSearchWithoutOptionsReadsEveryAgent(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"results":[]}`, nil)

	if _, err := New(Config{BaseURL: srv.URL, Org: "acme", Namespace: "support"}).Search(context.Background(), "deploys", nil); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "namespace": "support", "agent": "*", "query": "deploys"})
}

func TestSearchReadsTheAgentTheCallNames(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"results":[]}`, nil)

	if _, err := newClient(srv).Search(context.Background(), "deploys", &SearchOptions{Agent: "reviewer"}); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "namespace": "support", "agent": "reviewer", "query": "deploys"})
}

func TestDeleteTombstonesTheKey(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"tombstoned":true,"version":8,"found":true,"dependents_tombstoned":0,"dependents_downgraded":0}`, nil)

	out, err := newClient(srv).Delete(context.Background(), "deploy_window")
	if err != nil {
		t.Fatal(err)
	}

	if rec.path != "/v1/memory.delete" {
		t.Errorf("path = %s", rec.path)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "namespace": "support", "agent": "assistant", "memory_key": "deploy_window"})
	if *out != (DeleteResult{Found: true, Tombstoned: true, Version: 8}) {
		t.Errorf("result = %+v", *out)
	}
}

func TestConfigFallsBackToTheEnvironment(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"found":false}`, nil)
	t.Setenv("LOOM_BASE_URL", srv.URL+"/")
	t.Setenv("LOOM_API_KEY", " env-tok ")

	if _, err := New(Config{Org: "acme"}).Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	if got := rec.header.Get("Authorization"); got != "Bearer env-tok" {
		t.Errorf("Authorization = %q", got)
	}
	if rec.path != "/v1/memory.get" {
		t.Errorf("path = %s", rec.path)
	}
}

func TestABlankKeySendsNoAuthorization(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"found":false}`, nil)
	t.Setenv("LOOM_API_KEY", "   ")

	if _, err := New(Config{BaseURL: srv.URL}).Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	if _, sent := rec.header["Authorization"]; sent {
		t.Errorf("Authorization sent: %q", rec.header.Get("Authorization"))
	}
}

func TestTheDefaultServerIsLocal(t *testing.T) {
	t.Setenv("LOOM_BASE_URL", "")
	if got := New(Config{}).baseURL; got != DefaultBaseURL {
		t.Errorf("baseURL = %q", got)
	}
}

func TestErrorsCarryTheServersClass(t *testing.T) {
	cases := []struct {
		status     int
		body       string
		code       string
		category   Category
		retryable  bool
		retryAfter time.Duration
	}{
		{409, `{"detail":{"code":"PRECONDITION_FAILED","message":"another writer changed it","category":"input","retryable":false,"current_sha256":"x"}}`,
			"PRECONDITION_FAILED", CategoryInput, false, 0},
		{403, `{"detail":{"code":"AUTH_INSUFFICIENT","message":"role viewer cannot write","category":"auth","retryable":false}}`,
			"AUTH_INSUFFICIENT", CategoryAuth, false, 0},
		{429, `{"detail":{"code":"RATE_LIMITED","message":"slow down","category":"capacity","retryable":true,"retry_after_s":2.5}}`,
			"RATE_LIMITED", CategoryCapacity, true, 2500 * time.Millisecond},
		{502, `{"detail":{"code":"ASSISTANT_UPSTREAM_FAILED","message":"model provider failed","category":"dependency","retryable":true}}`,
			"ASSISTANT_UPSTREAM_FAILED", CategoryDependency, true, 0},
		{503, `{"detail":{"code":"SCHEMA_PENDING","message":"run the migration","category":"configuration","retryable":false,"table":"t","migration":"m"}}`,
			"SCHEMA_PENDING", CategoryConfiguration, false, 0},
		{500, `{"detail":{"code":"INTERNAL_ERROR","message":"report the request id","category":"internal","retryable":false}}`,
			"INTERNAL_ERROR", CategoryInternal, false, 0},
	}
	for _, tc := range cases {
		t.Run(string(tc.category), func(t *testing.T) {
			srv, _ := fakeServer(t, tc.status, tc.body, map[string]string{"X-Request-Id": "req-1"})

			_, err := newClient(srv).Set(WithIdempotencyKey(context.Background(), "server-class"), "k", "v", nil)

			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("error %v is not an *Error", err)
			}
			if e.Op != "memory.set" || e.Status != tc.status || e.Code != tc.code || e.Category != tc.category ||
				e.Retryable != tc.retryable || e.RetryAfter != tc.retryAfter || e.RequestID != "req-1" || e.Message == "" {
				t.Errorf("error = %+v", e)
			}
			if !strings.Contains(err.Error(), tc.code) {
				t.Errorf("message %q does not name the code", err.Error())
			}
		})
	}
}

func TestAnErrorWithoutAClassIsClassedByStatus(t *testing.T) {
	cases := []struct {
		status    int
		body      string
		headers   map[string]string
		category  Category
		retryable bool
		message   string
		after     time.Duration
	}{
		{401, `{"detail":"missing token"}`, nil, CategoryAuth, false, "missing token", 0},
		{404, `{"detail":{"code":"RESOURCE_NOT_FOUND","message":"no such namespace"}}`, nil, CategoryInput, false, "no such namespace", 0},
		{429, `{"detail":{"code":"RATE_LIMITED","message":"slow down"}}`, map[string]string{"Retry-After": "3"}, CategoryCapacity, true, "slow down", 3 * time.Second},
		{502, `<html>Bad Gateway</html>`, nil, CategoryDependency, true, "<html>Bad Gateway</html>", 0},
		{500, ``, nil, CategoryInternal, false, "HTTP 500", 0},
	}
	for _, tc := range cases {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			srv, _ := fakeServer(t, tc.status, tc.body, tc.headers)

			_, err := newClient(srv).Get(context.Background(), "k")

			var e *Error
			if !errors.As(err, &e) {
				t.Fatalf("error %v is not an *Error", err)
			}
			if e.Category != tc.category || e.Retryable != tc.retryable || e.Message != tc.message || e.RetryAfter != tc.after {
				t.Errorf("error = %+v", e)
			}
		})
	}
}

func TestA2xxThatIsNotJSONIsAnInvalidResponse(t *testing.T) {
	srv, _ := fakeServer(t, 200, `<html>sign in to the proxy</html>`, nil)

	_, err := newClient(srv).Get(context.Background(), "k")

	var e *Error
	if !errors.As(err, &e) || e.Code != CodeInvalidResponse || e.Category != CategoryInternal || e.Retryable {
		t.Fatalf("error = %#v", err)
	}
}

func TestACanceledContextStopsTheCall(t *testing.T) {
	srv, _ := fakeServer(t, 200, `{"found":false}`, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := newClient(srv).Get(ctx, "k")

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestARedirectIsNotFollowed(t *testing.T) {
	var reached bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		w.WriteHeader(200)
		_, _ = io.WriteString(w, `{"memory_id":"m-1","version":1}`)
	}))
	t.Cleanup(target.Close)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(origin.Close)

	_, err := New(Config{BaseURL: origin.URL, APIKey: "tok", Org: "acme"}).Set(context.Background(), "k", "private", nil)

	var e *Error
	if !errors.As(err, &e) || e.Status != http.StatusTemporaryRedirect {
		t.Fatalf("error = %v, want an *Error with status 307", err)
	}
	if reached {
		t.Error("the redirect target received the request and its token")
	}
}

func TestNewLeavesTheCallersClientAlone(t *testing.T) {
	own := &http.Client{}
	New(Config{HTTPClient: own})
	New(Config{})
	if own.CheckRedirect != nil || http.DefaultClient.CheckRedirect != nil {
		t.Error("New changed a client it was given or http.DefaultClient")
	}
}

func TestACallersRedirectPolicyIsKept(t *testing.T) {
	target, _ := fakeServer(t, 200, `{"found":false}`, nil)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(origin.Close)
	follow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return nil }}

	if _, err := New(Config{BaseURL: origin.URL, HTTPClient: follow}).Get(context.Background(), "k"); err != nil {
		t.Fatalf("a client that allows redirects should follow one: %v", err)
	}
}

const runHeader = "X-Loom-Run-Id"

// Ids that label a call, and the label each sends.
var sendableRunIDs = map[string]string{
	" run-1 ":       "run-1",
	"\trun-1\r\n":   "run-1",
	"run 1 ~ {a=b}": "run 1 ~ {a=b}",
}

// Ids that cannot be a header value: the call is made without a label.
var unsendableRunIDs = []string{"", "   ", "rün", "a\nb", "a\tb", "a\x7fb"}

func TestWithRunSendsTheRunHeader(t *testing.T) {
	for id, want := range sendableRunIDs {
		srv, rec := fakeServer(t, 200, `{"found":false}`, nil)

		// Through a generated service, so every op of the bound client is covered.
		if _, err := newClient(srv).WithRun(id).Memory.Get(context.Background(), "deploy_window"); err != nil {
			t.Fatalf("%q: %v", id, err)
		}

		if got := rec.header.Values(runHeader); len(got) != 1 || got[0] != want {
			t.Errorf("%q: %s = %q, want %q", id, runHeader, got, want)
		}
		// The label is a header only: a body run_id would filter a recall read.
		assertBody(t, rec, map[string]any{"org": "acme", "namespace": "support", "agent": "assistant", "memory_key": "deploy_window"})
	}
}

func TestWithRunLabelsTheHandWrittenCalls(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"results":[]}`, nil)

	if _, err := newClient(srv).WithRun("run-1").Search(context.Background(), "deploy window", nil); err != nil {
		t.Fatal(err)
	}

	if got := rec.header.Get(runHeader); got != "run-1" {
		t.Errorf("%s = %q, want run-1", runHeader, got)
	}
	if _, named := rec.body["run_id"]; named {
		t.Errorf("the body names the run: %v", rec.body)
	}
}

func TestWithRunLeavesTheParentUnlabelled(t *testing.T) {
	srv, rec := fakeServer(t, 200, `{"found":false}`, nil)
	parent := newClient(srv)
	bound := parent.WithRun("run-1")

	if _, err := bound.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	if got := rec.header.Get(runHeader); got != "run-1" {
		t.Fatalf("bound client: %s = %q", runHeader, got)
	}
	for _, call := range []func() error{
		func() error { _, err := parent.Get(context.Background(), "k"); return err },
		func() error { _, err := parent.Memory.Get(context.Background(), "k"); return err },
	} {
		if err := call(); err != nil {
			t.Fatal(err)
		}
		if got, sent := rec.header[runHeader]; sent {
			t.Errorf("the parent sent %s = %q", runHeader, got)
		}
	}
}

func TestAnUnsendableRunIDSendsNoHeader(t *testing.T) {
	for _, id := range unsendableRunIDs {
		srv, rec := fakeServer(t, 200, `{"found":false}`, nil)

		// From a labelled client: the id given replaces its label.
		bound := newClient(srv).WithRun("run-1").WithRun(id)
		if _, err := bound.Memory.Get(context.Background(), "k"); err != nil {
			t.Errorf("%q: the label failed the call: %v", id, err)
		}

		if got, sent := rec.header[runHeader]; sent {
			t.Errorf("%q: sent %s = %q", id, runHeader, got)
		}
	}
}

func TestWithRunLabelsEveryAttemptOfARetriedCall(t *testing.T) {
	var labels [][]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		labels = append(labels, r.Header.Values(runHeader))
		if len(labels) < 3 {
			w.WriteHeader(503)
			_, _ = io.WriteString(w, `{"detail":{"code":"BACKEND_UNAVAILABLE"}}`)
			return
		}
		_, _ = io.WriteString(w, `{"found":false}`)
	}))
	defer srv.Close()
	bound := New(Config{BaseURL: srv.URL, Retry: fastRetry()}).WithRun("run-1")

	if _, err := bound.Memory.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}

	if len(labels) != 3 {
		t.Fatalf("attempts = %d, want 3", len(labels))
	}
	for attempt, got := range labels {
		if len(got) != 1 || got[0] != "run-1" {
			t.Errorf("attempt %d: %s = %q", attempt+1, runHeader, got)
		}
	}
}

func TestWithRunSharesTheParentsPacingState(t *testing.T) {
	srv, _ := fakeServer(t, 200, `{"found":false}`, map[string]string{
		"X-RateLimit-Limit": "100", "X-RateLimit-Remaining": "99", "X-RateLimit-Reset": "1",
	})
	parent := newClient(srv)
	bound := parent.WithRun("run-1")

	if _, err := bound.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}

	// One token is one bucket on the server: what the bound client reads paces the parent.
	if rate := parent.RateLimit("memory.get"); rate == nil || rate.Remaining != 99 {
		t.Errorf("the parent's reading of memory.get = %+v", rate)
	}
}
