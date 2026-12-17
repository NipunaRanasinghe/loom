package loom

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCollectionDeleteRequiresExplicitNamespace(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{"deleted":true}`, nil)
	c := newClient(srv)
	ctx := context.Background()
	for _, target := range []string{"", " \t", "-", "*"} {
		_, err := c.Collection.Delete(ctx, target,
			WithInput(CollectionDeleteInput{Namespace: "col-option"}))
		if err == nil || rec.path != "" {
			t.Fatalf("delete %q: error = %v, request = %v", target, err, rec.body)
		}
	}
	if _, err := c.Collection.Delete(ctx, "col-runbooks"); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "namespace": "col-runbooks"})
}

func TestCollectionCreateDoesNotDefaultTargetName(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	_, err := newClient(srv).Collection.Create(context.Background(), WithInput(CollectionCreateInput{
		DeriveName: Ptr(true), Title: Ptr("Runbooks"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "derive_name": true, "title": "Runbooks"})
}

func TestCollectionMoveAndNamespaceDeleteRequireExplicitTargets(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	c := newClient(srv)
	ctx := context.Background()
	if _, err := c.Collection.Move(ctx, ""); err == nil || rec.path != "" {
		t.Fatalf("targetless move: error = %v, request = %v", err, rec.body)
	}
	if _, err := c.Namespace.Delete(ctx, ""); err == nil || rec.path != "" {
		t.Fatalf("targetless namespace delete: error = %v, request = %v", err, rec.body)
	}
}

func TestMemoryUpdateUsesOnlyAnExplicitAgentFilter(t *testing.T) {
	for _, agent := range []*string{nil, Ptr("writer"), Ptr("")} {
		srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
		_, err := newClient(srv).Memory.Update(context.Background(), "plan",
			WithInput(MemoryUpdateInput{Agent: agent}))
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]any{"org": "acme", "namespace": "support", "memory_key": "plan"}
		if agent != nil {
			want["agent"] = *agent
		}
		assertBody(t, rec, want)
	}
}

func TestAnEveryAgentReadSendsEveryAgentUnlessTheCallNamesOne(t *testing.T) {
	// The bound agent would narrow memory.search to the rows it wrote.
	for _, agent := range []*string{nil, Ptr("writer")} {
		srv, rec := fakeServer(t, http.StatusOK, `{"results":[]}`, nil)
		_, err := newClient(srv).Memory.Search(context.Background(), "deploys",
			WithInput(MemorySearchInput{Agent: agent}))
		if err != nil {
			t.Fatal(err)
		}
		want := "*"
		if agent != nil {
			want = *agent
		}
		if rec.body["agent"] != want {
			t.Errorf("agent = %v, want %q", rec.body["agent"], want)
		}
	}
}

func TestMemoryClearDoesNotDefaultAgentSelector(t *testing.T) {
	ctx := context.Background()
	t.Run("user across agents", func(t *testing.T) {
		srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
		if _, err := newClient(srv).Memory.Clear(ctx, "user-42",
			WithInput(MemoryClearInput{UserID: Some("user-42")})); err != nil {
			t.Fatal(err)
		}
		assertBody(t, rec, map[string]any{
			"org": "acme", "namespace": "support", "confirm_subject": "user-42", "user_id": "user-42",
		})
	})
	t.Run("no selector", func(t *testing.T) {
		srv, rec := fakeServer(t, http.StatusBadRequest, `{"detail":{"code":"MISSING_SCOPE"}}`, nil)
		_, err := newClient(srv).Memory.Clear(ctx, "assistant")
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Code != "MISSING_SCOPE" {
			t.Fatalf("error = %v, want MISSING_SCOPE", err)
		}
		assertBody(t, rec, map[string]any{
			"org": "acme", "namespace": "support", "confirm_subject": "assistant",
		})
	})
	t.Run("explicit agent", func(t *testing.T) {
		srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
		if _, err := newClient(srv).Memory.Clear(ctx, "writer",
			WithInput(MemoryClearInput{Agent: Some("writer")})); err != nil {
			t.Fatal(err)
		}
		assertBody(t, rec, map[string]any{
			"org": "acme", "namespace": "support", "confirm_subject": "writer", "agent": "writer",
		})
	})
}

func TestNamespaceRollbackRequiresExplicitApplyTarget(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	c := newClient(srv)
	ctx := context.Background()
	const asOf = "2026-01-01T00:00:00Z"
	for _, target := range []string{"", " \t", "-", "*"} {
		_, err := c.Namespace.Rollback(ctx, asOf,
			WithInput(NamespaceRollbackInput{Namespace: target, DryRun: Ptr(false)}))
		if err == nil || rec.path != "" {
			t.Fatalf("rollback %q: error = %v, request = %v", target, err, rec.body)
		}
	}
	for _, dryRun := range []*bool{nil, Ptr(true)} {
		if _, err := c.Namespace.Rollback(ctx, asOf,
			WithInput(NamespaceRollbackInput{DryRun: dryRun})); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{"org": "acme", "namespace": "support", "as_of": asOf}
		if dryRun != nil {
			want["dry_run"] = true
		}
		assertBody(t, rec, want)
	}
	if _, err := c.Namespace.Rollback(ctx, asOf,
		WithInput(NamespaceRollbackInput{Namespace: "ops", DryRun: Ptr(false)})); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "ops", "as_of": asOf, "dry_run": false,
	})
}

func TestGroupedMethodKeepsRequiredIdentityForServerValidation(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	_, err := New(Config{BaseURL: srv.URL, Namespace: "support"}).
		Context.Pack(context.Background(), "deploy")
	if err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "", "namespace": "support", "agent": "", "query": "deploy"})
}

func TestGroupedMethodOmitsBlankOptionalIdentity(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	_, err := New(Config{BaseURL: srv.URL}).Learnings.Quality(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": ""})
}

func TestMemoryHistoryLetsServerValidateMissingAgent(t *testing.T) {
	for _, agent := range []string{"", "writer"} {
		srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
		c := New(Config{BaseURL: srv.URL, Org: "acme", Namespace: "support"})
		_, err := c.Memory.History(context.Background(), "plan", WithInput(MemoryHistoryInput{
			Agent: agent, SessionID: Ptr("session-1"),
		}))
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"org": "acme", "namespace": "support", "memory_key": "plan", "session_id": "session-1",
		}
		if agent != "" {
			want["agent"] = agent
		}
		assertBody(t, rec, want)
	}
}

func TestExtractionPolicyDoesNotDefaultTargetNamespace(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	c := newClient(srv)
	ctx := context.Background()
	if _, err := c.ExtractionPolicy.Clear(ctx, "namespace"); err == nil || rec.path != "" {
		t.Fatalf("targetless policy clear: error = %v, request = %v", err, rec.body)
	}
	if _, err := c.ExtractionPolicy.Clear(ctx, "org"); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "scope": "org"})
	if _, err := c.ExtractionPolicy.Clear(ctx, "namespace",
		WithInput(ExtractionPolicyClearInput{Namespace: Ptr("ops")})); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "scope": "namespace", "namespace": "ops"})
}

func TestNamespaceRegisterRequiresExplicitNamespace(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
	c := newClient(srv)
	ctx := context.Background()
	in := NamespaceRegisterInput{OwnerEmail: "owner@example.com"}
	if _, err := c.Namespace.Register(ctx, in); err == nil || rec.path != "" {
		t.Fatalf("targetless registration: error = %v, request = %v", err, rec.body)
	}
	in.Namespace = "ops"
	if _, err := c.Namespace.Register(ctx, in); err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "ops", "owner_email": "owner@example.com",
	})
}

func TestConflictsListRoundTripsUnsignedCursor(t *testing.T) {
	const cursor = "9223372036854775809"
	requests := make(chan map[string]json.RawMessage, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Errorf("decode request: %v", err)
		}
		requests <- in
		_, _ = io.WriteString(w, `{"rows":[{"version":`+cursor+`}],"next_before_version":`+cursor+`}`)
	}))
	defer srv.Close()
	c := newClient(srv)
	ctx := context.Background()
	page, err := c.Conflicts.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Rows) != 1 || page.Rows[0].Version == nil || len(page.NextBeforeVersion) == 0 {
		t.Fatalf("missing version or cursor: %+v", page)
	}
	version, err := json.Marshal(page.Rows[0].Version)
	if err != nil || string(version) != cursor {
		t.Fatalf("decoded row version = %s, %v; want %s", version, err, cursor)
	}
	_, err = c.Conflicts.List(ctx, WithInput(ConflictsListInput{BeforeVersion: page.NextBeforeVersion}))
	if err != nil {
		t.Fatal(err)
	}
	if in := <-requests; in["before_version"] != nil {
		t.Fatalf("first page sent cursor: %s", in["before_version"])
	}
	if in := <-requests; string(in["before_version"]) != cursor {
		t.Fatalf("next page sent cursor %s, want %s", in["before_version"], cursor)
	}
}

func TestContextPackSendsQueryAndOptionsWithClientIdentity(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{"rendered":"deploy checklist","token_budget":800}`, nil)
	out, err := newClient(srv).Context.Pack(context.Background(), "how to deploy", WithPackTokenBudget(800))
	if err != nil || out.Rendered != "deploy checklist" {
		t.Fatalf("Pack = (%v, %v)", out, err)
	}
	if rec.path != "/v1/context.pack" || rec.header.Get("Authorization") != "Bearer tok" {
		t.Fatalf("Pack path = %q, headers = %v", rec.path, rec.header)
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "support", "agent": "assistant",
		"query": "how to deploy", "token_budget": float64(800),
	})
}

func TestWorkingMemoryGetUsesDefaultBlockWhenOmitted(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{"found":true,"block_key":"scratchpad","content":"check logs"}`, nil)
	out, err := newClient(srv).WorkingMemory.Get(context.Background())
	if err != nil || !out.Found || out.Content == nil || *out.Content != "check logs" {
		t.Fatalf("Get = (%v, %v)", out, err)
	}
	assertBody(t, rec, map[string]any{"org": "acme", "namespace": "support", "agent": "assistant"})
}

func TestKnowledgeAddUsesTypedInputWithoutMutatingIt(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{"doc_id":"d1"}`, nil)
	c := newClient(srv)
	in := KnowledgeAddInput{
		Namespace: "ops",
		SourceURI: "https://example.com/runbook",
		Content:   "deploy checklist",
		Tags:      Ptr([]string{}),
	}
	out, err := c.Knowledge.Add(context.Background(), in)
	if err != nil || out.DocID != "d1" {
		t.Fatalf("Add = (%v, %v)", out, err)
	}
	if rec.path != "/v1/knowledge.add" || in.Org != "" || in.Agent != nil {
		t.Fatalf("Add path = %q, original input = %+v", rec.path, in)
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "ops", "agent": "assistant",
		"source_uri": "https://example.com/runbook", "content": "deploy checklist", "tags": []any{},
	})
}

func TestKnowledgeSearchDoesNotSendUnsupportedAgentOrLoseExplicitNull(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{"results":[]}`, nil)
	_, err := newClient(srv).Knowledge.Search(context.Background(), "deploy",
		WithInput(KnowledgeSearchInput{SinceSeconds: Null[int64]()}), WithKnowledgeSearchTopK(4))
	if err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "support", "query": "deploy",
		"since_seconds": nil, "top_k": float64(4),
	})
}

func TestGeneratedMethodPreservesExplicitFalseAndNamespaceOverride(t *testing.T) {
	srv, rec := fakeServer(t, http.StatusOK, `{"found":false}`, nil)
	_, err := newClient(srv).Knowledge.Get(context.Background(), "https://example.com/runbook",
		WithInput(KnowledgeGetInput{Namespace: "ops", IncludeSuperseded: Ptr(false)}))
	if err != nil {
		t.Fatal(err)
	}
	assertBody(t, rec, map[string]any{
		"org": "acme", "namespace": "ops", "source_uri": "https://example.com/runbook",
		"include_superseded": false,
	})
}

func TestMemoryConditionalWritesPreservePrecondition(t *testing.T) {
	const previousHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const value = `"revised plan"`
	for _, tc := range []struct {
		op   string
		call func(context.Context, *Client) error
		body map[string]any
	}{
		{
			op: "memory.set",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.Memory.Set(ctx, MemorySetInput{
					MemoryKey: "plan", Value: json.RawMessage(value), IfMatchSHA256: Ptr(previousHash),
				})
				return err
			},
			body: map[string]any{
				"org": "acme", "namespace": "support", "agent": "assistant",
				"memory_key": "plan", "value": "revised plan", "if_match_sha256": previousHash,
			},
		},
		{
			op: "memory.update_by_id",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.Memory.UpdateByID(ctx, "m-1", WithInput(MemoryUpdateByIDInput{
					Value: json.RawMessage(value), IfMatchSHA256: Ptr(previousHash),
				}))
				return err
			},
			body: map[string]any{
				"org": "acme", "memory_id": "m-1", "value": "revised plan", "if_match_sha256": previousHash,
			},
		},
	} {
		t.Run(tc.op, func(t *testing.T) {
			srv, rec := fakeServer(t, http.StatusConflict,
				`{"detail":{"code":"PRECONDITION_FAILED","message":"content changed","current_sha256":"new-hash"}}`, nil)
			err := tc.call(context.Background(), newClient(srv))
			var apiErr *Error
			if !errors.As(err, &apiErr) || apiErr.Status != http.StatusConflict ||
				apiErr.Code != "PRECONDITION_FAILED" || apiErr.Op != tc.op || apiErr.Retryable {
				t.Fatalf("error = %#v, want non-retryable 409 PRECONDITION_FAILED for %s", err, tc.op)
			}
			if rec.path != "/v1/"+tc.op {
				t.Errorf("path = %q, want /v1/%s", rec.path, tc.op)
			}
			assertBody(t, rec, tc.body)
		})
	}
}

func TestLearningsQualityNullableNamespace(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   LearningsQualityInput
		want any
	}{
		{name: "omitted uses client default", want: "support"},
		{name: "explicit null stays null", in: LearningsQualityInput{Namespace: Null[string]()}},
		{name: "explicit value overrides default", in: LearningsQualityInput{Namespace: Some("ops")}, want: "ops"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
			_, err := newClient(srv).Learnings.Quality(context.Background(), WithInput(tc.in))
			if err != nil {
				t.Fatal(err)
			}
			assertBody(t, rec, map[string]any{"org": "acme", "namespace": tc.want})
		})
	}
}

func TestContextPackQueryPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		opts  []Option[ContextPackInput]
		want  *string
	}{
		{
			name:  "argument overrides option",
			query: "positional query",
			opts:  []Option[ContextPackInput]{WithInput(ContextPackInput{Query: Ptr("option query")})},
			want:  Ptr("positional query"),
		},
		{
			name: "empty argument keeps option",
			opts: []Option[ContextPackInput]{WithInput(ContextPackInput{Query: Ptr("option query")})},
			want: Ptr("option query"),
		},
		{name: "empty argument without option omits query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, rec := fakeServer(t, http.StatusOK, `{}`, nil)
			_, err := newClient(srv).Context.Pack(context.Background(), tc.query, tc.opts...)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"org": "acme", "namespace": "support", "agent": "assistant"}
			if tc.want != nil {
				want["query"] = *tc.want
			}
			assertBody(t, rec, want)
		})
	}
}

func TestClientRaisesWhenCoverageMissing(t *testing.T) {
	// An older build serves today's row and names the field in ignored_args.
	srv, rec := fakeServer(t, http.StatusOK, `{"found":true,"value":"today's text","ignored_args":["known_as_of"]}`, nil)

	_, err := newClient(srv).Memory.Get(context.Background(), "deploy_window",
		WithInput(MemoryGetInput{KnownAsOf: Some("2030-01-01T00:00:00Z")}))

	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("err = %v, want an *Error", err)
	}
	if e.Code != CodePastTimeNotAnswered || !e.Retryable || e.Category != CategoryDependency || e.RequestID == "" {
		t.Errorf("error = %+v", e)
	}
	if rec.body["known_as_of"] != "2030-01-01T00:00:00Z" {
		t.Errorf("request body = %v", rec.body)
	}
}

func TestAnAnswerWithCoverageIsReturned(t *testing.T) {
	srv, _ := fakeServer(t, http.StatusOK,
		`{"found":false,"verdict":"no_recorded_assertion","coverage":{"clock":"record","complete":true}}`, nil)

	out, err := newClient(srv).Memory.Get(context.Background(), "deploy_window",
		WithInput(MemoryGetInput{Version: json.RawMessage("7")}))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := out.Coverage.Get(); !ok {
		t.Errorf("coverage = %v", out.Coverage)
	}
}

func TestOpWithoutCoverageDoesNotRaise(t *testing.T) {
	ctx := context.Background()
	srv, _ := fakeServer(t, http.StatusOK, `{"found":true}`, nil)
	if _, err := newClient(srv).Memory.Get(ctx, "deploy_window"); err != nil {
		t.Errorf("a read with no time field: %v", err)
	}
	// An operation whose answer has no coverage block keeps its as_of.
	listed, _ := fakeServer(t, http.StatusOK, `{"results":[]}`, nil)
	var out map[string]any
	in := map[string]any{
		"org": "acme", "namespace": "support", "query": "q", "as_of": "2030-01-01T00:00:00Z",
	}
	if err := newClient(listed).call(ctx, "memory.search_trace", in, &out); err != nil {
		t.Errorf("memory.search_trace with as_of: %v", err)
	}
}
