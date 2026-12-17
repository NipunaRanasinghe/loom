# frozen_string_literal: true

require_relative "test_helper"

class ClientTest < LoomTest
  def test_set_posts_the_memory_to_memory_set_and_returns_the_row
    respond_json(200, { memory_id: "m1", version: 1_763_000_000_000_000_001, content_sha256: "abc",
                        status: "active", noop: false })

    out = client(api_key: "tok").set("deploy_window", "Deploys run Tue and Thu only.",
                                     memory_type: "preference", tags: %w[ops])

    assert_equal "POST", sent.method
    assert_equal "/v1/memory.set", sent.path
    assert_equal "application/json", sent.headers["content-type"]
    assert_equal "Bearer tok", sent.headers["authorization"]
    assert_equal "loom-ruby/#{Loom::VERSION}", sent.headers["x-loom-sdk"]
    assert_equal "loom-ruby/#{Loom::VERSION}", sent.headers["user-agent"]
    assert_equal({ "org" => "dev", "namespace" => "local", "agent" => "assistant",
                   "memory_key" => "deploy_window", "value" => "Deploys run Tue and Thu only.",
                   "memory_type" => "preference", "tags" => %w[ops] }, sent_body)
    assert_equal Loom::SetResult.new(memory_id: "m1", version: 1_763_000_000_000_000_001,
                                     content_sha256: "abc", status: "active", noop: false), out
  end

  def test_set_leaves_out_the_options_it_was_not_given_and_sends_a_structured_value_as_is
    respond_json(200, { memory_id: "m1", version: 1, noop: true })

    out = client.set("config", { "retries" => 3, "hosts" => %w[a b] })

    assert_equal({ "org" => "dev", "namespace" => "local", "agent" => "assistant", "memory_key" => "config",
                   "value" => { "retries" => 3, "hosts" => %w[a b] } }, sent_body)
    assert out.noop
  end

  def test_get_posts_the_key_and_returns_the_stored_value
    respond_json(200, { found: true, memory_id: "m1", value: "Deploys run Tue and Thu only.",
                        memory_type: "semantic", version: 7, tags: %w[ops] })

    out = client.get("deploy_window")

    assert_equal "/v1/memory.get", sent.path
    assert_equal "deploy_window", sent_body["memory_key"]
    assert out.found
    assert_equal "Deploys run Tue and Thu only.", out.value
    assert_equal %w[ops], out.tags
    assert_equal 7, out.version
  end

  def test_get_of_a_missing_key_is_not_an_error
    respond_json(200, { found: false })

    out = client.get("nope")

    refute out.found
    assert_nil out.value
    assert_empty out.tags
  end

  def test_client_raises_when_coverage_missing
    # An older build serves today's row and names the field in ignored_args.
    respond_json(200, { found: true, value: "today's text", ignored_args: %w[known_as_of] })

    error = assert_raises(Loom::PastTimeNotAnswered) do
      client.call("memory.get", { memory_key: "deploy_window", known_as_of: "2030-01-01T00:00:00Z" })
    end

    assert_equal %w[known_as_of], error.fields
    assert_equal "PAST_TIME_NOT_ANSWERED", error.code
    assert error.retryable?
    assert_includes error.message, "coverage"
  end

  def test_an_answer_with_coverage_is_returned
    respond_json(200, { found: false, verdict: "no_recorded_assertion", coverage: { complete: true } })

    out = client.call("memory.get", { memory_key: "deploy_window", version: 7 })

    assert_equal "no_recorded_assertion", out["verdict"]
  end

  def test_op_without_coverage_does_not_raise
    respond_json(200, { found: true })
    assert client.call("memory.get", { memory_key: "deploy_window", known_as_of: nil })["found"]

    # an op whose answer has no coverage block keeps its as_of
    respond_json(200, { results: [] })
    assert_empty client.call("memory.search_trace", { query: "q", as_of: "2030-01-01T00:00:00Z" })["results"]
  end

  def test_search_posts_the_query_and_maps_the_hits_in_order
    respond_json(200, { results: [
                    { memory_key: "a", memory_type: "semantic", content_excerpt: "first", similarity: 0.91, version: 1 },
                    { memory_key: "b", memory_type: "semantic", content_excerpt: "second", similarity: 0.5, version: 2 }
                  ] })

    out = client.search("deploy window", top_k: 2, memory_type: "semantic", tags: %w[ops])

    assert_equal "/v1/memory.search", sent.path
    # Every agent's rows, as the server's default reads them, not the bound agent's.
    assert_equal({ "org" => "dev", "namespace" => "local", "agent" => "*", "query" => "deploy window",
                   "top_k" => 2, "memory_type" => "semantic", "tags" => %w[ops] }, sent_body)
    assert_equal %w[a b], out.results.map(&:memory_key)
    assert_equal "first", out.results.first.content_excerpt
    assert_in_delta 0.91, out.results.first.similarity
    respond_json(200, { results: [] })
    client.search("deploy window", agent: "planner")
    assert_equal "planner", sent_body["agent"]
  end

  def test_search_maps_a_decisions_origin_confirmation_and_check_flags
    respond_json(200, { results: [
                    { memory_key: "d1", memory_type: "decision", content_excerpt: "Ship on Tuesday.", similarity: 0.8,
                      version: 1, origin: "meeting", confirmation: { state: "unconfirmed", by: [] },
                      check_flags: [{ category: "number", text: "Tuesday", field: "outcome", char_start: 8,
                                      char_end: 15 }] },
                    { memory_key: "f1", memory_type: "semantic", content_excerpt: "Deploys run Tue.", similarity: 0.6 }
                  ] })

    decision, fact = client.search("when do we ship?").results

    assert_equal "meeting", decision.origin
    assert_equal "unconfirmed", decision.confirmation["state"]
    assert_equal ["Tuesday"], decision.check_flags.map { |f| f["text"] }
    assert_nil fact.origin
    assert_nil fact.confirmation
    assert_nil fact.check_flags
  end

  def test_search_with_no_hits_returns_an_empty_list
    respond_json(200, { results: [], abstain: true })

    out = client.search("nothing like this")

    assert_empty out.results
    assert_equal [], out.degraded
  end

  def test_search_returns_the_degraded_notes
    respond_json(200, { results: [], degraded: ["memory.search: read_your_writes_unchecked (Timeout)"] })

    out = client.search("deploy window")

    assert_equal ["memory.search: read_your_writes_unchecked (Timeout)"], out.degraded
    assert_empty out.results
  end

  def test_delete_posts_the_key_and_reports_the_tombstone
    respond_json(200, { found: true, tombstoned: true, version: 9 })

    out = client.delete("deploy_window")

    assert_equal "/v1/memory.delete", sent.path
    assert_equal "deploy_window", sent_body["memory_key"]
    assert_equal Loom::DeleteResult.new(found: true, tombstoned: true, version: 9), out
  end

  def test_a_blank_identity_is_left_out_of_the_body_and_no_token_sends_no_authorization
    respond_json(200, { found: false })

    Loom::Client.new(base_url: @server.base_url, org: "dev", namespace: " ", agent: nil).get("k")

    assert_equal({ "org" => "dev", "memory_key" => "k" }, sent_body)
    refute sent.headers.key?("authorization")
  end

  def test_the_environment_supplies_the_server_and_the_token
    respond_json(200, { found: false })
    ENV["LOOM_BASE_URL"] = "#{@server.base_url}/"
    ENV["LOOM_API_KEY"] = "env-token"

    Loom::Client.new.get("k")

    assert_equal "/v1/memory.get", sent.path
    assert_equal "Bearer env-token", sent.headers["authorization"]
  end

  def test_an_explicit_argument_wins_over_the_environment
    respond_json(200, { found: false })
    ENV["LOOM_BASE_URL"] = "http://127.0.0.1:1"
    ENV["LOOM_API_KEY"] = "env-token"

    client(api_key: "arg-token").get("k")

    assert_equal "Bearer arg-token", sent.headers["authorization"]
  end

  def test_a_blank_token_in_the_environment_sends_no_authorization
    respond_json(200, { found: false })
    ENV["LOOM_API_KEY"] = "  "

    client.get("k")

    refute sent.headers.key?("authorization")
  end

  RUN_HEADER = "x-loom-run-id"
  # Ids that label a call, and the label each sends.
  SENDABLE_RUN_IDS = { " run-1 " => "run-1", "\trun-1\r\n" => "run-1",
                       "run 1 ~ {a=b}" => "run 1 ~ {a=b}" }.freeze
  # Ids that cannot be a header value: the call is made without a label.
  UNSENDABLE_RUN_IDS = ["", "   ", "rün", "a\nb", "a\tb", "a\x7fb", nil].freeze

  def test_with_run_sends_the_run_header
    SENDABLE_RUN_IDS.each do |id, label|
      respond_json(200, { found: false })

      # Through an op group, so every generated op of the bound client is covered.
      client.with_run(id).memory.get(memory_key: "deploy_window")

      assert_equal label, sent.headers[RUN_HEADER], id.inspect
      # The label is a header only: a body run_id would filter a recall read.
      assert_equal({ "org" => "dev", "namespace" => "local", "agent" => "assistant",
                     "memory_key" => "deploy_window" }, sent_body)
    end
  end

  def test_with_run_labels_the_memory_shorthands
    respond_json(200, { results: [] })

    client.with_run("run-1").search("deploy window")

    assert_equal "run-1", sent.headers[RUN_HEADER]
    refute sent_body.key?("run_id")
  end

  def test_with_run_leaves_the_parent_unlabelled
    parent = client
    parent.memory # the parent's cached group must not serve the bound client, nor the reverse
    bound = parent.with_run("run-1")

    respond_json(200, { found: false })
    bound.memory.get(memory_key: "k")

    assert_equal "run-1", sent.headers[RUN_HEADER]

    [-> { parent.memory.get(memory_key: "k") }, -> { parent.get("k") }].each do |call|
      respond_json(200, { found: false })
      call.call

      refute sent.headers.key?(RUN_HEADER)
    end
    assert_equal 3, @server.requests.size
  end

  def test_an_unsendable_run_id_sends_no_header
    UNSENDABLE_RUN_IDS.each do |id|
      respond_json(200, { found: false })

      # From a labelled client: the id given replaces its label.
      out = client.with_run("run-1").with_run(id).memory.get(memory_key: "k")

      assert_equal({ "found" => false }, out, id.inspect)
      refute sent.headers.key?(RUN_HEADER), id.inspect
    end
  end

  def test_with_run_labels_every_attempt_of_a_retried_call
    busy = { detail: { code: "STORE_UNAVAILABLE", message: "busy", category: "dependency", retryable: true } }
    respond_json(503, busy)
    respond_json(502, busy)
    respond_json(200, { found: false })
    retrying = client(retry_policy: { max_attempts: 3, backoff_jitter: 0 }, sleeper: ->(_seconds) {})

    retrying.with_run("run-1").memory.get(memory_key: "k")

    assert_equal %w[run-1 run-1 run-1], @server.requests.map { |r| r.headers[RUN_HEADER] }
  end

  # An argument whose Arrays, or whose Hashes under one key, nest +levels+ deep, with
  # the JSON it is sent as.
  NESTED = {
    arrays: lambda do |levels|
      value = []
      (levels - 1).times { value = [value] }
      [value, ("[" * levels) + ("]" * levels)]
    end,
    hashes: lambda do |levels|
      value = {}
      (levels - 1).times { value = { "a" => value } }
      [value, "#{'{"a":' * (levels - 1)}{}#{'}' * (levels - 1)}"]
    end
  }.freeze

  # The bytes of a memory.set of +text+ under the key k, as the server received them.
  def set_body(text)
    %({"org":"dev","namespace":"local","agent":"assistant","memory_key":"k","value":#{text}})
  end

  # 99 is the deepest argument the generator writes by default and 256 is the client's
  # bound; 100, 101 and 253 lie between the two.
  def test_an_argument_nested_up_to_the_bound_is_sent
    [99, 100, 101, 253, 256].each do |levels|
      NESTED.each do |shape, build|
        value, text = build.call(levels)
        respond_json(200, { memory_id: "m1" })

        client.set("k", value)

        assert_equal set_body(text), sent.body, "#{shape} nested #{levels}"
      end
    end
    assert_equal 10, @server.requests.size
  end

  def test_a_generated_method_and_call_send_an_argument_nested_to_the_bound
    value, text = NESTED.fetch(:hashes).call(256)
    respond_json(200, { memory_id: "m1" })
    respond_json(200, { written: 0 })

    client.memory.set(memory_key: "k", value: value)

    assert_equal set_body(text), sent.body

    client.call("memory.bulk_set", { "entries" => value })

    assert_equal %({"org":"dev","namespace":"local","agent":"assistant","entries":#{text}}), sent.body
    assert_equal %w[/v1/memory.set /v1/memory.bulk_set], @server.requests.map(&:path)
  end

  def test_an_argument_past_the_bound_is_an_argument_error_and_nothing_is_sent
    itself_inside = []
    itself_inside << itself_inside
    past = { "arrays nested 257" => NESTED.fetch(:arrays).call(257).first,
             "hashes nested 257" => NESTED.fetch(:hashes).call(257).first,
             "an Array that holds itself" => itself_inside }

    past.each do |name, value|
      calls = { "set" => ["memory.set", -> { client.set("k", value) }],
                "a generated method" => ["memory.set", -> { client.memory.set(memory_key: "k", value: value) }],
                "call" => ["memory.bulk_set", -> { client.call("memory.bulk_set", { "entries" => value }) }] }
      calls.each do |through, (op, send_it)|
        error = assert_raises(ArgumentError, "#{name} through #{through}", &send_it)

        assert_equal "#{op}: an argument nests arrays and objects more than 256 deep", error.message
        assert_instance_of JSON::NestingError, error.cause
      end
    end
    assert_empty @server.requests
  end

  # The generator recurses once for each level: a fiber's stack is the smallest it runs on.
  def test_the_deepest_argument_is_sent_from_a_fiber_and_a_thread
    NESTED.each do |shape, build|
      value, text = build.call(256)
      2.times { respond_json(200, { memory_id: "m1" }) }
      c = client

      Fiber.new { c.set("k", value) }.resume

      assert_equal set_body(text), sent.body, "#{shape} from a Fiber"

      Thread.new { c.set("k", value) }.value

      assert_equal set_body(text), sent.body, "#{shape} from a Thread"
    end
    assert_equal 4, @server.requests.size
  end

  def test_a_base_url_that_is_no_http_url_with_a_host_builds_no_client_and_is_not_repeated
    ["https://ci:ma^de@loom.example", "ftp://loom.example", "localhost:7777", "not a url"].each do |given|
      build = [-> { Loom::Client.new(base_url: given) },
               lambda {
                 # A base_url that configure holds wins over LOOM_BASE_URL.
                 Loom.reset_configuration!
                 ENV["LOOM_BASE_URL"] = given
                 Loom::Client.new
               },
               lambda {
                 Loom.configure { |c| c.base_url = given }
                 Loom::Client.new
               }]
      build.each do |new_client|
        error = assert_raises(ArgumentError, given, &new_client)

        assert_equal "Client: base_url must be an http(s) URL with a host", error.message
        assert_nil error.cause, given
      end
    end
  end

  # The @ left once the user information is cut stands in the path, the query or the fragment.
  def test_a_base_url_with_an_at_sign_left_after_its_host_builds_no_client_and_is_not_repeated
    ["https://ci:8443/made-up@loom.example", "https://loom.example/@team",
     "http://127.0.0.1:7777/base?to=a@b", "http://127.0.0.1:7777/base#a@b"].each do |given|
      error = assert_raises(ArgumentError, given) { Loom::Client.new(base_url: given) }

      assert_equal "Client: base_url must be an http(s) URL with a host; an @ in its path is written %40",
                   error.message
      assert_nil error.cause, given
    end
  end

  def test_a_base_url_whose_path_writes_an_at_sign_as_percent_40_builds_a_client
    ["https://loom.example/%40team", "https://ci:made-up@loom.example/base"].each do |given|
      assert_equal given, Loom::Client.new(base_url: given).base_url
    end
  end

  def test_a_base_url_with_user_information_or_a_query_or_an_underscore_in_its_host_builds_a_client
    ["http://ci:made-up@127.0.0.1:7777", "http://127.0.0.1:7777/base?key=word", "http://loom_server:7777"].each do |given|
      assert_equal given, Loom::Client.new(base_url: given).base_url
    end
  end

  def test_a_client_on_a_base_url_with_user_information_sends_its_calls_to_the_server
    respond_json(200, { found: false })

    client(base_url: @server.base_url.sub("://", "://ci:made-up@")).get("k")

    assert_equal "/v1/memory.get", sent.path
    assert_nil sent.headers["authorization"]
  end

  def test_a_client_on_a_base_url_whose_path_writes_an_at_sign_as_percent_40_sends_its_calls_there
    respond_json(200, { found: false })

    client(base_url: "#{@server.base_url}/%40team").get("k")

    assert_equal "/%40team/v1/memory.get", sent.path
  end

  def test_an_op_name_no_request_can_carry_is_an_argument_error_that_names_no_part_of_the_base_url
    loom = client(base_url: @server.base_url.sub("://", "://ci:made-up@"))

    error = assert_raises(ArgumentError) { loom.call("memory get") }

    assert_equal "memory get: not an op name a request can carry", error.message
    assert_nil error.cause
    assert_empty @server.requests
  end
end
