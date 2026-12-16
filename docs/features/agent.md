# Ask DANK and run briefings

Open **Ask DANK** in the reader to ask about collected reporting, compare
sources or get a daily briefing. Follow-up questions include recent turns from
the same tab. **Attach image** includes a small preview in the current turn.
**New chat** clears the tab's saved conversation.

## Configure a model

In the existing `[agent]` section of your private `config.toml`, set the
endpoint and model for your provider, then restart the reader. For example:

```toml
[agent]
base_url = "https://api.openai.com/v1"
model = "gpt-5-mini"
api_key = "your-provider-key"
transport = "websocket"
reasoning_effort = "low"
window_hours = 24
reader_url = "http://127.0.0.1:8080"
```

The endpoint includes the API version prefix. DANK appends the resource path.
WebSocket mode also accepts `ws://` and `wss://` URLs. A local endpoint can
use `http://` and omit the API key. An empty model leaves
chat and briefing generation disabled. Model calls send the conversation,
relevant post excerpts and any requested image to the configured provider.

| Transport | Provider interface |
| --- | --- |
| `websocket` (default) | Responses API over one WebSocket per run. Tool replies continue the preceding response on the same socket. |
| `codex_websocket` | Codex Responses WebSocket v2 over aiohttp. Negotiates the version during the upgrade and warms the connection before requesting model output. |
| `http` | Responses API over HTTP. DANK passes the response items and tool outputs into the next round. |
| `chat_completions` | HTTP Chat Completions with function tools. Image-capable models receive low-detail image messages. |

To use the Codex protocol, set `transport = "codex_websocket"` in `[agent]`.
DANK uses the configured provider URL and API key for chat and briefings.
It sends the initial context with `generate = false`, then continues from
the returned response ID. Each tool round sends only the new tool results.
If the provider loses the previous response, DANK resends the conversation
and the saved tool results once. An HTTP 426 during the WebSocket handshake
switches that run to HTTP Responses streaming. The reader receives updates
over SSE in either case.
[Codex 0.172.0 transport](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/core/src/client.rs)

`reasoning_effort` accepts the provider's own effort name. Omit it to use the
model default. `max_output_tokens` defaults to 4096 per model response,
`max_rounds` to 12 model responses per run, and `timeout_seconds` to 180 for
generation and evidence gathering. Transport details are in the
[OpenAI WebSocket guide](https://developers.openai.com/api/docs/guides/websocket-mode).
Images are resized to a maximum of 512
pixels on the long edge, encoded as JPEG and sent as low-detail Base64 inputs.

## Evidence and web search

The agent can search final posts by keyword, domain, post ID, UTC time range
and saved category. It can also search raw captures and request a saved image
by its parent post. The reader runs fixed queries against `posts FINAL`,
`raw_posts` and `assets FINAL`. The agent receives Markdown excerpts, source
links, timestamps, category names and continuation offsets. Post dates refer
to publication, capture dates to collection.

Set `brave_api_key` in `[agent]` to enable Brave Search. The agent can cite
Brave's links and use its context snippets. The only outgoing web-search
request goes to Brave's search endpoint. Search keys and notification URLs
stay out of the model's tool descriptions and results. See the
[Brave Search API](https://api-dashboard.search.brave.com/app/documentation/web-search/get-started).

## Schedule a briefing

With the reader running, invoke `make briefing` (Docker) or
`make briefing MODE=native`. The command writes Markdown to stdout. By
default it covers the previous complete UTC calendar day and starts with a
sample of final posts from multiple domains. The agent can search further.
The web app supplies the evidence, so the job does not need ClickHouse access.

Use cron or a systemd timer to set the cadence. This example runs once per
day at 06:15 in the scheduler's timezone. Set the checkout path and ensure
`make` and `uv` are on the cron user's PATH.

```cron
15 6 * * * cd /path/to/dank && make briefing MODE=native
```

For a six-hour schedule, set `window_hours = 6` and run after each UTC
six-hour boundary. Windows align to the Unix epoch. To run or retry a specific
window, supply its exclusive ending timestamp:

```sh
make briefing MODE=native ARGS='--end 2026-11-26T00:00:00Z'
```

With Postgres enabled, **Latest briefing** in the reader shows the most recent
saved summary. Starting the reader applies the migration. Jobs for the same
window share the saved report, including when two schedulers start together.
With Postgres disabled, each invocation generates a fresh report and the
command's stdout is the copy to archive.

## Configure alerts

Add one table per alert to `config.toml`. The scheduled command reads the
current configuration on each invocation.

```toml
[[agent.alerts]]
id = "space-launch"
condition = "A collected post reports a confirmed spacecraft launch."
webhook = "https://notifications.example/dank/launch"
```

During a scheduled run, the agent can list alert IDs and conditions and queue
one notification per matching alert. Each notification needs a reference to a
final post published inside the reporting window. After the summary is ready,
DANK sends a JSON POST to the configured webhook with `alert_id`, `message`,
`sources`, `window_start`, `window_end` and `idempotency_key`. A 2xx response
acknowledges delivery. The chat session has read-only tools.

Failed deliveries give the command a nonzero exit status. With Postgres,
retry the same window to send outstanding alerts. Each successful delivery
is acknowledged separately. The receiver can deduplicate on the
`Idempotency-Key` header if delivery succeeded just before a timeout or
database commit failure, or if the job runs again with Postgres disabled.

## Reader transport

The reader submits a conversation to `POST /api/reader/agent/chat`.
FastAPI returns a job ID and runs generation in a background task. The
browser opens `GET /api/reader/agent/chat/{job_id}/events` with EventSource.
SSE carries tool progress, partial answer text when the provider streams it,
and the final Markdown answer or error. A reconnect receives the latest
snapshot. Completed jobs are available for up to ten minutes, with the last
32 retained. This state lives in the DANK web process. Restarting it ends
in-flight chats. Completed turns are kept separately in the browser tab.
