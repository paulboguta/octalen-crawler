# @octalen/crawler

A minimal, framework-neutral Node HTTP tracker for AI crawler requests. It is
best-effort, bounded, asynchronous, and fail-open: it never delays, changes,
or retries your application response.

```ts
import { createCrawlerTracker } from "@octalen/crawler";

const crawler = createCrawlerTracker({
  credential: process.env.OCTALEN_CRAWLER_CREDENTIAL!,
  endpoint: "https://api.octalen.com/crawler/events",
  matcherUrl: "https://api.octalen.com/crawler/matcher",
});

http.createServer((request, response) => {
  crawler.trackNodeRequest(request, response);
  // Your normal application handler.
});
```

For Express and other Connect-compatible frameworks:

```ts
app.use(createConnectMiddleware(crawler));
```

## What is sent

Only after a matching `GET` or `HEAD` request has completed, the package sends:
contract version, timestamp, normalized host, pathname (without query or
fragment), method, response outcome, matched crawler identity, and matcher
version, plus the SDK version. The Website Property credential is sent only in the HTTP
`Authorization: Bearer` header to authenticate the private endpoint.

## What is never collected

The package never serializes, queues, or sends client IP addresses, cookies,
authorization material, raw user agents, request or response bodies, query
strings, credentials in event payloads, or arbitrary headers. A raw user agent
is inspected transiently in memory only to select a matcher rule.

## Matcher lifecycle and delivery

The package starts with a conservative bundled matcher. When `matcherUrl` is
configured, it fetches updates every six hours in the background; set
`matcherRefreshIntervalMs` to use a different cadence (minimum one minute).
Matcher requests authenticate with the Website Property credential, and an
update becomes active only when its exact response body has a valid
credential-bound signature. Invalid, unsigned, timed-out, or unavailable
updates keep the last known good matcher. `refreshMatcher()` triggers the same
bounded verification explicitly.

Delivery has a 1-second default timeout, a 32-request in-flight cap, no retry
queue, and drops work when saturated. Call `flush()` in your graceful shutdown
hook to stop background matcher updates and wait briefly for in-flight work.

Supported runtime: Node.js 18 or newer with global `fetch`.
