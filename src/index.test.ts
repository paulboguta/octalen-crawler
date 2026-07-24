import { createServer } from "node:http";
import { once } from "node:events";
import { EventEmitter } from "node:events";
import { readFile } from "node:fs/promises";
import { createHmac } from "node:crypto";

import { afterEach, describe, expect, it, vi } from "vitest";

import { createConnectMiddleware, createCrawlerTracker } from "./index";

const servers: ReturnType<typeof createServer>[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
});

async function request(server: ReturnType<typeof createServer>, userAgent = "GPTBot") {
  const port = (server.address() as { port: number }).port;
  return fetch(`http://127.0.0.1:${port}/pricing?q=never-sent`, { headers: { host: "example.com", "user-agent": userAgent } });
}

async function serve(tracker: ReturnType<typeof createCrawlerTracker>) {
  const server = createServer((req, res) => {
    tracker.trackNodeRequest(req, res);
    res.statusCode = 200;
    res.setHeader("x-application-result", "unchanged");
    res.end("normal response");
  });
  servers.push(server);
  server.listen(0);
  await once(server, "listening");
  return server;
}

describe("@octalen/crawler", () => {
  it("clears the losing shutdown timer when pending work settles first", async () => {
    vi.useFakeTimers();
    try {
      const tracker = createCrawlerTracker({
        credential: "secret",
        endpoint: "https://api.example/events",
      });
      await tracker.flush(5_000);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("leaves normal application responses unchanged and sends only the allowlisted event", async () => {
    const sent: RequestInit[] = [];
    const tracker = createCrawlerTracker({ credential: "secret", endpoint: "https://api.example/events", fetch: async (_url, init) => { sent.push(init!); return new Response(null, { status: 202 }); } });
    const response = await request(await serve(tracker));
    expect(response.status).toBe(200);
    expect(response.headers.get("x-application-result")).toBe("unchanged");
    expect(await response.text()).toBe("normal response");
    await tracker.flush();
    expect(sent).toHaveLength(1);
    const body = JSON.parse(String(sent[0]!.body));
    const fixtures = JSON.parse(
      await readFile(
        new URL(
          "../fixtures/2026-06-1/candidates.json",
          import.meta.url,
        ),
        "utf8",
      ),
    ) as { valid: Record<string, unknown> };
    expect(body).toMatchObject({ host: "127.0.0.1", pathname: "/pricing", method: "GET", crawlerId: "openai-gptbot" });
    expect(Object.keys(body).sort()).toEqual(Object.keys(fixtures.valid).sort());
    expect(JSON.stringify(body)).not.toContain("never-sent");
    expect(JSON.stringify(body)).not.toContain("secret");
  });

  it("does not send unmatched traffic", async () => {
    let calls = 0;
    const tracker = createCrawlerTracker({ credential: "secret", endpoint: "https://api.example/events", fetch: async () => { calls += 1; return new Response(); } });
    const response = await request(await serve(tracker), "Mozilla/5.0");
    await tracker.flush();
    expect(calls).toBe(0);
    expect(response.status).toBe(200);
    expect(response.headers.get("x-application-result")).toBe("unchanged");
    expect(await response.text()).toBe("normal response");
  });

  it("activates only a credential-bound signed matcher response", async () => {
    const credential = "crw_matcher_secret";
    const matcherBody = JSON.stringify({
      version: "2026-07-1",
      rules: [{ id: "openai-searchbot", pattern: "SignedCrawler" }],
    });
    const signature = createHmac("sha256", credential)
      .update(matcherBody)
      .digest("hex");
    const sent: RequestInit[] = [];
    const tracker = createCrawlerTracker({
      credential,
      endpoint: "https://api.example/events",
      matcherUrl: "https://api.example/matcher",
      fetch: async (url, init) => {
        if (String(url).includes("matcher")) {
          expect(init?.headers).toMatchObject({
            accept: "application/json",
            authorization: `Bearer ${credential}`,
          });
          return new Response(matcherBody, {
            headers: {
              "x-octalen-matcher-signature": `v1=${signature}`,
            },
          });
        }
        sent.push(init!);
        return new Response(null, { status: 202 });
      },
    });

    await expect(tracker.refreshMatcher()).resolves.toBe(true);
    await request(await serve(tracker), "SignedCrawler/1.0");
    await tracker.flush();

    expect(JSON.parse(String(sent[0]!.body))).toMatchObject({
      crawlerId: "openai-searchbot",
      matcherVersion: "2026-07-1",
    });
  });

  it("keeps the matched rule and version atomic across a concurrent refresh", async () => {
    const credential = "crw_matcher_secret";
    const nextMatcher = JSON.stringify({
      version: "2026-07-1",
      rules: [{ id: "openai-searchbot", pattern: "SignedCrawler" }],
    });
    const signature = createHmac("sha256", credential)
      .update(nextMatcher)
      .digest("hex");
    const sent: RequestInit[] = [];
    const tracker = createCrawlerTracker({
      credential,
      endpoint: "https://api.example/events",
      matcherUrl: "https://api.example/matcher",
      fetch: async (url, init) => {
        if (String(url).includes("matcher")) {
          return new Response(nextMatcher, {
            headers: {
              "x-octalen-matcher-signature": `v1=${signature}`,
            },
          });
        }
        sent.push(init!);
        return new Response(null, { status: 202 });
      },
    });
    const response = Object.assign(new EventEmitter(), { statusCode: 200 });

    tracker.trackNodeRequest(
      {
        headers: { host: "example.com", "user-agent": "GPTBot/1.0" },
        method: "GET",
        url: "/pricing",
      } as never,
      response as never,
    );
    await tracker.refreshMatcher();
    response.emit("finish");
    await tracker.flush();

    expect(JSON.parse(String(sent[0]!.body))).toMatchObject({
      crawlerId: "openai-gptbot",
      matcherVersion: "2026-06-1",
    });
  });

  it("refreshes on a bounded background cadence and stops during graceful shutdown", async () => {
    vi.useFakeTimers();
    try {
      const credential = "crw_matcher_secret";
      const matcherBody = JSON.stringify({
        version: "2026-07-1",
        rules: [{ id: "openai-searchbot", pattern: "SignedCrawler" }],
      });
      const signature = createHmac("sha256", credential)
        .update(matcherBody)
        .digest("hex");
      let matcherRequests = 0;
      const tracker = createCrawlerTracker({
        credential,
        endpoint: "https://api.example/events",
        matcherUrl: "https://api.example/matcher",
        matcherRefreshIntervalMs: 60_000,
        fetch: async () => {
          matcherRequests += 1;
          return new Response(matcherBody, {
            headers: {
              "x-octalen-matcher-signature": `v1=${signature}`,
            },
          });
        },
      });

      expect(matcherRequests).toBe(0);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(matcherRequests).toBe(1);

      await tracker.flush(0);
      await vi.advanceTimersByTimeAsync(120_000);
      expect(matcherRequests).toBe(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("bounds a hanging matcher refresh by the configured timeout", async () => {
    vi.useFakeTimers();
    try {
      const tracker = createCrawlerTracker({
        credential: "crw_matcher_secret",
        endpoint: "https://api.example/events",
        matcherUrl: "https://api.example/matcher",
        timeoutMs: 1_000,
        fetch: async () => new Promise<Response>(() => undefined),
      });
      let result: boolean | undefined;
      void tracker.refreshMatcher().then((value) => {
        result = value;
      });

      await vi.advanceTimersByTimeAsync(1_000);
      expect(result).toBe(false);
      await tracker.flush(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("offers a Connect adapter that always continues the application chain", () => {
    const tracker = createCrawlerTracker({ credential: "secret", endpoint: "https://api.example/events" });
    const middleware = createConnectMiddleware(tracker);
    let calls = 0;
    const next = () => { calls += 1; };
    middleware({ headers: {}, method: "GET" } as never, { once: () => undefined } as never, next);
    expect(calls).toBe(1);
  });

  it("preserves status, headers, body, and completion when transport throws synchronously", async () => {
    const tracker = createCrawlerTracker({
      credential: "secret",
      endpoint: "https://api.example/events",
      fetch: (() => {
        throw new Error("synchronous transport failure");
      }) as typeof fetch,
    });
    const server = createServer((req, res) => {
      tracker.trackNodeRequest(req, res);
      res.statusCode = 206;
      res.setHeader("x-application-result", "unchanged");
      res.end("partial application response");
    });
    servers.push(server);
    server.listen(0);
    await once(server, "listening");

    const response = await request(server);

    expect(response.status).toBe(206);
    expect(response.headers.get("x-application-result")).toBe("unchanged");
    expect(await response.text()).toBe("partial application response");
    await expect(tracker.flush()).resolves.toBeUndefined();
  });

  it("fails open for failed, timed-out, saturated, invalid-matcher, and shutdown-flush delivery", async () => {
    let calls = 0;
    const tracker = createCrawlerTracker({ credential: "secret", endpoint: "https://api.example/events", timeoutMs: 5, maxPending: 1, matcherUrl: "https://api.example/matcher", fetch: async (url) => {
      calls += 1;
      if (String(url).includes("matcher")) return new Response(JSON.stringify({ nope: true }), { status: 200 });
      return new Promise<Response>(() => undefined);
    } });
    const server = await serve(tracker);
    const first = await request(server);
    const second = await request(server);
    expect(first.status).toBe(200);
    expect(second.status).toBe(200);
    expect(first.headers.get("x-application-result")).toBe("unchanged");
    expect(second.headers.get("x-application-result")).toBe("unchanged");
    expect(await first.text()).toBe("normal response");
    expect(await second.text()).toBe("normal response");
    await expect(tracker.refreshMatcher()).resolves.toBe(false);
    await tracker.flush(1);
    expect(calls).toBeGreaterThanOrEqual(1);
  });
});
