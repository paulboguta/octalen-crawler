import { createHmac, timingSafeEqual } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";

export const CRAWLER_CONTRACT_VERSION = "2026-06-1" as const;
export const CRAWLER_SDK_VERSION = "0.1.0" as const;

export type MatcherRule = {
  id: string;
  pattern: string;
};

export type Matcher = {
  version: string;
  rules: MatcherRule[];
};

export type TrackerOptions = {
  /** One-time Website Property credential from Octalen; sent only as Bearer auth. */
  credential: string;
  /** Private Octalen ingestion endpoint, e.g. https://api.octalen.com/crawler/events. */
  endpoint: string;
  /** Optional matcher endpoint; refreshes are best-effort and never block traffic. */
  matcherUrl?: string;
  matcher?: Matcher;
  /** Background matcher refresh cadence. Values below one minute are clamped. */
  matcherRefreshIntervalMs?: number;
  timeoutMs?: number;
  maxPending?: number;
  fetch?: typeof globalThis.fetch;
};

export type CrawlerTracker = {
  /** Attach after routing, before response completion. Never changes the response. */
  trackNodeRequest(request: IncomingMessage, response: ServerResponse): void;
  /** Best-effort matcher refresh; rejects invalid matcher payloads. */
  refreshMatcher(): Promise<boolean>;
  /** Wait for the bounded in-flight delivery set during graceful shutdown. */
  flush(timeoutMs?: number): Promise<void>;
  pending(): number;
};

export type ConnectMiddleware = (
  request: IncomingMessage,
  response: ServerResponse,
  next: (error?: unknown) => void,
) => void;

const DEFAULT_MATCHER: Matcher = {
  version: CRAWLER_CONTRACT_VERSION,
  rules: [
    { id: "openai-gptbot", pattern: "GPTBot" },
    { id: "openai-searchbot", pattern: "OAI-SearchBot" },
    { id: "anthropic-claudebot", pattern: "ClaudeBot" },
    { id: "perplexitybot", pattern: "PerplexityBot" },
    { id: "google-extended", pattern: "Google-Extended" },
    { id: "google-other", pattern: "GoogleOther" },
  ],
};

function host(value: string | undefined): string | null {
  if (!value) return null;
  const candidate = value.trim().toLowerCase().replace(/\.$/, "");
  const withoutPort = candidate.startsWith("[") ? candidate : candidate.replace(/:\d+$/, "");
  return /^[a-z0-9.-]{1,253}$/.test(withoutPort) ? withoutPort : null;
}

function pathname(value: string | undefined): string | null {
  if (!value) return null;
  try {
    const parsed = new URL(value, "http://octalen.invalid");
    return parsed.pathname.startsWith("/") && parsed.pathname.length <= 2_048 ? parsed.pathname : null;
  } catch {
    return null;
  }
}

function outcome(status: number): "success" | "blocked" | "error" {
  if (status >= 200 && status < 400) return "success";
  if (status === 401 || status === 403 || status === 429) return "blocked";
  return "error";
}

function matcherFrom(value: unknown): Matcher | null {
  if (!value || typeof value !== "object") return null;
  const candidate = value as { version?: unknown; rules?: unknown };
  if (typeof candidate.version !== "string" || candidate.version.length > 80 || !Array.isArray(candidate.rules)) return null;
  const rules = candidate.rules
    .filter((rule): rule is { id: unknown; pattern: unknown } => Boolean(rule && typeof rule === "object"))
    .map((rule) => ({ id: typeof rule.id === "string" ? rule.id : "", pattern: typeof rule.pattern === "string" ? rule.pattern : "" }))
    .filter((rule) => rule.id.length > 0 && rule.id.length <= 80 && rule.pattern.length > 0 && rule.pattern.length <= 200);
  return rules.length ? { version: candidate.version, rules } : null;
}

function verifyMatcherSignature(
  body: string,
  header: string | null,
  credential: string,
): boolean {
  const match = header?.match(/^v1=([a-f0-9]{64})$/i);
  if (!match) return false;
  const expected = createHmac("sha256", credential).update(body).digest();
  const received = Buffer.from(match[1]!, "hex");
  return (
    received.length === expected.length && timingSafeEqual(received, expected)
  );
}

/**
 * Framework-neutral Node HTTP tracker. It reads a user-agent only in memory
 * to choose a bundled matcher rule; that value is never queued or sent.
 */
export function createCrawlerTracker(options: TrackerOptions): CrawlerTracker {
  const fetcher = options.fetch ?? globalThis.fetch;
  const timeoutMs = Math.max(1, options.timeoutMs ?? 1_000);
  const maxPending = Math.max(1, options.maxPending ?? 32);
  let matcher = matcherFrom(options.matcher) ?? DEFAULT_MATCHER;
  const pending = new Set<Promise<void>>();
  let stopped = false;
  let refreshInFlight: Promise<boolean> | null = null;

  const dispatch = (payload: Record<string, unknown>) => {
    if (pending.size >= maxPending) return;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), timeoutMs);
    const request = Promise.resolve()
      .then(() =>
        fetcher(options.endpoint, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            authorization: `Bearer ${options.credential}`,
          },
          body: JSON.stringify(payload),
          signal: controller.signal,
        }),
      )
      .then(() => undefined)
      .catch(() => undefined)
      .finally(() => clearTimeout(timeout));
    pending.add(request);
    void request.finally(() => pending.delete(request));
  };

  const performMatcherRefresh = async (): Promise<boolean> => {
    if (!options.matcherUrl) return false;
    const controller = new AbortController();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      const response = await Promise.race([
        Promise.resolve().then(() =>
          fetcher(options.matcherUrl!, {
            headers: {
              accept: "application/json",
              authorization: `Bearer ${options.credential}`,
            },
            signal: controller.signal,
          }),
        ),
        new Promise<never>((_resolve, reject) => {
          timeout = setTimeout(() => {
            controller.abort();
            reject(new Error("Matcher refresh timed out"));
          }, timeoutMs);
        }),
      ]);
      if (!response.ok) return false;
      const body = await response.text();
      if (
        !verifyMatcherSignature(
          body,
          response.headers.get("x-octalen-matcher-signature"),
          options.credential,
        )
      ) {
        return false;
      }
      const next = matcherFrom(JSON.parse(body));
      if (!next) return false;
      matcher = next;
      return true;
    } catch {
      return false;
    } finally {
      if (timeout) clearTimeout(timeout);
    }
  };

  const refreshMatcher = (): Promise<boolean> => {
    if (stopped || !options.matcherUrl) return Promise.resolve(false);
    if (refreshInFlight) return refreshInFlight;
    const work = performMatcherRefresh().finally(() => {
      if (refreshInFlight === work) refreshInFlight = null;
    });
    refreshInFlight = work;
    return work;
  };

  const refreshInterval = options.matcherUrl
    ? setInterval(
        () => void refreshMatcher(),
        Math.max(60_000, options.matcherRefreshIntervalMs ?? 6 * 60 * 60 * 1_000),
      )
    : null;
  refreshInterval?.unref();

  return {
    trackNodeRequest(request, response) {
      const value = request.headers["user-agent"];
      const userAgent = Array.isArray(value) ? value[0] : value;
      const activeMatcher = matcher;
      const rule = userAgent
        ? activeMatcher.rules.find((candidate) =>
            userAgent.includes(candidate.pattern),
          )
        : undefined;
      const requestHost = host(request.headers.host);
      const requestPathname = pathname(request.url);
      const method = request.method === "HEAD" ? "HEAD" : request.method === "GET" ? "GET" : null;
      if (!rule || !requestHost || !requestPathname || !method) return;
      response.once("finish", () => {
        dispatch({
          version: CRAWLER_CONTRACT_VERSION,
          occurredAt: new Date().toISOString(),
          host: requestHost,
          pathname: requestPathname,
          method,
          outcome: outcome(response.statusCode),
          crawlerId: rule.id,
          matcherVersion: activeMatcher.version,
          sdkVersion: CRAWLER_SDK_VERSION,
        });
      });
    },

    refreshMatcher,

    async flush(waitMs = timeoutMs) {
      stopped = true;
      if (refreshInterval) clearInterval(refreshInterval);
      const work = Promise.allSettled([
        ...pending,
        ...(refreshInFlight ? [refreshInFlight] : []),
      ]).then(() => undefined);
      let timer: ReturnType<typeof setTimeout> | undefined;
      const timeout = new Promise<void>((resolve) => {
        timer = setTimeout(resolve, Math.max(0, waitMs));
        timer.unref?.();
      });
      try {
        await Promise.race([work, timeout]);
      } finally {
        if (timer) clearTimeout(timer);
      }
    },

    pending: () => pending.size,
  };
}

/** Adapter for Connect-compatible stacks such as Express. */
export function createConnectMiddleware(tracker: CrawlerTracker): ConnectMiddleware {
  return (request, response, next) => {
    tracker.trackNodeRequest(request, response);
    next();
  };
}
