import { createContext, useCallback, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import type { ChartResponse, Config, Snapshot } from "./types";

async function getJSON<T>(url: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(url, { signal });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error((body as { error?: string }).error ?? `${res.status} ${res.statusText}`);
  return body as T;
}

export const fetchChart = (id: string, range: string, provider: string, by: string, signal?: AbortSignal) => {
  const q = new URLSearchParams({ range });
  if (provider) q.set("provider", provider);
  if (by) q.set("by", by);
  return getJSON<ChartResponse>(`/api/charts/${encodeURIComponent(id)}?${q}`, signal);
};

// The refresh choices, Grafana-style. 0 is Off: the page holds still until the reader changes it.
export const REFRESH_OPTIONS = [0, 10_000, 30_000, 60_000];
const DEFAULT_REFRESH_MS = 30_000;

function savedRefresh(): number {
  const v = Number(localStorage.getItem("nebula-refresh"));
  return REFRESH_OPTIONS.includes(v) && localStorage.getItem("nebula-refresh") !== null ? v : DEFAULT_REFRESH_MS;
}

interface Live {
  config: Config | null;
  state: Snapshot | null;
  error: string | null;
  refreshMs: number;
  setRefreshMs: (ms: number) => void;
}

const LiveContext = createContext<Live>({ config: null, state: null, error: null, refreshMs: DEFAULT_REFRESH_MS, setRefreshMs: () => {} });

// When the last successful /api/state landed, in ms. Its own context, so the "updated Ns ago" clock
// ticks without re-rendering every page that reads the snapshot.
const FreshContext = createContext<number | null>(null);

// generatedAt changes on every response; anything else changing means the fleet did.
const sameFleet = (a: string, b: string) =>
  a.replace(/"generatedAt":"[^"]*"/, "") === b.replace(/"generatedAt":"[^"]*"/, "");

// LiveProvider polls once for the whole app, so switching pages never refetches or double-polls.
// A poll that returns the same fleet re-renders nothing, and a hidden tab does not poll at all.
export function LiveProvider({ children }: { children: ReactNode }) {
  const [config, setConfig] = useState<Config | null>(null);
  const [state, setState] = useState<Snapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [updatedAt, setUpdatedAt] = useState<number | null>(null);
  const [refreshMs, setRefresh] = useState(savedRefresh);
  const last = useRef("");

  const setRefreshMs = useCallback((ms: number) => {
    localStorage.setItem("nebula-refresh", String(ms));
    setRefresh(ms);
  }, []);

  useEffect(() => {
    getJSON<Config>("/api/config").then(setConfig).catch((e: Error) => setError(e.message));
  }, []);

  useEffect(() => {
    let stopped = false;
    const poll = async () => {
      try {
        const res = await fetch("/api/state");
        const text = await res.text();
        if (!res.ok) throw new Error((JSON.parse(text || "{}") as { error?: string }).error ?? `${res.status} ${res.statusText}`);
        if (stopped) return;
        if (!sameFleet(text, last.current)) {
          last.current = text;
          setState(JSON.parse(text) as Snapshot);
        }
        setError(null);
        setUpdatedAt(Date.now());
      } catch (e) {
        if (!stopped) setError((e as Error).message);
      }
    };
    poll();
    let t: ReturnType<typeof setInterval> | undefined;
    const arm = () => {
      clearInterval(t);
      if (refreshMs > 0 && document.visibilityState === "visible") t = setInterval(poll, refreshMs);
    };
    const onVisible = () => {
      if (document.visibilityState === "visible" && refreshMs > 0) poll();
      arm();
    };
    arm();
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      stopped = true;
      clearInterval(t);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [refreshMs]);

  return (
    <LiveContext.Provider value={{ config, state, error, refreshMs, setRefreshMs }}>
      <FreshContext.Provider value={updatedAt}>{children}</FreshContext.Provider>
    </LiveContext.Provider>
  );
}

export const useFreshness = () => useContext(FreshContext);

export const useLive = () => useContext(LiveContext);

// useNow re-renders every interval, for ages that tick between polls.
export function useNow(ms = 1000): number {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), ms);
    return () => clearInterval(t);
  }, [ms]);
  return now;
}

const CHART_POLL_MS = 30_000;

// rangeMs reads a chart range ("30m", "24h", "7d"); an unknown one reads as 0.
function rangeMs(range: string): number {
  const m = /^(\d+)([mhd])$/.exec(range);
  return m ? Number(m[1]) * { m: 60_000, h: 3_600_000, d: 86_400_000 }[m[2] as "m" | "h" | "d"] : 0;
}

export function useChart(id: string, range: string, provider: string, by = "") {
  const [data, setData] = useState<ChartResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const ctrl = useRef<AbortController | null>(null);

  const load = useCallback(() => {
    ctrl.current?.abort();
    const c = new AbortController();
    ctrl.current = c;
    fetchChart(id, range, provider, by, c.signal)
      .then((d) => {
        setData(d);
        setError(null);
      })
      .catch((e: Error) => {
        if (e.name !== "AbortError") setError(e.message);
      })
      .finally(() => !c.signal.aborted && setLoading(false));
  }, [id, range, provider, by]);

  const { refreshMs } = useContext(LiveContext);
  useEffect(() => {
    setLoading(true);
    load();
    // Charts follow the page's refresh choice, but never faster than 30s (a range query moves only
    // as often as the scrape), nor than a 288th of the range: a 7d chart's newest 6h bar barely
    // moves in a minute, and re-asking costs its full query. A hidden tab does not query.
    const every = refreshMs > 0 ? Math.max(refreshMs, CHART_POLL_MS, rangeMs(range) / 288) : 0;
    const t = every ? setInterval(() => document.visibilityState === "visible" && load(), every) : undefined;
    return () => {
      clearInterval(t);
      ctrl.current?.abort();
    };
  }, [load, refreshMs, range]);

  // A partial response (cost history still loading after a restart) is asked for again soon,
  // whatever the refresh choice, so a short total never stands for long.
  useEffect(() => {
    if (!data?.partial) return;
    const t = setTimeout(load, 15_000);
    return () => clearTimeout(t);
  }, [data, load]);

  return { data, error, loading };
}
