import { useState } from "react";
import { Area, AreaChart, Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { useChart } from "./api";
import { Select } from "./Select";
import { axisByUnit, byUnit } from "./format";
import { CHROME, useTheme } from "./theme";
import type { Chart, Series } from "./types";

// A single-label series is keyed by its value alone ("aws"), so it shares the entity colour the rest
// of the app uses; a compound one ("aws · Spot") is its own entity.
export const seriesKey = (chart: Chart, s: Series) => chart.legend.map((l) => s.labels[l] ?? "none").join(" · ") || "value";

export function toRows(chart: Chart, series: Series[]) {
  const byTime = new Map<number, Record<string, number>>();
  for (const s of series) {
    const k = seriesKey(chart, s);
    for (const [t, v] of s.points) {
      const row = byTime.get(t) ?? { t };
      row[k] = v;
      byTime.set(t, row);
    }
  }
  return [...byTime.values()].sort((a, b) => a.t - b.t);
}

// fillGrid puts a row at every step of the window, each key 0 where it has no point.
function fillGrid(rows: Record<string, number>[], keys: string[], start: number, end: number, step: number) {
  if (step <= 0) return rows;
  const at = new Map(rows.map((r) => [r.t, r]));
  const out = rows.filter((r) => r.t < start);
  for (let t = start; t <= end; t += step) {
    const r: Record<string, number> = { ...at.get(t), t };
    for (const k of keys) r[k] ??= 0;
    out.push(r);
  }
  return out;
}

// A provider series wears the provider's app-wide colour. Any other key ("aws · Spot", "H100",
// "no_pool") is coloured within its own chart, in first-seen order, so one chart never repeats a
// colour until it has more than eight series, and a series keeps its colour across refreshes.
const chartSlots = new Map<string, Map<string, number>>();
function chartSlot(chartId: string, key: string): number {
  let m = chartSlots.get(chartId);
  if (!m) chartSlots.set(chartId, (m = new Map()));
  let n = m.get(key);
  if (n === undefined) m.set(key, (n = m.size));
  return n;
}

// Info is the chart's explanation behind an ⓘ: shown on hover, on keyboard focus and on click or
// tap (a native title tooltip does none of the last two, and waits a second for the first).
function Info({ text }: { text: string }) {
  const [open, setOpen] = useState(false);
  return (
    <span className={`info ${open ? "open" : ""}`} tabIndex={0} role="button" aria-label="About this chart" aria-expanded={open}
      onClick={() => setOpen((o) => !o)} onBlur={() => setOpen(false)} onKeyDown={(e) => e.key === "Escape" && setOpen(false)}>
      ⓘ
      <span className="info-pop" role="tooltip">{text}</span>
    </span>
  );
}

// intervalLabel names a Buckets chart's interval: "1h", "15m", "6h".
function intervalLabel(sec: number): string {
  return sec % 3600 === 0 ? `${sec / 3600}h` : `${Math.round(sec / 60)}m`;
}

function timeTick(t: number, spanSec: number): string {
  const d = new Date(t * 1000);
  if (spanSec > 2 * 86400) return d.toLocaleDateString([], { month: "short", day: "numeric" });
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

interface TipProps {
  active?: boolean;
  label?: number;
  payload?: { dataKey: string; value: number; color: string }[];
}

// For a bar, label is the middle of its interval (see ChartPanel), so the tip names the interval
// and the bar's total.
// summed: whether the series add up (dollars do; peaks per provider do not, so no Total).
function Tip({ active, label, payload, unit, step, summed }: TipProps & { unit: Chart["unit"]; step?: number; summed?: boolean }) {
  if (!active || !payload?.length) return null;
  // A bar lists only what cost something in it; an empty interval shows no tip at all.
  const items = [...payload].filter((p) => !step || p.value > 0).sort((a, b) => b.value - a.value);
  if (items.length === 0) return null;
  const at = (t: number) => new Date(t * 1000).toLocaleString([], { dateStyle: "medium", timeStyle: "short" });
  const time = step ? `${at(Number(label) - step / 2)} – ${at(Number(label) + step / 2).split(", ").pop()}` : at(Number(label));
  return (
    <div className="tt">
      <div className="tt-time">{time}</div>
      {summed && items.length > 1 && (
        <div className="tt-row tt-total">Total<span className="v">{byUnit(unit, items.reduce((n, p) => n + p.value, 0))}</span></div>
      )}
      {items.map((p) => (
        <div className="tt-row" key={p.dataKey}>
          <span className="key" style={{ width: 9, height: 9, borderRadius: 2.5, background: p.color }} />
          {p.dataKey}
          <span className="v">{byUnit(unit, p.value)}</span>
        </div>
      ))}
    </div>
  );
}

const DIM_LABEL: Record<string, string> = { provider: "Provider", accelerator: "Accelerator", region: "Region", capacity_type: "Capacity type" };

// fixedKeys, when given, are series the chart always shows, at 0 when absent: the Overview's
// charts keep every provider in view, so an idle fleet reads as zero rather than "no data".
export function ChartPanel({ chart: base, range, provider, height = 220, fixedKeys }: { chart: Chart; range: string; provider: string; height?: number; fixedKeys?: string[] }) {
  const [by, setBy] = useState(base.dims?.[0] ?? "");
  const { data, error, loading } = useChart(base.id, range, provider, by);
  // A breakdown's legend is the dimension the response was computed for, so the keys always match
  // the series shown, even while a new choice loads.
  const chart = base.dims ? { ...base, legend: data?.chart.legend ?? [by] } : base;
  const { mode, color: providerColor, slot } = useTheme();
  const c = CHROME[mode];
  const byProvider = chart.legend.length === 1 && chart.legend[0] === "provider";
  const color = (k: string) => (byProvider ? providerColor(k) : slot(chartSlot(chart.id, k)));
  const [hidden, setHidden] = useState<Set<string>>(new Set());

  const series = data?.series ?? [];
  const keys = [...new Set([...(fixedKeys ?? []), ...series.map((s) => seriesKey(chart, s))])].sort();
  if (!byProvider) keys.forEach((k) => chartSlot(chart.id, k));
  const rows = fixedKeys && data ? fillGrid(toRows(chart, series), keys, data.start, data.end, data.step) : toRows(chart, series);
  // The axis spans the window asked for, so a series that stopped early leaves the rest of the
  // chart empty rather than ending it at its last point.
  const span = data ? data.end - data.start : 0;
  // Ticks across the whole window: the chart library would otherwise place them only around the
  // data, leaving a quiet stretch unlabelled.
  const ticks = data ? Array.from({ length: 6 }, (_, i) => Math.round(data.start + (i * span) / 5)) : undefined;
  // An amount per interval (dollars, launches, outcomes) adds up across the window; a level's peaks do not.
  const summed = !!chart.buckets && !chart.level;
  const total = (k: string) => series.filter((s) => seriesKey(chart, s) === k).reduce((n, s) => n + s.points.reduce((m, p) => m + p[1], 0), 0);
  const peak = (k: string) => Math.max(0, ...series.filter((s) => seriesKey(chart, s) === k).flatMap((s) => s.points.map((p) => p[1])));
  // Per-interval legends summarise the window: dollars add up, a count's interval peaks do not,
  // so those show the highest. The latest bar alone is 0 whenever nothing runs now.
  const grand = () => keys.reduce((n, k) => n + total(k), 0);
  // The header: the window's total.
  const headline = () => byUnit(chart.unit, grand());
  const latest = (k: string) => {
    if (summed) return total(k);
    if (chart.buckets) return peak(k);
    for (let i = rows.length - 1; i >= 0; i--) if (rows[i][k] !== undefined) return rows[i][k];
    return undefined;
  };
  // Clicking a legend entry isolates it; clicking it again shows everything.
  const toggle = (k: string) =>
    setHidden((h) => (h.size === keys.length - 1 && !h.has(k) ? new Set() : new Set(keys.filter((x) => x !== k))));
  // A fixed key with no data stays in the legend but is not drawn: stacked, its line would trace
  // the total of the series beneath it and read as theirs.
  const drawn = new Set(series.map((s) => seriesKey(chart, s)));
  // A series measured only a few times draws its points as dots: a line needs two neighbours, so a
  // lone sample (one Pod started all week) would otherwise be invisible.
  const sparse = (k: string) => rows.filter((r) => r[k] !== undefined).length <= 3;
  const visible = keys.filter((k) => !hidden.has(k) && drawn.has(k));

  // Per-interval charts are bars: in a stacked area each line sits at the running total, so the
  // top series reads as the largest whatever its own share.
  const bars = chart.buckets;
  let body;
  if (error) body = <div className="chart-msg error" style={{ height }}>Query failed: {error}</div>;
  else if (loading && !data) body = <div className="chart-msg" style={{ height }}>Loading…</div>;
  // Same height as a drawn plot, so every chart card on a page has one shape, data or not.
  else if (keys.length === 0) body = <div className="chart-msg" style={{ height }}>No data in this range</div>;
  else {
    const common = { data: rows, margin: { top: 6, right: 8, bottom: 0, left: 0 } };
    const chrome = [
      <CartesianGrid key="g" stroke={c.grid} strokeDasharray="3 4" vertical={false} />,
      <XAxis key="x" dataKey="t" type="number" domain={data ? [data.start, data.end] : ["dataMin", "dataMax"]} ticks={ticks} scale="time" tickFormatter={(t) => timeTick(t, span)}
        stroke={c.axis} tickLine={false} tick={{ fill: c.tick, fontSize: 11 }} tickMargin={6} minTickGap={48} />,
      <YAxis key="y" width={52} axisLine={false} tickLine={false} tick={{ fill: c.tick, fontSize: 11 }}
        tickFormatter={(v) => axisByUnit(chart.unit, v)} domain={[0, "auto"]} />,
      bars
        ? <Tooltip key="tt" cursor={false} content={<Tip unit={chart.unit} step={data?.step} summed={summed} />} isAnimationActive={false} />
        : <Tooltip key="tt" cursor={{ stroke: c.cursor, strokeWidth: 1 }} content={<Tip unit={chart.unit} />} isAnimationActive={false} />,
    ];
    body = (
      <div className={`chart-plot ${loading ? "stale" : ""}`}>
        <ResponsiveContainer width="100%" height={height}>
          {bars ? (
            // Each point is the end of its interval, so its bar is drawn over the interval itself.
            <BarChart {...common} data={rows.map((r) => ({ ...r, t: r.t - (data?.step ?? 0) / 2 }))} barCategoryGap="12%">
              {chrome}
              {visible.map((k) => (
                <Bar key={k} dataKey={k} stackId="1" fill={color(k)} stroke={c.surface} strokeWidth={1} isAnimationActive={false}
                  radius={k === visible[visible.length - 1] ? [3, 3, 0, 0] : 0} />
              ))}
            </BarChart>
          ) : chart.stacked ? (
            <AreaChart {...common}>
              {chrome}
              {visible.map((k) => (
                <Area key={k} type="monotone" dataKey={k} stackId="1" stroke={color(k)} fill={color(k)} fillOpacity={0.12}
                  strokeWidth={2} dot={false} activeDot={{ r: 4, stroke: c.surface, strokeWidth: 2 }} isAnimationActive={false} />
              ))}
            </AreaChart>
          ) : (
            <LineChart {...common}>
              {chrome}
              {visible.map((k) => (
                <Line key={k} type="monotone" dataKey={k} stroke={color(k)} strokeWidth={2} dot={sparse(k) ? { r: 3, fill: color(k), strokeWidth: 0 } : false}
                  activeDot={{ r: 4, stroke: c.surface, strokeWidth: 2 }} isAnimationActive={false} />
              ))}
            </LineChart>
          )}
        </ResponsiveContainer>
      </div>
    );
  }

  return (
    <section className="card chart-card">
      <header className="card-head">
        <div style={{ minWidth: 0 }}>
          <h3 className="chart-title">
            {chart.title}
            <Info text={chart.buckets && data ? `${chart.description} Each point is one ${intervalLabel(data.step)} interval.` : chart.description} />
          </h3>
          {chart.source && <div className="chart-source mono">{chart.source}</div>}
        </div>
        {summed && keys.length > 0 && !error && <span className="chart-total num">{headline()}</span>}
        {base.dims && (
          <Select label="Break down by" value={by} onChange={(v) => { setBy(v); setHidden(new Set()); }}
            options={base.dims.map((d) => ({ value: d, label: DIM_LABEL[d] ?? d }))} />
        )}
      </header>
      <div className="card-body">
        {body}
        {/* The legend always takes its space, even empty, so cards in different rows line up. */}
        <ul className="legend">
        {keys.length > 0 && !error &&
            keys.map((k) => {
              const v = latest(k);
              return (
                <li key={k}>
                  <button className={hidden.has(k) ? "off" : ""} onClick={() => toggle(k)} aria-pressed={!hidden.has(k)}>
                    <span className={`key ${bars ? "box" : ""}`} style={{ background: color(k) }} aria-hidden />
                    {k}
                    {v !== undefined && <span className="v">{byUnit(chart.unit, v)}</span>}
                  </button>
                </li>
              );
            })}
        </ul>
      </div>
    </section>
  );
}
