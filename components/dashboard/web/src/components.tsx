import { Fragment, useEffect, useRef, useState, type MouseEvent as ReactMouseEvent, type ReactNode } from "react";
import { IconAlert, IconCheck, IconChevron, IconCopy, IconDot, IconError, IconTable, IconWaiting } from "./icons";
import { PROVIDER_LOGOS } from "./logos";
import { useTheme } from "./theme";

// progress is a normal step still under way (Provisioning): not a status colour, so
// it can never be read as a warning.
export type Tone = "good" | "warning" | "critical" | "neutral" | "progress";

const TONE_ICON: Record<Tone, (p: { size?: number }) => ReactNode> = {
  good: IconCheck,
  warning: IconAlert,
  critical: IconError,
  neutral: IconDot,
  progress: IconWaiting,
};

// Status is the only place status colours appear, and never by colour alone: an icon and a word
// carry it too.
export function Status({ tone, children, title }: { tone: Tone; children: ReactNode; title?: string }) {
  const I = TONE_ICON[tone];
  return (
    <span className={`pill pill-${tone}`} title={title}>
      <I size={13} />
      {children}
    </span>
  );
}

export const ToneIcon = ({ tone, size = 16 }: { tone: Tone; size?: number }) => {
  const I = TONE_ICON[tone];
  return (
    <span className={`tone-${tone}`} style={{ display: "inline-flex" }}>
      <I size={size} />
    </span>
  );
};

const STATUS_TONES: Record<string, Tone> = {
  Provisioning: "progress",
  Allocated: "good",
  // Winding down, not in progress: grey, as the status bars draw it.
  Terminating: "neutral",
  Reclaimed: "neutral",
  Failed: "critical",
};

export const StatusBadge = ({ status }: { status: string }) => <Status tone={STATUS_TONES[status] ?? "neutral"}>{status}</Status>;

// Tag names an entity with its colour on the swatch beside it, never on the text.
export function Tag({ name, colorKey }: { name: string; colorKey?: string }) {
  const { color } = useTheme();
  return (
    <span className="tag">
      <span className="tag-dot" style={{ background: color(colorKey ?? name) }} aria-hidden />
      {name}
    </span>
  );
}

// ProviderMark is a provider's logo tile (see logos.ts), or for a provider we have no mark for, its
// initial on its identity colour. Decorative: the provider's name is always written beside it.
export function ProviderMark({ name, size = 16 }: { name: string; size?: number }) {
  const { color } = useTheme();
  const logo = PROVIDER_LOGOS[name];
  const style = { width: size, height: size, borderRadius: Math.round(size * 0.26) };
  if (logo)
    return (
      <span className={`mark ${logo.bleed ? "bleed" : ""}`} style={style} title={logo.title} aria-hidden>
        <img src={logo.src} alt="" />
      </span>
    );
  return (
    <span className="mark letter" style={{ ...style, background: color(name), fontSize: size * 0.48 }} aria-hidden>
      {name.slice(0, 1)}
    </span>
  );
}

export const Avatar = ({ name }: { name: string }) => <ProviderMark name={name} size={36} />;

// ProviderName is how a provider appears in prose and tables: its mark, then its name.
export const ProviderName = ({ name }: { name: string }) => (
  <span className="tag"><ProviderMark name={name} />{name}</span>
);

export function Card({ title, subtitle, actions, children, flush, className }: {
  title?: ReactNode; subtitle?: ReactNode; actions?: ReactNode; children: ReactNode; flush?: boolean; className?: string;
}) {
  return (
    <section className={`card ${className ?? ""}`}>
      {(title || actions) && (
        <header className="card-head">
          <div>
            {title && <h3>{title}</h3>}
            {subtitle && <p>{subtitle}</p>}
          </div>
          {actions}
        </header>
      )}
      <div className={`card-body ${flush ? "flush" : ""}`}>{children}</div>
    </section>
  );
}

export function Stat({ label, icon, value, of, sub, wide }: { label: string; icon?: ReactNode; value: ReactNode; of?: ReactNode; sub?: ReactNode; wide?: boolean }) {
  return (
    <div className={`card stat ${wide ? "wide" : ""}`}>
      <div className="stat-label">{icon}{label}</div>
      <div className="stat-value">
        {value}
        {of !== undefined && <span className="of"> / {of}</span>}
      </div>
      <div className="stat-sub">{sub}</div>
    </div>
  );
}

export function Empty({ title, children, icon }: { title?: string; children?: ReactNode; icon?: ReactNode }) {
  return (
    <div className="empty">
      {icon && <div className="empty-icon">{icon}</div>}
      {title && <div className="empty-title">{title}</div>}
      {children && <div>{children}</div>}
    </div>
  );
}

// meta is a line of short facts under the title ("3 pools", "3 ready"), joined by dots: the page's
// state at a glance, before the table.
export function PageHeader({ title, description, meta, children }: {
  title: string; description?: ReactNode; meta?: ReactNode[]; children?: ReactNode;
}) {
  const facts = (meta ?? []).filter((m) => m !== null && m !== undefined && m !== false && m !== "");
  return (
    <div className="page-head">
      <div>
        <h2>{title}</h2>
        {facts.length > 0 && (
          <div className="page-meta">
            {facts.map((m, i) => <span key={i}>{m}</span>)}
          </div>
        )}
        {description && <p>{description}</p>}
      </div>
      {children && <div className="page-actions">{children}</div>}
    </div>
  );
}

export interface BarItem {
  key: string;
  label?: ReactNode;
  value: number;
  display: ReactNode;
  sub?: ReactNode;
}

// RankedBars draws one bar per item on a shared scale, value at the tip: bar length is the value,
// never the sub line. colorBy "key" is for entities with an identity colour (providers); anything
// else is one series, so one colour.
export function RankedBars({ items, colorBy = "key" }: { items: BarItem[]; colorBy?: "key" | "accent" }) {
  const { color } = useTheme();
  const max = Math.max(...items.map((i) => i.value), 0);
  if (items.length === 0) return <div className="faint small">Nothing running.</div>;
  return (
    <div className="bars">
      {items.map((i) => (
        <div className="bar-row" key={i.key}>
          <div className="bar-name">{i.label ?? (colorBy === "key" ? <Tag name={i.key} /> : i.key)}</div>
          <div className="bar-track">
            {/* No bar for a zero: a sliver would read as "a little" rather than "none". */}
            {i.value > 0 && max > 0 && (
              <div className="bar-fill" style={{
                width: `${(i.value / max) * 100}%`,
                background: colorBy === "accent" ? "var(--accent)" : color(i.key),
              }} />
            )}
          </div>
          <div className="bar-value">
            {i.display}
            {i.sub && <div className="faint">{i.sub}</div>}
          </div>
        </div>
      ))}
    </div>
  );
}

export interface Segment {
  key: string;
  value: number;
  color: string;
  label?: string;
}

// SegmentedBar splits one whole into parts. A part at zero draws nothing; the legend names every
// part, zero included, so nothing is read from colour alone.
export function SegmentedBar({ parts, format = String, compact }: { parts: Segment[]; format?: (n: number) => string; compact?: boolean }) {
  const total = parts.reduce((s, p) => s + p.value, 0);
  return (
    <div>
      <div className="seg" role="img" aria-label={parts.map((p) => `${p.label ?? p.key} ${format(p.value)}`).join(", ")}>
        {total > 0 && parts.filter((p) => p.value > 0).map((p) => (
          <span key={p.key} style={{ width: `${(p.value / total) * 100}%`, background: p.color }} title={`${p.label ?? p.key}: ${format(p.value)}`} />
        ))}
      </div>
      {/* compact lists only the parts that have something, for a tile where every zero is noise. */}
      <div className={`seg-legend ${compact ? "compact" : ""}`}>
        {parts.filter((p) => !compact || p.value > 0).map((p) => (
          <span key={p.key} className="tag">
            <span className="tag-dot" style={{ background: p.color }} aria-hidden />
            {p.label ?? p.key}
            <span className="v">{format(p.value)}</span>
          </span>
        ))}
      </div>
    </div>
  );
}

export interface Column<T> {
  key: string;
  label: string;
  render: (row: T) => ReactNode;
  // sort returns a comparable value; a column without it is not sortable.
  sort?: (row: T) => string | number;
  align?: "right";
  // hide drops the column on narrow screens: "md" below 1100px, "sm" below 700px. Keep what it
  // shows in the row's detail panel, so nothing becomes unreachable.
  hide?: "lg" | "md" | "sm";
}

// DataTable sorts client-side and optionally expands a row into a detail panel. With pageSize it
// pages, AFTER sorting, so "most expensive first" means across every row, not within one page.
// resetKey is the caller's filter state: when it changes the view goes back to page one.
// onOpen, in place of detail, opens a row elsewhere (a sheet); selected marks the one open.
export function DataTable<T>({ rows, columns, rowKey, detail, onOpen, selected, initialSort, empty, pageSize, resetKey }: {
  rows: T[];
  columns: Column<T>[];
  rowKey: (row: T) => string;
  detail?: (row: T) => ReactNode;
  onOpen?: (row: T) => void;
  selected?: string | null;
  initialSort?: { key: string; desc: boolean };
  empty?: ReactNode;
  pageSize?: number;
  resetKey?: string;
}) {
  const [sort, setSort] = useState(initialSort ?? null);
  const [open, setOpen] = useState<string | null>(null);
  const [page, setPage] = useState(0);
  useEffect(() => setPage(0), [resetKey, sort?.key, sort?.desc]);
  // Which edges have more table past them, so a sideways-scrolling table shows that it scrolls.
  const wrap = useRef<HTMLDivElement>(null);
  const [edges, setEdges] = useState({ left: false, right: false });
  const measure = () => {
    const el = wrap.current;
    if (!el) return;
    const left = el.scrollLeft > 1;
    const right = el.scrollLeft + el.clientWidth < el.scrollWidth - 1;
    setEdges((e) => (e.left === left && e.right === right ? e : { left, right }));
  };
  useEffect(() => {
    measure();
    window.addEventListener("resize", measure);
    return () => window.removeEventListener("resize", measure);
  });
  const col = columns.find((c) => c.key === sort?.key);
  const sorted = col?.sort
    ? [...rows].sort((a, b) => {
        const x = col.sort!(a);
        const y = col.sort!(b);
        const r = x < y ? -1 : x > y ? 1 : 0;
        return sort!.desc ? -r : r;
      })
    : rows;

  if (rows.length === 0) return <Empty icon={<IconTable size={20} />}>{empty ?? "Nothing here."}</Empty>;
  const pages = pageSize ? Math.max(1, Math.ceil(sorted.length / pageSize)) : 1;
  // A poll can shrink the list under the reader; clamp rather than show an empty last page.
  const at = Math.min(page, pages - 1);
  const shown = pageSize ? sorted.slice(at * pageSize, (at + 1) * pageSize) : sorted;
  return (
    <>
    <div className={`table-scroll ${edges.left ? "more-left" : ""} ${edges.right ? "more-right" : ""}`}>
    <div className="table-wrap" ref={wrap} onScroll={measure}>
      <table>
        <thead>
          <tr>
            {detail && <th style={{ width: 28 }} />}
            {columns.map((c) => (
              <th key={c.key} className={`${c.sort ? "sortable" : ""} ${c.align === "right" ? "right" : ""} ${c.hide ? `hide-${c.hide}` : ""}`}
                aria-sort={sort?.key === c.key ? (sort.desc ? "descending" : "ascending") : undefined}
                onClick={() => c.sort && setSort((s) => ({ key: c.key, desc: s?.key === c.key ? !s.desc : false }))}>
                {c.label}
                {sort?.key === c.key && <span className="arrow">{sort.desc ? "↓" : "↑"}</span>}
              </th>
            ))}
            {onOpen && <th style={{ width: 36 }} />}
          </tr>
        </thead>
        <tbody>
          {shown.map((r) => {
            const k = rowKey(r);
            const isOpen = open === k;
            return (
              <Fragment key={k}>
                <tr className={`${detail || onOpen ? "clickable" : ""} ${selected === k ? "selected" : ""}`}
                  onClick={() => (onOpen ? onOpen(r) : detail && setOpen(isOpen ? null : k))}>
                  {detail && (
                    <td style={{ paddingRight: 0 }}>
                      <span className={`expander ${isOpen ? "open" : ""}`}><IconChevron size={14} /></span>
                    </td>
                  )}
                  {columns.map((c) => (
                    <td key={c.key} className={`${c.align === "right" ? "right num" : ""} ${c.hide ? `hide-${c.hide}` : ""}`}>{c.render(r)}</td>
                  ))}
                  {onOpen && <td className="open-cell"><IconChevron size={14} /></td>}
                </tr>
                {detail && isOpen && (
                  <tr className="detail-row">
                    <td colSpan={columns.length + 1}>{detail(r)}</td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </table>
    </div>
    </div>
    {pageSize && sorted.length > pageSize && (
      <div className="pager">
        <span className="faint num">
          {(at * pageSize + 1).toLocaleString()}–{Math.min(sorted.length, (at + 1) * pageSize).toLocaleString()} of {sorted.length.toLocaleString()}
        </span>
        <div className="pager-btns">
          <button className="icon-btn" onClick={() => setPage(at - 1)} disabled={at === 0} aria-label="Previous page">‹</button>
          <span className="faint num">{at + 1} / {pages}</span>
          <button className="icon-btn" onClick={() => setPage(at + 1)} disabled={at >= pages - 1} aria-label="Next page">›</button>
        </div>
      </div>
    )}
    </>
  );
}

// Copyable is an identifier shown as plain monospace text with a copy button: IDs are long, and
// what a reader does with one is paste it into kubectl or a provider console.
export function Copyable({ value }: { value: string }) {
  const [done, setDone] = useState(false);
  if (!value) return null;
  const copy = (e: ReactMouseEvent) => {
    e.stopPropagation();
    void navigator.clipboard?.writeText(value).then(() => {
      setDone(true);
      setTimeout(() => setDone(false), 1200);
    });
  };
  return (
    <span className="copyable">
      <span className="mono copy-text">{value}</span>
      <button className="copy-btn" onClick={copy} title={done ? "Copied" : "Copy"} aria-label={`Copy ${value}`}>
        {done ? <IconCheck size={13} /> : <IconCopy size={13} />}
      </button>
    </span>
  );
}

// SheetSection is one titled group of facts in a sheet, set apart by a hairline rather than a box.
// A fact with no value is left out.
export function SheetSection({ title, items }: { title: string; items: [string, ReactNode][] }) {
  return (
    <section className="ssec">
      <h4 className="ssec-title">{title}</h4>
      <KV items={items.filter(([, v]) => v !== null && v !== undefined && v !== "")} />
    </section>
  );
}

// DetailSection is one titled group of facts in a row's detail panel. A fact with no value is left
// out rather than shown as an empty row; wide spans the panel, for long identifiers.
export function DetailSection({ title, items, wide }: { title: string; items: [string, ReactNode][]; wide?: boolean }) {
  return (
    <section className={`dsec ${wide ? "wide" : ""}`}>
      <h4 className="dsec-title">{title}</h4>
      <KV items={items.filter(([, v]) => v !== null && v !== undefined && v !== "")} />
    </section>
  );
}

export function KV({ items }: { items: [string, ReactNode][] }) {
  return (
    <dl className="kv">
      {items.map(([k, v]) => (
        <Fragment key={k}>
          <dt>{k}</dt>
          <dd>{v}</dd>
        </Fragment>
      ))}
    </dl>
  );
}

// Tabs are a row of exclusive views with an underline on the chosen one; a count follows each
// label, and a tab with nothing in it is dimmed rather than hidden, so the set never shifts.
// dot is an option's status colour (a status's).
export function Tabs<T extends string>({ options, value, onChange }: {
  options: { value: T; label: ReactNode; n?: number; dot?: string }[]; value: T; onChange: (v: T) => void;
}) {
  return (
    <div className="tabs" role="tablist">
      {options.map((o) => (
        <Fragment key={o.value}>
          <button role="tab" aria-selected={o.value === value}
            className={`tab ${o.value === value ? "active" : ""} ${o.n === 0 ? "is-empty" : ""}`} onClick={() => onChange(o.value)}>
            {o.dot && <span className="tab-dot" style={{ background: o.dot }} />}
            <span className="tab-label">{o.label}</span>
            {o.n !== undefined && <span className="tab-n">{o.n}</span>}
          </button>
        </Fragment>
      ))}
    </div>
  );
}

export function Chips<T extends string>({ options, value, onChange }: {
  options: { value: T; label: ReactNode; n?: number }[]; value: T; onChange: (v: T) => void;
}) {
  return (
    <div className="chips" role="group">
      {options.map((o) => (
        <button key={o.value} className={`chip ${o.value === value ? "active" : ""}`} onClick={() => onChange(o.value)} aria-pressed={o.value === value}>
          {o.label}
          {o.n !== undefined && <span className="n">{o.n}</span>}
        </button>
      ))}
    </div>
  );
}
