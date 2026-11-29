import type { Unit } from "./types";

// A figure that rounds to zero prints as $0.00, never -$0.00: a minus there is rounding noise.
export function usd(v: number): string {
  const n = Math.abs(v) < 0.005 ? 0 : v;
  return (n < 0 ? "-$" : "$") + Math.abs(n).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

// Prices under $0.10/h keep four decimals: $0.0045 rounds to $0.00 at two.
export function price(v: number | null | undefined): string {
  if (v === null || v === undefined) return "$0.00";
  if (v !== 0 && Math.abs(v) < 0.1) return "$" + v.toFixed(4);
  return usd(v);
}

// A burn total names an unpriced claim: a catalog gap, so unknown rather than free.
export function burn(v: number, unpriced = 0): string {
  if (unpriced > 0) return v === 0 ? `${unpriced} unpriced` : `${usd(v)}/h + ${unpriced} unpriced`;
  return `${usd(v)}/h`;
}

export function duration(seconds: number): string {
  if (!isFinite(seconds)) return "0s";
  const s = Math.max(0, Math.round(seconds));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  if (h < 48) return `${h}h ${m % 60}m`;
  return `${Math.floor(h / 24)}d ${h % 24}h`;
}

export function age(iso: string | undefined, now: number): string {
  if (!iso) return "0s";
  return duration((now - Date.parse(iso)) / 1000);
}

export function byUnit(unit: Unit, v: number): string {
  switch (unit) {
    case "seconds":
      return v < 10 ? `${v.toFixed(2)}s` : duration(v);
    case "usd":
      return usd(v);
    case "count":
      return Math.round(v).toLocaleString("en-US");
  }
}

export function axisByUnit(unit: Unit, v: number): string {
  switch (unit) {
    case "seconds":
      return v < 10 ? `${v.toFixed(1)}s` : duration(v);
    case "usd":
      if (v >= 1000) return `$${(v / 1000).toFixed(1)}k`;
      return `$${v < 10 ? v.toFixed(2) : v.toFixed(0)}`;
    case "count":
      return v >= 1000 ? `${(v / 1000).toFixed(1)}k` : v.toFixed(0);
  }
}
