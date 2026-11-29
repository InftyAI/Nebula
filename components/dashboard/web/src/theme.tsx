import { createContext, useContext, useEffect, useState, type ReactNode } from "react";

export type Mode = "dark" | "light";

// The categorical palette, in its validated slot order: the order is what keeps adjacent series
// apart under colour-blindness, so never sort or shuffle it. Each mode is its own step of the same
// eight hues, checked against that mode's card surface (styles.css --surface).
const SERIES: Record<Mode, string[]> = {
  dark: ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"],
  light: ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
};

// Chart chrome per mode, mirrored from styles.css because SVG presentation attributes cannot
// read CSS variables.
export const CHROME: Record<Mode, { grid: string; axis: string; tick: string; surface: string; cursor: string }> = {
  dark: { grid: "#23272e", axis: "#343941", tick: "#7d848e", surface: "#15181d", cursor: "#5a616b" },
  light: { grid: "#e9ebef", axis: "#d5d9de", tick: "#8a919c", surface: "#ffffff", cursor: "#9aa1ab" },
};

// Known providers own a slot for good, so aws is the same blue on every page and in every chart.
const PROVIDER_SLOTS: Record<string, number> = { aws: 0, modal: 1, kubernetes: 2, runpod: 3 };

// Anything else gets the next free slot the first time it is seen and keeps it for the session:
// colour follows the entity, never its rank in one response.
const assigned = new Map<string, number>(Object.entries(PROVIDER_SLOTS));
function slotFor(key: string): number {
  let s = assigned.get(key);
  if (s === undefined) {
    s = assigned.size % SERIES.dark.length;
    assigned.set(key, s);
  }
  return s;
}

interface Theme {
  mode: Mode;
  toggle: () => void;
  color: (key: string) => string;
  slot: (n: number) => string;
}

const ThemeContext = createContext<Theme>({ mode: "dark", toggle: () => {}, color: () => SERIES.dark[0], slot: () => SERIES.dark[0] });

export function ThemeProvider({ children }: { children: ReactNode }) {
  const [mode, setMode] = useState<Mode>(() => {
    const saved = localStorage.getItem("nebula-theme");
    if (saved === "light" || saved === "dark") return saved;
    return window.matchMedia?.("(prefers-color-scheme: light)").matches ? "light" : "dark";
  });
  useEffect(() => {
    document.documentElement.dataset.theme = mode;
    localStorage.setItem("nebula-theme", mode);
  }, [mode]);
  const value: Theme = {
    mode,
    toggle: () => setMode((m) => (m === "dark" ? "light" : "dark")),
    color: (key) => SERIES[mode][slotFor(key)],
    slot: (n) => SERIES[mode][n % SERIES[mode].length],
  };
  return <ThemeContext.Provider value={value}>{children}</ThemeContext.Provider>;
}

export const useTheme = () => useContext(ThemeContext);
