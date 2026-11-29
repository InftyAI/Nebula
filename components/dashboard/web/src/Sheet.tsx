import { useEffect, useRef, type ReactNode } from "react";

// Sheet is a panel on the right for one object's detail: the table stays where it was, and Esc or a
// click on the backdrop closes it. Focus moves into it on open and back to where it was on close.
export function Sheet({ label, head, onClose, children }: {
  label: string; head: ReactNode; onClose: () => void; children: ReactNode;
}) {
  const panel = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const back = document.activeElement as HTMLElement | null;
    const onKey = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    document.addEventListener("keydown", onKey);
    panel.current?.focus();
    return () => {
      document.removeEventListener("keydown", onKey);
      back?.focus();
    };
  }, [onClose]);
  return (
    <div className="drawer-backdrop" onMouseDown={onClose}>
      <div className="drawer sheet" role="dialog" aria-modal="true" aria-label={label} tabIndex={-1} ref={panel}
        onMouseDown={(e) => e.stopPropagation()}>
        <header className="sheet-head">
          <div className="sheet-head-main">{head}</div>
          <button className="icon-btn sheet-close" onClick={onClose} aria-label="Close">✕</button>
        </header>
        {children}
      </div>
    </div>
  );
}

// Figures is a row of a sheet's headline numbers, split by hairlines.
export function Figures({ items }: { items: { label: string; value: ReactNode }[] }) {
  return (
    <div className="figures">
      {items.map((f) => (
        <div key={f.label}>
          <div className="figure-label">{f.label}</div>
          <div className="figure-value">{f.value}</div>
        </div>
      ))}
    </div>
  );
}
