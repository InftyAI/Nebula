import { useEffect, useId, useRef, useState, type KeyboardEvent, type ReactNode } from "react";
import { IconCheck, IconChevron } from "./icons";

export interface Option {
  value: string;
  label: string;
  // swatch is the entity colour shown beside the label, mark an icon in its place; the label
  // still names it either way.
  swatch?: string;
  mark?: ReactNode;
  count?: number;
}

// Select is a listbox in a popover, styled like the rest of the app (a native <select> draws its
// options with the OS and cannot show a swatch). Keyboard: arrows move, Enter picks, Escape closes.
export function Select({ value, options, onChange, label, icon }: {
  value: string; options: Option[]; onChange: (v: string) => void; label: string; icon?: ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(0);
  const root = useRef<HTMLDivElement>(null);
  const id = useId();
  const current = options.find((o) => o.value === value) ?? options[0];

  useEffect(() => {
    if (!open) return;
    const close = (e: MouseEvent) => root.current && !root.current.contains(e.target as Node) && setOpen(false);
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, [open]);

  const show = () => {
    setActive(Math.max(0, options.findIndex((o) => o.value === value)));
    setOpen(true);
  };
  const pick = (v: string) => {
    onChange(v);
    setOpen(false);
  };
  const onKey = (e: KeyboardEvent) => {
    if (!open) {
      if (["ArrowDown", "ArrowUp", "Enter", " "].includes(e.key)) {
        e.preventDefault();
        show();
      }
      return;
    }
    if (e.key === "Escape") setOpen(false);
    else if (e.key === "ArrowDown") setActive((a) => Math.min(options.length - 1, a + 1));
    else if (e.key === "ArrowUp") setActive((a) => Math.max(0, a - 1));
    else if (e.key === "Enter" || e.key === " ") pick(options[active].value);
    else if (e.key === "Tab") setOpen(false);
    else return;
    e.preventDefault();
  };

  return (
    <div className="select" ref={root}>
      <button type="button" className={`select-btn ${open ? "open" : ""}`} aria-haspopup="listbox" aria-expanded={open}
        aria-controls={id} aria-label={`${label}: ${current?.label}`} onClick={() => (open ? setOpen(false) : show())} onKeyDown={onKey}>
        {icon}
        {current?.mark ?? (current?.swatch && <span className="tag-dot" style={{ background: current.swatch }} aria-hidden />)}
        <span className="select-value">{current?.label}</span>
        <span className="select-chevron" aria-hidden><IconChevron size={13} /></span>
      </button>
      {open && (
        <ul className="select-menu" role="listbox" id={id} aria-label={label}>
          {options.map((o, i) => (
            <li key={o.value} role="option" aria-selected={o.value === value}
              className={`${i === active ? "active" : ""} ${o.value === value ? "selected" : ""}`}
              onMouseEnter={() => setActive(i)} onMouseDown={(e) => e.preventDefault()} onClick={() => pick(o.value)}>
              <span className="select-check" aria-hidden>{o.value === value && <IconCheck size={13} />}</span>
              {o.mark ?? (o.swatch ? <span className="tag-dot" style={{ background: o.swatch }} aria-hidden /> : <span className="tag-dot" aria-hidden />)}
              <span className="select-label">{o.label}</span>
              {o.count !== undefined && <span className="select-count">{o.count}</span>}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
