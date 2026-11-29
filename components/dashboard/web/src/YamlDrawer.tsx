import { useEffect, useState } from "react";
import { Sheet } from "./Sheet";
import { IconCheck, IconError } from "./icons";

export interface YamlTarget {
  kind: "nodeclaims" | "nodepools";
  name: string;
}

const KIND_LABEL: Record<YamlTarget["kind"], string> = { nodeclaims: "NodeClaim", nodepools: "NodePool" };

// highlight dims each line's key so the values read first. Plain spans, no HTML from the server:
// the YAML is rendered as text, never as markup.
function highlight(yaml: string) {
  return yaml.split("\n").map((line, i) => {
    const m = /^(\s*(?:- )?)([^\s:#][^:#]*?):(\s|$)(.*)$/.exec(line);
    if (!m) return <div key={i}>{line || " "}</div>;
    return (
      <div key={i}>
        {m[1]}<span className="y-key">{m[2]}</span>:{m[3]}<span className="y-val">{m[4]}</span>
      </div>
    );
  });
}

// YamlView fetches one Nebula object and shows it in full, as `kubectl get -o yaml` would, with a
// copy button. Rendered as text, never as markup.
export function YamlView({ target }: { target: YamlTarget }) {
  const [text, setText] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  useEffect(() => {
    setText(null);
    setError(null);
    setCopied(false);
    const ctrl = new AbortController();
    fetch(`/api/yaml/${target.kind}/${encodeURIComponent(target.name)}`, { signal: ctrl.signal })
      .then(async (r) => {
        const body = await r.text();
        if (!r.ok) throw new Error((JSON.parse(body || "{}") as { error?: string }).error ?? r.statusText);
        setText(body);
      })
      .catch((e: Error) => e.name !== "AbortError" && setError(e.message));
    return () => ctrl.abort();
  }, [target.kind, target.name]);
  const copy = () =>
    text && navigator.clipboard?.writeText(text).then(() => {
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    });
  if (error) return <div className="callout critical" style={{ margin: 0 }}><IconError size={15} /><span>{error}</span></div>;
  if (text === null) return <div className="faint">Loading…</div>;
  return (
    <div className="yaml-view">
      <button className="icon-btn yaml-copy" onClick={copy}>{copied ? <><IconCheck size={13} /> Copied</> : "Copy"}</button>
      <pre className="yaml">{highlight(text)}</pre>
    </div>
  );
}

// YamlDrawer shows one object's YAML in a sheet of its own (the Pools page, which has no other detail).
export function YamlDrawer({ target, onClose }: { target: YamlTarget | null; onClose: () => void }) {
  if (!target) return null;
  return (
    <Sheet label={`${KIND_LABEL[target.kind]} ${target.name}`} onClose={onClose}
      head={<><div className="sheet-kind">{KIND_LABEL[target.kind]}</div><div className="sheet-title mono">{target.name}</div></>}>
      <div className="sheet-body"><YamlView target={target} /></div>
    </Sheet>
  );
}
