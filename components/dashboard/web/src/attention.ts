import type { Tone } from "./components";
import type { Snapshot } from "./types";

// Groups are ordered by what is at stake: a blocked group means Pods are not running, a cost group
// means everything runs and only the bill is wrong.
export type Group = "blocked" | "cost";
export const GROUPS: { id: Group; title: string }[] = [
  { id: "blocked", title: "Workloads blocked" },
  { id: "cost", title: "Cost under-reported" },
];

export interface Issue {
  key: string;
  group: Group;
  tone: Extract<Tone, "warning" | "critical">;
  title: string;
  // fix is the next thing to do, phrased as an action; a command is shown as code.
  fix: string;
  command?: string;
  link: string;
}

// A Pod gated this long is past what placement takes on a healthy fleet (placement_wait p95 is
// seconds), so it is worth a look; Instances badges each waiting Pod by the same thresholds.
export const WAIT_WARN_SEC = 5 * 60;
export const WAIT_CRIT_SEC = 30 * 60;

const plural = (n: number, one: string, many = one + "s") => `${n} ${n === 1 ? one : many}`;

// attention lists what a human should act on, derived from the live snapshot alone. One problem is
// one item: a pool that is not Ready only because it names an unregistered provider is folded into
// that provider's item, which names the pool.
export function attention(s: Snapshot, now: number): Issue[] {
  const out: Issue[] = [];
  const unregistered = new Set(s.providers.filter((p) => !p.registered).map((p) => p.name));

  for (const p of s.providers) {
    if (!p.registered)
      out.push({ key: `reg/${p.name}`, group: "blocked", tone: "critical", title: `${p.name} is not registered`,
        fix: `Enable it on the manager, or remove it from pool ${p.pools.join(", ")}.`, link: "/providers" });
    else if (!p.nodeReady)
      out.push({ key: `node/${p.name}`, group: "blocked", tone: "warning", title: `${p.name} node is NotReady`,
        fix: "", command: `kubectl describe node ${p.nodeName}`, link: "/providers" });
    if (p.auth === "failing")
      out.push({ key: `auth/${p.name}`, group: "blocked", tone: "critical", title: `${p.name} refuses Nebula's credentials`,
        fix: `Rotate the ${p.name} credentials Secret.`, link: "/providers" });
  }

  for (const p of s.pools) {
    if (p.ready !== "False") continue;
    const cause = p.providers.some((pp) => unregistered.has(pp.name));
    if (p.readyReason === "UnknownProvider" && cause) continue;
    out.push({ key: `pool/${p.name}`, group: "blocked", tone: "critical", title: `Pool ${p.name}: ${p.readyReason}`,
      fix: p.readyMessage || "", command: `kubectl describe nodepool ${p.name}`, link: "/pools" });
  }

  const ages = s.waiting.map((w) => ({ w, sec: (now - Date.parse(w.created)) / 1000 })).filter((x) => x.sec > WAIT_WARN_SEC);
  if (ages.length > 0) {
    const worst = ages.reduce((a, b) => (b.sec > a.sec ? b : a));
    out.push({ key: "waiting", group: "blocked", tone: worst.sec > WAIT_CRIT_SEC ? "critical" : "warning",
      title: `${plural(ages.length, "Pod")} waiting over ${WAIT_WARN_SEC / 60}m`,
      fix: "", command: `kubectl describe pod -n ${worst.w.namespace} ${worst.w.name}`,
      link: "/instances?status=Waiting" });
  }

  // Only claims that bill right now (a Provisioning claim holds no instance yet), and only on a
  // provider that prices at all: a catalog row cannot price a kubernetes-provider pod.
  const unpriced = s.instances.filter((i) => (i.status === "Allocated" || i.status === "Terminating") && i.costTracked && i.priceUSDPerHour === null);
  if (unpriced.length > 0) {
    const shapes = [...new Set(unpriced.map((i) => `${i.accelerator || "CPU"} on ${i.provider}${i.region ? " " + i.region : ""}`))];
    const files = [...new Set(unpriced.map((i) => `pkg/provider/catalog/data/${i.provider}.csv`))];
    out.push({ key: "unpriced", group: "cost", tone: "warning",
      title: `${plural(unpriced.length, "running instance")} ${unpriced.length === 1 ? "has" : "have"} no price`,
      fix: `No catalog price for ${shapes.join(", ")} (${files.join(", ")}).`, link: "/instances" });
  }

  const rank = (i: Issue) => GROUPS.findIndex((g) => g.id === i.group) * 2 + (i.tone === "critical" ? 0 : 1);
  return out.sort((a, b) => rank(a) - rank(b));
}
