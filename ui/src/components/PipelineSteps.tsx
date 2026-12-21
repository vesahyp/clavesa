/**
 * PipelineSteps - the phone's Steps view of a pipeline (ADR-046 point 5):
 * one row per step in dependency order, sources first. Each row names its
 * kind, what it reads and the table it writes, with the row count of the
 * newest run when the node runs have one. A tap on a transform opens its
 * SQL or Python read-only in a bottom sheet.
 *
 * Everything comes from what the page already reads: the graph
 * (GET /pipeline), the lineage (GET /pipeline/lineage) and the node runs.
 * Local and hosted alike. The code of a transform is the config's inline
 * text, or a `file("...")` reference read through GET /pipeline/script,
 * which a hosted workspace does not serve; the sheet then says so.
 */

import { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { ChevronRight } from "lucide-react";

import { getScript } from "@/api/pipeline";
import { deriveNodeOutputs } from "@/components/PipelineGraph";
import { Card } from "@/components/ui/card";
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet";
import { formatCompactCount } from "@/lib/format";
import type { LineageResponse, NodeRun } from "@/lib/queries";
import { topoOrder } from "@/lib/runStatus";
import { cn } from "@/lib/utils";
import type { PipelineGraph } from "@/types/pipeline";

type Step = {
  id: string;
  type: string;
  /** "input", "sql", "python" or "output". */
  kind: string;
  from: string[];
  outputs: string[];
  rows: number | null;
  node?: PipelineGraph["nodes"][number];
};

const FILE_REF_RE = /^file\(["'](.+)["']\)$/;

/** The newest run's output rows per node. */
function newestRows(nodeRuns: NodeRun[]): Map<string, number> {
  let newest = "";
  let newestAt = "";
  for (const r of nodeRuns) {
    if (r.started_at > newestAt) {
      newestAt = r.started_at;
      newest = r.run_id;
    }
  }
  const m = new Map<string, number>();
  for (const r of nodeRuns) {
    if (r.run_id === newest && r.output_rows != null) m.set(r.node, r.output_rows);
  }
  return m;
}

/** Name of a registered source or an external table a transform reads. */
function upstreamNames(config: Record<string, unknown> | undefined): {
  sources: string[];
  external: string[];
} {
  const sources: string[] = [];
  const external: string[] = [];
  const si = config?.source_inputs;
  if (si && typeof si === "object") {
    for (const raw of Object.values(si as Record<string, unknown>)) {
      let name = "";
      if (typeof raw === "string") name = raw.replace(/^sources\./, "");
      else if (raw && typeof raw === "object" && "spec_name" in raw)
        name = String((raw as Record<string, unknown>).spec_name ?? "");
      if (name) sources.push(name);
    }
  }
  const ext = config?.external_inputs;
  if (ext && typeof ext === "object") {
    for (const raw of Object.values(ext as Record<string, unknown>)) {
      if (typeof raw === "string" && raw) external.push(raw);
    }
  }
  return { sources, external };
}

function buildSteps(
  graph: PipelineGraph,
  lineage: LineageResponse | undefined,
  nodeRuns: NodeRun[],
): Step[] {
  const rows = newestRows(nodeRuns);
  const outs = deriveNodeOutputs(graph.nodes, lineage?.catalog ?? "", lineage?.schema ?? "");
  const byId = new Map(graph.nodes.map((n) => [n.id, n]));
  const order = topoOrder(
    graph.nodes.map((n) => n.id).sort(),
    graph.edges,
  );
  // Stable by id on ties: topoOrder drains ready nodes in the order given,
  // so the ids are sorted first. Sources move to the front.
  const rank = (id: string) => (byId.get(id)?.type === "source" ? 0 : 1);
  const ordered = [...order].sort((a, b) => rank(a) - rank(b) || order.indexOf(a) - order.indexOf(b));

  const synthetic = new Map<string, Step>();
  const steps: Step[] = [];
  for (const id of ordered) {
    const n = byId.get(id)!;
    const up = graph.edges.filter((e) => e.to_node === id).map((e) => e.from_node);
    if (n.type === "transform") {
      const { sources, external } = upstreamNames(n.config);
      for (const s of sources) {
        const sid = `source:${s}`;
        if (!synthetic.has(sid))
          synthetic.set(sid, { id: s, type: "source", kind: "input", from: [], outputs: [], rows: null });
        up.push(s);
      }
      for (const x of external) {
        const sid = `external:${x}`;
        if (!synthetic.has(sid))
          synthetic.set(sid, { id: x, type: "external", kind: "input", from: [], outputs: [], rows: null });
        up.push(x);
      }
    }
    const o = outs.get(id);
    const lineageOut = (lineage?.edges ?? [])
      .filter((e) => e.from_node === id && !e.from_pipeline && e.via_table)
      .map((e) => e.via_table);
    const outputs = o
      ? [`${o.schema}.${o.table}`]
      : [...new Set(lineageOut)];
    const language = String(n.config?.language ?? "sql");
    steps.push({
      id,
      type: n.type,
      kind: n.type === "source" ? "input" : n.type === "destination" ? "output" : language === "python" ? "python" : "sql",
      from: [...new Set(up)],
      outputs,
      rows: rows.get(id) ?? null,
      node: n,
    });
  }
  return [...synthetic.values(), ...steps];
}

function useStepCode(dir: string, node: PipelineGraph["nodes"][number] | undefined) {
  const language = String(node?.config?.language ?? "sql");
  const expr = String(
    (language === "python" ? node?.config?.python : node?.config?.sql) ?? node?.preview_sql ?? "",
  );
  const ref = expr.match(FILE_REF_RE)?.[1] ?? null;
  const file = useQuery({
    queryKey: ["step-code", dir, ref],
    enabled: Boolean(ref),
    retry: false,
    staleTime: 60_000,
    queryFn: () => getScript(dir, ref as string),
  });
  if (!ref) return { text: expr, loading: false, unavailable: false };
  return {
    text: file.data ?? "",
    loading: file.isLoading,
    unavailable: Boolean(file.error),
  };
}

function Names({ label, names }: { label: string; names: string[] }) {
  return (
    <p className="truncate text-xs text-muted-foreground" title={`${label} ${names.join(", ")}`}>
      <span aria-hidden>{label}</span> <span className="font-mono">{names.join(", ")}</span>
    </p>
  );
}

function StepSheet({
  dir,
  step,
  onClose,
}: {
  dir: string;
  step: Step | null;
  onClose: () => void;
}) {
  const code = useStepCode(dir, step?.node);
  return (
    <Sheet open={step !== null} onOpenChange={(o) => !o && onClose()}>
      <SheetContent
        hideClose={false}
        data-testid="step-sheet"
        className="inset-y-auto bottom-0 left-0 max-h-[85vh] w-full overflow-y-auto border-l-0 border-t slide-out-to-bottom slide-in-from-bottom sm:w-full sm:max-w-none"
      >
        <SheetHeader className="px-4 py-3">
          <SheetTitle className="truncate font-mono text-base">{step?.id}</SheetTitle>
          <SheetDescription className="sr-only">Code of this step, read only</SheetDescription>
        </SheetHeader>
        {step && (
          <div className="min-w-0 space-y-3 p-4">
            {step.from.length > 0 && <Names label="from" names={step.from} />}
            {step.outputs.length > 0 && <Names label="→" names={step.outputs} />}
            {code.loading ? (
              <p className="text-xs text-muted-foreground">Loading the code.</p>
            ) : code.unavailable ? (
              <p className="text-xs text-muted-foreground" data-testid="step-code-unavailable">
                The code of this step is in a file this view cannot read.
              </p>
            ) : (
              <pre
                data-testid="step-code"
                className="max-w-full overflow-x-auto rounded-md border border-border bg-muted/30 p-3 font-mono text-[11px] leading-relaxed"
              >
                {code.text || "(no code)"}
              </pre>
            )}
          </div>
        )}
      </SheetContent>
    </Sheet>
  );
}

export function PipelineSteps({
  dir,
  graph,
  lineage,
  nodeRuns,
}: {
  dir: string;
  graph: PipelineGraph;
  lineage: LineageResponse | undefined;
  nodeRuns: NodeRun[];
}) {
  const steps = useMemo(() => buildSteps(graph, lineage, nodeRuns), [graph, lineage, nodeRuns]);
  const [open, setOpen] = useState<Step | null>(null);
  return (
    <div data-testid="pipeline-steps" className="space-y-2">
      {steps.map((s) => {
        const tappable = s.type === "transform";
        const body = (
          <>
            <span className="flex min-w-0 items-baseline justify-between gap-2">
              <span className="truncate font-mono text-sm font-medium" title={s.id}>
                {s.id}
              </span>
              <span className="flex shrink-0 items-baseline gap-2 text-xs text-muted-foreground">
                {s.rows != null && <span className="tabular-nums">{formatCompactCount(s.rows)} rows</span>}
                <span className="rounded border border-border px-1.5 py-0.5 text-[10px] uppercase tracking-wide">
                  {s.kind}
                </span>
              </span>
            </span>
            {s.from.length > 0 && <Names label="from" names={s.from} />}
            {s.outputs.length > 0 && <Names label="→" names={s.outputs} />}
          </>
        );
        const cls = cn(
          "block w-full min-w-0 space-y-1 px-4 py-3 text-left",
          tappable && "hover:bg-muted/40",
        );
        return (
          <Card key={`${s.type}:${s.id}`} className="overflow-hidden">
            {tappable ? (
              <button
                type="button"
                data-testid="pipeline-step"
                data-node={s.id}
                data-type={s.type}
                onClick={() => setOpen(s)}
                className={cls}
              >
                <span className="flex items-center gap-2">
                  <span className="min-w-0 flex-1 space-y-1">{body}</span>
                  <ChevronRight className="h-4 w-4 shrink-0 text-muted-foreground" />
                </span>
              </button>
            ) : (
              <div data-testid="pipeline-step" data-node={s.id} data-type={s.type} className={cls}>
                {body}
              </div>
            )}
          </Card>
        );
      })}
      <StepSheet dir={dir} step={open} onClose={() => setOpen(null)} />
    </div>
  );
}
