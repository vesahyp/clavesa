/**
 * ChartNotes — under the Segments chart: the note tapped on the chart,
 * and for an admin "Add a note" (a day and a short text).
 */

import { useState } from "react";
import { useQueryClient } from "@tanstack/react-query";

import { Button } from "@/components/ui/button";
import { addChartNote, chartNotesKey, deleteChartNote, type ChartNote } from "@/lib/queries";

const long = (d: string) =>
  new Date(`${d}T12:00:00Z`).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });

export function ChartNotes({
  active,
  canEdit,
  defaultDay,
  onClose,
}: {
  active: ChartNote | null;
  canEdit: boolean;
  defaultDay: string;
  onClose: () => void;
}) {
  const qc = useQueryClient();
  const [adding, setAdding] = useState(false);
  const [day, setDay] = useState(defaultDay);
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");

  const run = async (fn: () => Promise<unknown>) => {
    setBusy(true);
    setErr("");
    try {
      qc.setQueryData(chartNotesKey, await fn());
      return true;
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
      return false;
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-2">
      {active && (
        <div data-testid="segments-note" className="flex items-start gap-3 rounded-md border border-border bg-background px-3 py-2 text-sm">
          <div className="min-w-0 flex-1">
            <div className="text-xs text-muted-foreground">{long(active.day)}</div>
            <div className="break-words">{active.text}</div>
          </div>
          {canEdit && (
            <button
              type="button"
              data-testid="segments-note-delete"
              disabled={busy}
              onClick={async () => {
                if (!window.confirm("Delete this note?")) return;
                if (await run(() => deleteChartNote(active.id))) onClose();
              }}
              className="min-h-9 shrink-0 text-sm text-muted-foreground underline underline-offset-4 hover:text-destructive"
            >
              Delete
            </button>
          )}
        </div>
      )}
      {canEdit &&
        (adding ? (
          <form
            data-testid="segments-note-form"
            className="space-y-2"
            onSubmit={async (e) => {
              e.preventDefault();
              if (await run(() => addChartNote(day, text))) {
                setAdding(false);
                setText("");
              }
            }}
          >
            <div className="flex gap-2">
              <input
                type="date"
                aria-label="Day"
                data-testid="segments-note-day"
                value={day}
                onChange={(e) => setDay(e.target.value)}
                className="h-11 w-40 shrink-0 rounded-md border border-input bg-background px-2 text-base pointer-fine:h-9 pointer-fine:text-sm"
              />
              <input
                aria-label="Note"
                data-testid="segments-note-text"
                placeholder="What happened"
                maxLength={200}
                value={text}
                onChange={(e) => setText(e.target.value)}
                className="h-11 min-w-0 flex-1 rounded-md border border-input bg-background px-3 text-base pointer-fine:h-9 pointer-fine:text-sm"
              />
            </div>
            <div className="flex gap-2">
              <Button type="submit" className="min-h-11 pointer-fine:min-h-9" disabled={busy || !text.trim() || !day} data-testid="segments-note-save">
                Save note
              </Button>
              <Button type="button" variant="ghost" className="min-h-11 pointer-fine:min-h-9" onClick={() => setAdding(false)}>
                Cancel
              </Button>
            </div>
          </form>
        ) : (
          <button
            type="button"
            data-testid="segments-note-add"
            onClick={() => {
              setDay(defaultDay);
              setAdding(true);
            }}
            className="min-h-11 text-sm text-primary underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:min-h-8"
          >
            Add a note
          </button>
        ))}
      {err && (
        <p role="alert" className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
          {err}
        </p>
      )}
    </div>
  );
}
