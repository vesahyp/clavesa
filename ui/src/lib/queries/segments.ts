/**
 * segments.ts — the segment builder's API (ADR-037): the segment sources
 * (dashboards with a `segments` block), the in-memory segment query and
 * the saved segments of a dashboard.
 *
 * Errors are thrown with the server's own message (`{"error": "..."}`
 * unwrapped), so the page can show it inline as it is.
 */

import { keepPreviousData, useQueries, useQuery } from "@tanstack/react-query";
import { z } from "zod";

import { apiFetch, errorMessage } from "@/api/client";
import { runtimeConfig } from "@/lib/runtimeConfig";

import { useWorkspaces, type WorkspaceEntry } from "./workspace";

// ---------------------------------------------------------------------------
// Definitions
// ---------------------------------------------------------------------------

export type SegmentMatch = "all" | "any";

export interface SegmentLeaf {
  field: string;
  op: string;
  values: string[];
}

/** A group nests one level only: its conditions are leaves. */
export interface SegmentGroup {
  match: SegmentMatch;
  conditions: SegmentLeaf[];
}

export type SegmentCondition = SegmentLeaf | SegmentGroup;

/** A definition with no conditions matches every session. */
export interface SegmentDefinition {
  match: SegmentMatch;
  conditions: SegmentCondition[];
}

export function isGroup(c: SegmentCondition): c is SegmentGroup {
  return "conditions" in c;
}

const Match = z.enum(["all", "any"]).catch("all");

const Leaf = z.object({
  field: z.string(),
  op: z.string(),
  values: z.array(z.string()).default([]),
});

// Leaf first: a group has no field, so a leaf never parses as one. The
// server refuses groups nested deeper than one level.
const Condition = z.union([
  Leaf,
  z.object({ match: Match, conditions: z.array(Leaf).default([]) }),
]);

const Definition = z.object({
  match: Match,
  conditions: z.array(Condition).default([]),
});

// ---------------------------------------------------------------------------
// Responses
// ---------------------------------------------------------------------------

const EventSource = z.object({
  slug: z.string(),
  title: z.string().optional().default(""),
  table: z.string().optional().default(""),
  /** The source has a session column: "in the same session" is offered. */
  sessions: z.boolean().optional().default(true),
  /** The source can count people (ADR-041). */
  people: z.boolean().optional().default(false),
  /** The source has a user store with a plan column. */
  plans: z.boolean().optional().default(false),
});
export type EventSource = z.infer<typeof EventSource>;

const SourcesResponse = z.object({
  events: z.array(EventSource).nullish().transform((v) => v ?? []),
  sources: z
    .array(z.object({ slug: z.string(), title: z.string().optional().default("") }))
    .default([]),
});
export type SegmentSource = z.infer<typeof SourcesResponse>["sources"][number];

const Daily = z.object({
  day: z.string(),
  sessions: z.number(),
  visitors: z.number().optional().default(0),
  /** Event sources: visitors first seen in the range that day. */
  new: z.number().optional().default(0),
});
export type SegmentDaily = z.infer<typeof Daily>;

const ValueCount = z.object({
  value: z.string(),
  sessions: z.number(),
});
export type SegmentValueCount = z.infer<typeof ValueCount>;

const Field = z.object({
  name: z.string(),
  label: z.string().optional().default(""),
  kind: z.string(),
  ops: z.array(z.string()).default([]),
  values: z.array(ValueCount).default([]),
});
export type SegmentField = z.infer<typeof Field>;

const SegmentResult = z.object({
  name: z.string().optional().default(""),
  sessions: z.number().default(0),
  visitors: z.number().default(0),
  daily: z.array(Daily).default([]),
  top: z.record(z.array(ValueCount)).optional(),
  error: z.string().optional().default(""),
});
export type SegmentResult = z.infer<typeof SegmentResult>;

const QueryResponse = z.object({
  as_of: z.string().optional(),
  range: z.object({
    start: z.string(),
    end: z.string(),
    min: z.string().optional().default(""),
    max: z.string().optional().default(""),
  }),
  rows: z.number().optional().default(0),
  truncated: z.boolean().optional().default(false),
  notes: z.array(z.string()).nullish().transform((v) => v ?? []),
  total: z.object({
    sessions: z.number().default(0),
    visitors: z.number().default(0),
    daily: z.array(Daily).default([]),
  }),
  fields: z.array(Field).default([]),
  segments: z.array(SegmentResult).default([]),
});
export type SegmentQueryResponse = z.infer<typeof QueryResponse>;

const SavedSegment = z.object({
  name: z.string(),
  definition: Definition,
  saved_at: z.string().optional().default(""),
});
export type SavedSegment = z.infer<typeof SavedSegment>;

const SavedResponse = z.object({
  segments: z.array(SavedSegment).nullish().transform((v) => v ?? []),
});

// ---------------------------------------------------------------------------
// Fetch
// ---------------------------------------------------------------------------

async function call<S extends z.ZodTypeAny>(
  path: string,
  schema: S,
  body?: unknown,
): Promise<z.infer<S>> {
  const init: RequestInit =
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        };
  const res = await apiFetch(path, init);
  if (!res.ok) {
    const msg = await errorMessage(res);
    throw new Error(msg || `${res.status} ${res.statusText}`);
  }
  return schema.parse(await res.json()) as z.infer<S>;
}

export interface SegmentQueryBody {
  dashboard: string;
  start?: string;
  end?: string;
  detail: boolean;
  /** The server appends every saved segment, by name, after `segments`. */
  saved?: boolean;
  segments: (SegmentDefinition & { name: string })[];
}

/** GET /segments/sources — the dashboards that have a sessions dataset. */
export function useSegmentSources() {
  return useQuery({
    queryKey: ["segments", "sources"],
    queryFn: () => call("/segments/sources", SourcesResponse),
  });
}

/**
 * The other workspaces of this server that have a segment source, for the
 * empty Segments page. Each workspace is asked for its own sources; one
 * that fails or has none is left out. Empty on a single-workspace server.
 */
export function useWorkspacesWithSegments() {
  const all = useWorkspaces({ apiBase: "/api" });
  const others = (all.data ?? []).filter(
    (w) => w.slug !== runtimeConfig.workspace && w.name !== runtimeConfig.workspace,
  );
  const answers = useQueries({
    queries: others.map((w) => ({
      queryKey: ["segments", "sources", w.api_base],
      queryFn: async () => {
        const res = await apiFetch("/segments/sources", undefined, w.api_base);
        if (!res.ok) return { sources: [], events: [] };
        return SourcesResponse.parse(await res.json());
      },
      retry: false,
    })),
  });
  const list: WorkspaceEntry[] = others.filter((_, i) => (answers[i]?.data?.events.length ?? 0) > 0);
  const pending = all.isPending || answers.some((a) => a.isPending);
  return { list, pending };
}

/**
 * POST /segments/query. The caller debounces the body; the last answer
 * stays on screen while the next one runs (isPlaceholderData).
 */
export function useSegmentQuery(body: SegmentQueryBody | null, version = "") {
  const key = body ? JSON.stringify(body) : "";
  return useQuery({
    // version: what the body does not show, e.g. the saved list behind
    // `saved: true`, so a save or delete asks again.
    queryKey: ["segments", "query", key, version],
    enabled: body !== null,
    staleTime: 60_000,
    retry: false,
    placeholderData: keepPreviousData,
    queryFn: () => call("/segments/query", QueryResponse, body),
  });
}

export function savedSegmentsKey(dashboard: string) {
  return ["segments", "saved", dashboard] as const;
}

/** GET /segments/saved?dashboard=<slug>. */
export function useSavedSegments(dashboard: string) {
  return useQuery({
    queryKey: savedSegmentsKey(dashboard),
    enabled: Boolean(dashboard),
    queryFn: () =>
      call(`/segments/saved?dashboard=${encodeURIComponent(dashboard)}`, SavedResponse),
  });
}

/** POST /segments/saved — save (replace by name); returns the new list. */
export async function saveSegment(
  dashboard: string,
  name: string,
  definition: SegmentDefinition,
): Promise<SavedSegment[]> {
  const r = await call("/segments/saved", SavedResponse, { dashboard, name, definition });
  return r.segments;
}

/** POST /segments/saved with delete — returns the new list. */
export async function deleteSegment(dashboard: string, name: string): Promise<SavedSegment[]> {
  const r = await call("/segments/saved", SavedResponse, { dashboard, name, delete: true });
  return r.segments;
}

// ---------------------------------------------------------------------------
// Event sources (ADR-038)
// ---------------------------------------------------------------------------

export type EventConditionKind = "came_from" | "pages" | "event" | "attr" | "sequence" | "signed_in";

/** The operators of a "where" filter on an event's properties (the server's PropOps). */
export type PropOp = "is" | "is_not" | "contains" | "not_contains" | "starts_with" | "matches" | "set" | "not_set";

/** One "where" filter: engine neutral, {key, op, values} (ADR-038). */
export interface PropFilter {
  key: string;
  op: PropOp;
  values?: string[];
}

/** One step of a sequence: a page read on a pattern, or an event. */
export interface SeqStep {
  kind: "pages" | "event";
  pattern?: string;
  name?: string;
  /** Saved before props: one "is one of" filter. Read, never written. */
  prop?: string;
  values?: string[];
  /** Where filters, all of which an event must pass. */
  props?: PropFilter[];
  /** A property key whose values split this step's row. */
  split?: string;
}

/** The time from the first step of a sequence to its last. */
export type SeqWindow = "1h" | "1d" | "7d" | "30d";

export interface EventCondition {
  kind: EventConditionKind;
  not?: boolean;
  values?: string[];
  n?: number;
  pattern?: string;
  name?: string;
  /** Saved before props: one "is one of" filter. Read, never written. */
  prop?: string;
  /** event: where filters, all of which an event must pass. */
  props?: PropFilter[];
  /** event: a property key whose values split this row. */
  split?: string;
  field?: AttrField;
  /** sequence: 2 or 3 steps, in this order. */
  steps?: SeqStep[];
  window?: SeqWindow;
  /** sequence: "session" puts every step in one session. */
  scope?: "session";
}

/** When the conditions must hold: in one session, or within a window after the first visit. */
export type EventWithin = "session" | "1d" | "7d" | "30d";

/** The built-in visitor properties an attr condition names (ADR-040 adds language). */
export type AttrField = "device" | "country" | "language" | "plan";

export interface EventSegment {
  match: "all" | "any";
  /** Absent: any time in the range. */
  within?: EventWithin;
  conditions: EventCondition[];
}

export interface EventQueryBody {
  v: 2;
  source: string;
  days?: number;
  start?: string;
  end?: string;
  scope?: "visitors" | "sessions" | "people";
  /** Ask for the conditions that could be added to the first segment. */
  next?: boolean;
  /** Ask for the values of one event's properties, each counted as the first segment with it. */
  values?: { name: string };
  /** Ask for the member list of the first segment (scope people, ADR-042):
   * one page of the members with a visit; the no-visit accounts are a count. */
  members?: boolean;
  /** "visits" (default), "last_visit" or a user store column; "-" in front: largest first. */
  members_sort?: string;
  /** The page, from 0, of members_limit rows (default 50, at most 5,000). */
  members_page?: number;
  members_limit?: number;
  segments: EventSegment[];
}

const Choice = z.object({ value: z.string(), visitors: z.number() });
export type EventChoice = z.infer<typeof Choice>;
const TopZ = z.object({
  landing: z.array(Choice).nullish().transform((v) => v ?? []),
  sources: z.array(Choice).nullish().transform((v) => v ?? []),
  events: z.array(Choice).nullish().transform((v) => v ?? []),
  languages: z.array(Choice).nullish().transform((v) => v ?? []),
});
export type EventTop = z.infer<typeof TopZ>;
const StepZ = z.object({
  visitors: z.number(),
  alone: z.number(),
  /** The row per value of the step's split key: its visitors, and how many reach the last row. */
  split: z
    .array(z.object({ value: z.string(), visitors: z.number(), last: z.number() }))
    .nullish()
    .transform((v) => v ?? []),
});
export type EventStep = z.infer<typeof StepZ>;
const CandidateZ = z.object({
  condition: z.record(z.string(), z.unknown()).nullish(),
  step: z.record(z.string(), z.unknown()).nullish(),
  visitors: z.number(),
});
export interface EventCandidate {
  condition?: EventCondition;
  step?: SeqStep;
  visitors: number;
}
const MembersZ = z.object({
  /** The user store's columns, in the order of each row's fields. */
  columns: z.array(z.string()).nullish().transform((v) => v ?? []),
  rows: z
    .array(
      z.object({
        id: z.string(),
        fields: z.array(z.string()).nullish().transform((v) => v ?? []),
        last_visit: z.string().default(""),
        visits: z.number().default(0),
        no_visit: z.boolean().default(false),
      }),
    )
    .nullish()
    .transform((v) => v ?? []),
  /** All members, also the ones not on this page. */
  visited: z.number().optional(),
  no_visit: z.number().optional(),
  /** The place of rows[0] among the members with a visit, and the order. */
  offset: z.number().default(0),
  sort: z.string().default("-visits"),
  /** The page ends early to keep the answer under its size limit. */
  truncated: z.boolean().default(false),
});
export type EventMembers = z.infer<typeof MembersZ>;
export type EventMember = EventMembers["rows"][number];
const Size = z.object({
  visitors: z.number(),
  sessions: z.number(),
  /** Scope people: users of the app's user store that match but have no
   * visit in the range. Not in visitors (ADR-041). */
  no_visit: z.number().optional(),
  daily: z.array(Daily).default([]),
  error: z.string().optional(),
  top: TopZ.nullish(),
  /** After each condition (a sequence: each step), and each alone. */
  steps: z.array(StepZ).nullish().transform((v) => v ?? []),
  /** What could be added to the first segment, largest first. */
  next: z
    .array(CandidateZ)
    .nullish()
    .transform((v) =>
      (v ?? []).map(
        (c): EventCandidate => ({
          condition: (c.condition ?? undefined) as EventCondition | undefined,
          step: (c.step ?? undefined) as SeqStep | undefined,
          visitors: c.visitors,
        }),
      ),
    ),
  /** The drill into one event's property values (when the request asks). */
  values: z.lazy(() => ValuesZ).nullish(),
  /** The known users of the first segment (when the request asks). */
  members: MembersZ.nullish(),
});
export type EventSize = z.infer<typeof Size>;

const toCandidate = (c: z.infer<typeof CandidateZ>): EventCandidate => ({
  condition: (c.condition ?? undefined) as EventCondition | undefined,
  step: (c.step ?? undefined) as SeqStep | undefined,
  visitors: c.visitors,
});
const ValuesZ = z.object({
  name: z.string(),
  any: CandidateZ.transform(toCandidate),
  keys: z
    .array(
      z.object({
        key: z.string(),
        values: z
          .array(CandidateZ.extend({ value: z.string() }))
          .nullish()
          .transform((v) => (v ?? []).map((x) => ({ value: x.value, ...toCandidate(x) }))),
      }),
    )
    .nullish()
    .transform((v) => v ?? []),
});
export type EventValues = z.infer<typeof ValuesZ>;

const EventQueryResponse = z.object({
  range: z.object({ start: z.string(), end: z.string(), min: z.string().default(""), max: z.string().default("") }),
  scope: z.string().default("visitors"),
  /** Scope people: the day of the first sign-in in the data, "" when none (ADR-042, amended 2026-12-18). */
  sign_in_start: z.string().default(""),
  total: Size,
  segments: z.array(Size).nullish().transform((v) => v ?? []),
  choices: z.object({
    sources: z.array(Choice).default([]),
    pages: z.array(Choice).default([]),
    events: z
      .array(Choice.extend({ props: z.record(z.string(), z.array(Choice)).nullish().transform((v) => v ?? {}) }))
      .default([]),
    countries: z.array(Choice).default([]),
    devices: z.array(Choice).default([]),
    languages: z.array(Choice).nullish().transform((v) => v ?? []),
    plans: z.array(Choice).nullish().transform((v) => v ?? []),
  }),
  truncated: z.boolean().default(false),
  as_of: z.string().optional(),
});
export type EventQueryResponse = z.infer<typeof EventQueryResponse>;

/** POST /segments/query with v 2, once (the member list's Download CSV). */
export function queryEvents(body: EventQueryBody): Promise<EventQueryResponse> {
  return call("/segments/query", EventQueryResponse, body);
}

/** POST /segments/query with v 2; the last answer stays while the next runs. */
export function useEventQuery(body: EventQueryBody | null) {
  const key = body ? JSON.stringify(body) : "";
  return useQuery({
    queryKey: ["segments", "events", key],
    enabled: body !== null,
    staleTime: 60_000,
    retry: false,
    placeholderData: keepPreviousData,
    queryFn: () => call("/segments/query", EventQueryResponse, body),
  });
}

// ---------------------------------------------------------------------------
// Saved segments of an event source (ADR-038)
// ---------------------------------------------------------------------------

const SavedEventSegment = z.object({
  name: z.string(),
  v: z.number().optional(),
  segment: z.object({
    match: z.enum(["all", "any"]).catch("all"),
    within: z.enum(["session", "1d", "7d", "30d"]).optional().catch(undefined),
    conditions: z.array(z.record(z.string(), z.unknown())).nullish().transform((v) => v ?? []),
  }),
  scope: z.string().optional(),
  saved_at: z.string().optional().default(""),
});
export interface SavedEventSegment {
  name: string;
  segment: EventSegment;
  /** "people" when the segment was saved counting people. */
  scope?: string;
  saved_at: string;
}

const SavedEventResponse = z
  .object({ segments: z.array(SavedEventSegment).nullish().transform((v) => v ?? []) })
  .transform((r) =>
    r.segments.map((x) => ({ name: x.name, segment: x.segment as unknown as EventSegment, scope: x.scope, saved_at: x.saved_at })),
  );

export function savedEventSegmentsKey(source: string) {
  return ["segments", "saved-events", source] as const;
}

/** GET /segments/saved?source=<slug>. */
export function useSavedEventSegments(source: string) {
  return useQuery({
    queryKey: savedEventSegmentsKey(source),
    enabled: Boolean(source),
    queryFn: () => call(`/segments/saved?source=${encodeURIComponent(source)}`, SavedEventResponse),
  });
}

/** POST /segments/saved with a source — save (replace by name); returns the new list. */
export function saveEventSegment(
  source: string,
  name: string,
  segment: EventSegment,
  scope?: "visitors" | "sessions" | "people",
): Promise<SavedEventSegment[]> {
  return call("/segments/saved", SavedEventResponse, { source, name, segment, ...(scope === "people" ? { scope } : {}) });
}

/** POST /segments/saved with a source and delete — returns the new list. */
export function deleteEventSegment(source: string, name: string): Promise<SavedEventSegment[]> {
  return call("/segments/saved", SavedEventResponse, { source, name, delete: true });
}

// ---------------------------------------------------------------------------
// The data choice (ADR-038 point 1): tables that qualify, column mappings
// ---------------------------------------------------------------------------

const Roles = z.object({
  visitor: z.string().optional(),
  session: z.string().optional(),
  time: z.string().optional(),
  page: z.string().optional(),
  referrer: z.string().optional(),
  event: z.string().optional(),
  properties: z.string().optional(),
  person: z.string().optional(),
});
export type SegmentRoles = z.infer<typeof Roles>;

/** The app's own user store: a table, its user id column and its plan column. */
const Users = z.object({ table: z.string(), user: z.string(), plan: z.string().optional() });
export type SegmentUsers = z.infer<typeof Users>;

const SegmentTable = z.object({
  database: z.string(),
  table: z.string(),
  status: z.enum(["ready", "mapped", "map", "cannot"]),
  reason: z.string().optional().default(""),
  note: z.string().optional().default(""),
  columns: z.array(z.object({ name: z.string(), type: z.string() })).nullish().transform((v) => v ?? []),
  suggest: Roles.default({}),
  suggest_users: Users.nullish(),
  mapping: z.object({ table: z.string(), roles: Roles, users: Users.nullish(), saved_at: z.string().optional() }).nullish(),
  sources: z.array(z.string()).nullish().transform((v) => v ?? []),
});
export type SegmentTable = z.infer<typeof SegmentTable>;

const TablesResponse = z.object({
  tables: z.array(SegmentTable).nullish().transform((v) => v ?? []),
  can_map: z.boolean().default(false),
  notes: z.array(z.string()).nullish().transform((v) => v ?? []),
});
export type SegmentTablesResponse = z.infer<typeof TablesResponse>;

export const segmentTablesKey = ["segments", "tables"] as const;

/** GET /segments/tables — the tables that qualify, with their mappings. */
export function useSegmentTables(enabled: boolean) {
  return useQuery({
    queryKey: segmentTablesKey,
    enabled,
    queryFn: () => call("/segments/tables", TablesResponse),
  });
}

/** POST /segments/mapping — save the columns of a table (admins). */
export function saveSegmentMapping(table: string, roles: SegmentRoles,
  users?: SegmentUsers,
): Promise<SegmentTablesResponse> {
  return call("/segments/mapping", TablesResponse, users ? { table, roles, users } : { table, roles });
}

/** POST /segments/mapping with delete. */
export function deleteSegmentMapping(table: string): Promise<SegmentTablesResponse> {
  return call("/segments/mapping", TablesResponse, { table, delete: true });
}

// ---------------------------------------------------------------------------
// Notes on the Segments chart
// ---------------------------------------------------------------------------

const ChartNoteZ = z.object({ id: z.string(), day: z.string(), text: z.string(), saved_at: z.string().optional() });
export type ChartNote = z.infer<typeof ChartNoteZ>;
const NotesResponse = z.object({
  notes: z.array(ChartNoteZ).nullish().transform((v) => v ?? []),
  can_edit: z.boolean().default(false),
});
export type ChartNotesResponse = z.infer<typeof NotesResponse>;

export const chartNotesKey = ["segments", "notes"] as const;

/** GET /segments/notes — the notes on the chart, oldest day first. */
export function useChartNotes() {
  return useQuery({ queryKey: chartNotesKey, queryFn: () => call("/segments/notes", NotesResponse) });
}

/** POST /segments/notes — add a note (admins). */
export function addChartNote(day: string, text: string): Promise<ChartNotesResponse> {
  return call("/segments/notes", NotesResponse, { day, text });
}

/** POST /segments/notes with delete (admins). */
export function deleteChartNote(id: string): Promise<ChartNotesResponse> {
  return call("/segments/notes", NotesResponse, { id, delete: true });
}
