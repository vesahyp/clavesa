/**
 * workspaceNav — the navigation of every UI mode (local, multi-workspace,
 * hosted). The desktop sidebar and the phone's bottom bar show the same
 * five sections, in this order, on every page; only the active one
 * changes. The other pages are the MORE list (the sidebar's lower group,
 * the phone's More sheet). ADR-046 point 3.
 *
 * Every page has one parent: the second-to-last crumb it declares with
 * useChrome. Back on the phone goes there, never further.
 */

import {
  Activity,
  BookOpen,
  Boxes,
  Database,
  FileInput,
  Filter,
  KeyRound,
  LayoutDashboard,
  Package2,
  Share2,
  Terminal,
  Workflow,
} from "lucide-react";
import type { LucideIcon } from "lucide-react";

import { runtimeConfig } from "@/lib/runtimeConfig";

export type SectionKey = "overview" | "inputs" | "pipelines" | "outputs" | "dashboards";
export type MoreKey = "segments" | "notebooks" | "query" | "credentials" | "runner" | "unity-catalog" | "bundles";

export interface Section {
  key: SectionKey;
  label: string;
  to: string;
  icon: LucideIcon;
  match: (pathname: string) => boolean;
}

export interface MoreItem {
  key: MoreKey;
  label: string;
  to: string;
  icon: LucideIcon;
  match: (pathname: string) => boolean;
}

// Local `/` stays the Catalog page (the README walkthrough asserts it), so
// there Outputs is `/` and Overview is `/overview`. Elsewhere the workspace
// home leads and the catalog lives at `/catalog`.
const local = runtimeConfig.mode === "local";

export const SECTIONS: Section[] = [
  {
    key: "overview",
    label: "Overview",
    to: local ? "/overview" : "/",
    icon: Activity,
    match: local ? (p) => p === "/overview" : (p) => p === "/" || p === "/overview",
  },
  {
    key: "inputs",
    label: "Inputs",
    to: "/sources",
    icon: FileInput,
    match: (p) => p.startsWith("/sources") || p.startsWith("/credentials"),
  },
  {
    key: "pipelines",
    label: "Pipelines",
    to: "/pipelines",
    icon: Workflow,
    match: (p) => p.startsWith("/pipelines") || p.startsWith("/backfills") || p.startsWith("/bundles"),
  },
  {
    key: "outputs",
    label: "Outputs",
    to: local ? "/" : "/catalog",
    icon: Database,
    match: local
      ? (p) => p === "/" || p.startsWith("/tables")
      : (p) => p.startsWith("/catalog") || p.startsWith("/tables"),
  },
  { key: "dashboards", label: "Dashboards", to: "/dashboards", icon: LayoutDashboard, match: (p) => p.startsWith("/dashboards") },
];

export const MORE: MoreItem[] = [
  // ADR-037: segment sizes over a dashboard's sessions dataset.
  { key: "segments", label: "Segments", to: "/segments", icon: Filter, match: (p) => p.startsWith("/segments") },
  { key: "notebooks", label: "Notebooks", to: "/notebooks", icon: BookOpen, match: (p) => p.startsWith("/notebooks") },
  { key: "query", label: "Query", to: "/query", icon: Terminal, match: (p) => p.startsWith("/query") },
  { key: "credentials", label: "Credentials", to: "/credentials", icon: KeyRound, match: (p) => p.startsWith("/credentials") },
  { key: "runner", label: "Runner", to: "/runner", icon: Boxes, match: (p) => p.startsWith("/runner") },
  { key: "unity-catalog", label: "Unity Catalog", to: "/unity-catalog", icon: Share2, match: (p) => p.startsWith("/unity-catalog") },
  { key: "bundles", label: "Bundles", to: "/bundles", icon: Package2, match: (p) => p.startsWith("/bundles") },
];

export function activeSection(pathname: string): SectionKey | "more" | null {
  const s = SECTIONS.find((x) => x.match(pathname));
  if (s) return s.key;
  return MORE.some((m) => m.match(pathname)) ? "more" : null;
}
