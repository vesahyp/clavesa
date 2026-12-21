/**
 * RootHeader and RootNav: the frame of the pages outside any workspace of a
 * multi-workspace or hosted server: the Workspaces page at "/" (ADR-032
 * section 4). The hosted UI's own usage is no longer a page of clavesa: it
 * is a dashboard of the workspace that processes it (ADR-046 point 6). With
 * one root page there is no bottom bar.
 */

import { SignOutButton } from "@/components/SignOutButton";
import { runtimeConfig } from "@/lib/runtimeConfig";

/** True where the root pages have a bottom bar: none since ADR-046. */
export const hasSiteNav = false;

export function RootHeader({ title }: { title: string }) {
  return (
    <header className="flex h-(--app-header-h) shrink-0 items-center gap-3 border-b border-border px-4 pt-[env(safe-area-inset-top)] md:px-6">
      <span className="text-base font-semibold tracking-tight">Clavesλ</span>
      <span className="text-sm text-muted-foreground md:hidden">{title}</span>
      <span className="hidden text-sm text-muted-foreground md:inline">{title}</span>
      <div className="ml-auto flex items-center gap-2">
        {runtimeConfig.readOnly && (
          <span
            data-testid="read-only-badge"
            className="rounded-md border border-border px-2 py-0.5 text-[11px] text-muted-foreground"
          >
            Read-only
          </span>
        )}
        <SignOutButton compact />
      </div>
    </header>
  );
}

/** The bottom bar of the root pages: none (one root page). */
export function RootNav() {
  return null;
}
