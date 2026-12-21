/**
 * PhoneNav — the bottom bar below the md breakpoint, where the sidebar is
 * hidden. One bar for every mode (ADR-046 point 3): the five sections of
 * lib/workspaceNav.ts plus More, which opens a sheet with the other pages.
 * The bar is the same on every page; only the active marker moves (Vesa,
 * 2026-11-16: "The ui bottom buttons change, which is not good ux").
 * Padded for the home indicator (safe-area-inset-bottom).
 */

import { useState } from "react";
import { Link, useLocation } from "react-router-dom";
import { Ellipsis, LayoutGrid } from "lucide-react";
import type { LucideIcon } from "lucide-react";

import { Sheet, SheetClose, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { runtimeConfig } from "@/lib/runtimeConfig";
import { cn } from "@/lib/utils";
import { seesAll } from "@/lib/viewerGroups";
import { MORE, SECTIONS, activeSection } from "@/lib/workspaceNav";

const item =
  "relative flex min-w-0 flex-1 flex-col items-center justify-center gap-0.5 py-2 text-[11px]";

const row =
  "flex items-center gap-3 rounded-md px-3 py-3 text-sm font-medium text-muted-foreground transition-colors hover:bg-secondary/50 hover:text-foreground";

function Inner({ icon: Icon, label, on }: { icon: LucideIcon; label: string; on: boolean }) {
  return (
    <>
      {/* The active marker: a bar on the top edge of the item. */}
      <span
        aria-hidden
        className={cn("absolute inset-x-3 top-0 h-0.5 rounded-b-full", on ? "bg-foreground" : "bg-transparent")}
      />
      <Icon className="h-5 w-5" strokeWidth={on ? 2.5 : 2} />
      <span className="max-w-full truncate text-[11px]">{label}</span>
    </>
  );
}

export function PhoneNav() {
  const { pathname } = useLocation();
  const [open, setOpen] = useState(false);
  const active = activeSection(pathname);
  const moreOn = active === "more";
  const tone = (on: boolean) => (on ? "font-semibold text-foreground" : "font-medium text-muted-foreground");
  const allWorkspaces = runtimeConfig.mode !== "local" && (runtimeConfig.mode !== "hosted" || seesAll());
  return (
    <nav
      data-testid="phone-nav"
      aria-label="Sections"
      className="fixed inset-x-0 bottom-0 z-40 flex border-t border-border bg-card pb-[env(safe-area-inset-bottom)] md:hidden"
    >
      {SECTIONS.map((s) => {
        const on = s.key === active;
        return (
          // Link, not NavLink: NavLink sets aria-current itself, only on
          // the section's own page, and would clear it on the pages below.
          <Link
            key={s.key}
            to={s.to}
            data-testid={`phone-nav-${s.key}`}
            data-active={on ? "true" : "false"}
            aria-current={on ? "page" : undefined}
            className={cn(item, tone(on))}
          >
            <Inner icon={s.icon} label={s.label} on={on} />
          </Link>
        );
      })}
      <button
        type="button"
        data-testid="phone-nav-more"
        data-active={moreOn ? "true" : "false"}
        aria-current={moreOn ? "page" : undefined}
        aria-haspopup="dialog"
        onClick={() => setOpen(true)}
        className={cn(item, tone(moreOn))}
      >
        <Inner icon={Ellipsis} label="More" on={moreOn} />
      </button>
      <Sheet open={open} onOpenChange={setOpen}>
        <SheetContent
          hideClose
          data-testid="more-sheet"
          className="inset-y-auto bottom-0 left-0 max-h-[80vh] w-full overflow-y-auto border-l-0 border-t slide-out-to-bottom slide-in-from-bottom sm:w-full sm:max-w-none"
        >
          <SheetHeader className="px-4 py-3">
            <SheetTitle>More</SheetTitle>
            <SheetDescription className="sr-only">Other pages</SheetDescription>
          </SheetHeader>
          <div className="flex flex-col p-2">
            {MORE.map((m) => {
              const Icon = m.icon;
              return (
                <SheetClose asChild key={m.key}>
                  <Link
                    to={m.to}
                    data-testid={`more-item-${m.key}`}
                    aria-current={m.match(pathname) ? "page" : undefined}
                    className={cn(row, m.match(pathname) && "bg-secondary text-foreground")}
                  >
                    <Icon className="h-4 w-4 shrink-0" />
                    <span className="truncate">{m.label}</span>
                  </Link>
                </SheetClose>
              );
            })}
            {allWorkspaces && (
              <a href="/" data-testid="more-item-all-workspaces" className={row}>
                <LayoutGrid className="h-4 w-4 shrink-0" />
                <span className="truncate">All workspaces</span>
              </a>
            )}
          </div>
        </SheetContent>
      </Sheet>
    </nav>
  );
}
