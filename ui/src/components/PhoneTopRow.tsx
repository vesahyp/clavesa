/**
 * PhoneTopRow — the top of every workspace page below md, in the hosted
 * and multi-workspace UI (docs/ideas/hosted-navigation.md). Two rows:
 *   [<]                                   [workspace chip, full name]
 *   Catalog > clavesa_omatienoo_traffic > traffic
 * The back arrow goes one level up: to the second-to-last crumb the page
 * declares (useChrome), so a link from a push or a bookmark has a way up
 * too. Browser back still goes back in history. A section's own page has
 * no parent: row 1 shows the brand. Row 2 is the full path, every crumb a
 * link, wrapping when it is long; the last crumb is the page itself.
 */

import { Link } from "react-router-dom";
import { ChevronLeft, ChevronRight } from "lucide-react";

import type { Crumb } from "./Breadcrumbs";
import { SwitcherChip } from "./WorkspaceSwitcher";

export function PhoneTopRow({ crumbs }: { crumbs: Crumb[] }) {
  const parent = crumbs.length > 1 ? crumbs[crumbs.length - 2] : null;
  return (
    <div className="flex min-w-0 flex-1 flex-col md:hidden">
      <div className="flex min-h-12 items-center gap-2">
        {parent ? (
          <Link
            to={parent.to}
            data-testid="phone-back"
            aria-label={`Back to ${typeof parent.label === "string" ? parent.label : "the level above"}`}
            className="-ml-2 flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-md text-foreground"
          >
            <ChevronLeft className="h-5 w-5" />
          </Link>
        ) : (
          <span className="shrink-0 text-base font-semibold tracking-tight">Clavesλ</span>
        )}
        <span className="ml-auto" />
        <SwitcherChip />
      </div>
      {crumbs.length > 0 && (
        <nav
          aria-label="Breadcrumb"
          data-testid="phone-path"
          className="-mx-1 flex flex-wrap items-center gap-x-1 pb-1.5"
        >
          {crumbs.map((c, i) => {
            const isLast = i === crumbs.length - 1;
            return (
              <span key={`${c.to}-${i}`} className="flex min-w-0 items-center gap-x-1">
                {i > 0 && <ChevronRight aria-hidden className="h-3.5 w-3.5 shrink-0 text-muted-foreground/60" />}
                <Link
                  to={c.to}
                  aria-current={isLast ? "page" : undefined}
                  className={
                    "flex min-h-9 min-w-0 items-center rounded-md px-1 text-sm [overflow-wrap:anywhere] " +
                    (isLast ? "font-medium text-foreground" : "text-muted-foreground")
                  }
                >
                  {c.label}
                </Link>
              </span>
            );
          })}
        </nav>
      )}
    </div>
  );
}
