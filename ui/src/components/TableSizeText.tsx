/**
 * TableSizeText: a table's row count and size as compact text, from the
 * catalog listing ("1.4k rows · 2.1 MB"). Renders nothing when the
 * listing carries neither.
 */

import { formatBytes, formatCompactCount } from "@/lib/format";
import type { CatalogTable } from "@/lib/queries";

export function hasTableSize(t: Pick<CatalogTable, "size_bytes" | "row_count">): boolean {
  return t.row_count != null || t.size_bytes != null;
}

export function TableSizeText({ table }: { table: Pick<CatalogTable, "size_bytes" | "row_count"> }) {
  if (!hasTableSize(table)) return null;
  return (
    <span className="font-mono text-xs text-muted-foreground">
      {table.row_count != null && (
        <span data-testid="table-row-count">
          {formatCompactCount(table.row_count)} {table.row_count === 1 ? "row" : "rows"}
        </span>
      )}
      {table.row_count != null && table.size_bytes != null && " · "}
      {table.size_bytes != null && <span data-testid="table-size">{formatBytes(table.size_bytes)}</span>}
    </span>
  );
}
