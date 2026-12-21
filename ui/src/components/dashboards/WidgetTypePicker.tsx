/**
 * WidgetTypePicker — choose a widget type when adding a widget.
 *
 * A dialog of the widget types with an icon and a one-line
 * description, so the author picks intent first; the editor then seeds a
 * sensibly-sized widget of that type.
 */

import {
  Activity,
  BarChart3,
  CircleSlash,
  Filter,
  Globe,
  Grid3x3,
  Hash,
  Layers,
  LineChart,
  Map as MapIcon,
  PieChart,
  Table,
  TrendingUp,
} from "lucide-react";

import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";

export type WidgetType =
  | "big_number"
  | "line"
  | "bar"
  | "stacked_bar"
  | "bar_line"
  | "pie"
  | "donut"
  | "table"
  | "world_map"
  | "sparkline"
  | "heatmap"
  | "funnel"
  | "region_map";

const TYPES: {
  type: WidgetType;
  label: string;
  hint: string;
  Icon: typeof Hash;
}[] = [
  {
    type: "big_number",
    label: "Big number",
    hint: "A single headline metric.",
    Icon: Hash,
  },
  {
    type: "sparkline",
    label: "Sparkline tile",
    hint: "A number with its trend and change.",
    Icon: TrendingUp,
  },
  {
    type: "line",
    label: "Line chart",
    hint: "A value over an ordered axis.",
    Icon: LineChart,
  },
  {
    type: "bar",
    label: "Bar chart",
    hint: "A value compared across categories.",
    Icon: BarChart3,
  },
  {
    type: "stacked_bar",
    label: "Stacked bar",
    hint: "Several value columns stacked per x.",
    Icon: Layers,
  },
  {
    type: "bar_line",
    label: "Bar + line",
    hint: "A bar metric and a line metric, dual axis.",
    Icon: Activity,
  },
  {
    type: "heatmap",
    label: "Heatmap",
    hint: "A value per cell of two categories.",
    Icon: Grid3x3,
  },
  {
    type: "funnel",
    label: "Funnel",
    hint: "Steps, each a share of the first.",
    Icon: Filter,
  },
  {
    type: "pie",
    label: "Pie chart",
    hint: "Share of total across categories.",
    Icon: PieChart,
  },
  {
    type: "donut",
    label: "Donut chart",
    hint: "Pie with a hollow center.",
    Icon: CircleSlash,
  },
  {
    type: "table",
    label: "Table",
    hint: "The raw query result, all columns.",
    Icon: Table,
  },
  {
    type: "world_map",
    label: "World map",
    hint: "Country choropleth by ISO code.",
    Icon: Globe,
  },
  {
    type: "region_map",
    label: "Region map",
    hint: "Your own regions, from a GeoJSON file.",
    Icon: MapIcon,
  },
];

interface WidgetTypePickerProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onPick: (type: WidgetType) => void;
}

export function WidgetTypePicker({
  open,
  onOpenChange,
  onPick,
}: WidgetTypePickerProps) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Add a widget</DialogTitle>
          <DialogDescription>Pick a type to start with.</DialogDescription>
        </DialogHeader>
        <div className="grid grid-cols-2 gap-3">
          {TYPES.map(({ type, label, hint, Icon }) => (
            <button
              key={type}
              type="button"
              onClick={() => onPick(type)}
              className="flex flex-col gap-1 rounded-md border border-border bg-card p-4 text-left transition-colors hover:border-primary hover:bg-muted"
            >
              <Icon className="h-5 w-5 text-muted-foreground" />
              <span className="text-sm font-medium">{label}</span>
              <span className="text-xs text-muted-foreground">{hint}</span>
            </button>
          ))}
        </div>
      </DialogContent>
    </Dialog>
  );
}
