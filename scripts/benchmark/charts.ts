import fs from "node:fs";
import path from "node:path";
import * as CSV from "../../src/index";

interface MitataRow {
  group: string;
  name: string;
  byteSize: number;
  p50Ns: number;
  mbPerSec: number;
}

interface RamRow {
  file: string;
  lib: string;
  mode: string;
  rows: number;
  elapsedMs?: number;
  mbPerSec?: number;
  rssDeltaMB: number;
  peakHeapDeltaMB: number;
  retainedHeapMB: number;
}

interface Point {
  key: string;
  label: string;
  speed: number;
  rss: number;
  kind: "csvjs" | "other";
  stalled?: boolean;
}

interface PanelSpec {
  title: string;
  subtitle: string;
  points: Point[];
  yLabel?: string;
  rafThreshold?: number;
}

const args = process.argv.slice(2);
const dataDirIdx = args.indexOf("--data-dir");
const dataDir = dataDirIdx !== -1 && args[dataDirIdx + 1] ? args[dataDirIdx + 1]! : "/tmp";
const outDir = path.resolve(import.meta.dir, "..", "..", "assets");
fs.mkdirSync(outDir, { recursive: true });

function readJson<T>(filePath: string): T {
  return JSON.parse(fs.readFileSync(filePath, "utf8")) as T;
}

function readJsonl<T>(filePath: string): T[] {
  if (!fs.existsSync(filePath)) return [];
  return fs
    .readFileSync(filePath, "utf8")
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l.length > 0 && l.startsWith("{"))
    .map((l) => JSON.parse(l) as T);
}

const LIB_META: Record<
  string,
  { mitataName: string; chartLabel: string; kind: "csvjs" | "other" }
> = {
  supacsv: { mitataName: "supacsv", chartLabel: "supacsv", kind: "csvjs" },
  "csvjs-str": { mitataName: "supacsv", chartLabel: "supacsv", kind: "csvjs" },
  "csvjs-wasm": { mitataName: "supacsv", chartLabel: "supacsv", kind: "csvjs" },
  d3: { mitataName: "d3-dsv", chartLabel: "d3-dsv", kind: "other" },
  papa: { mitataName: "PapaParse", chartLabel: "PapaParse", kind: "other" },
  csvparser: { mitataName: "csv-parser", chartLabel: "csv-parser", kind: "other" },
  neatcsv: { mitataName: "neat-csv", chartLabel: "neat-csv", kind: "other" },
  stdcsv: { mitataName: "@std/csv", chartLabel: "@std/csv", kind: "other" },
  csvsync: { mitataName: "csv (sync)", chartLabel: "csv", kind: "other" },
  fastcsv: { mitataName: "fast-csv", chartLabel: "fast-csv", kind: "other" },
  polars: { mitataName: "nodejs-polars", chartLabel: "nodejs-polars", kind: "other" },
};

const ALL_INMEM_LIBS = [
  "supacsv",
  "d3",
  "papa",
  "csvparser",
  "neatcsv",
  "stdcsv",
  "csvsync",
  "fastcsv",
  "polars",
] as const;

const ALL_ENCODE_LIBS = [
  "supacsv",
  "d3",
  "papa",
  "stdcsv",
  "csvsync",
  "fastcsv",
  "polars",
] as const;

const TRUE_STREAM_LIBS = [
  "supacsv",
  "papa",
  "csvparser",
  "stdcsv",
  "csvsync",
  "fastcsv",
] as const;

function escXml(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function niceTicks(maxVal: number, targetCount: number): number[] {
  const safeMax = maxVal <= 0 ? 1 : maxVal;
  const stepRaw = safeMax / targetCount;
  const mag = Math.pow(10, Math.floor(Math.log10(stepRaw)));
  const norm = stepRaw / mag;
  const step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10) * mag;
  const ticks: number[] = [];
  for (let v = 0; v <= safeMax * 1.06 + step * 0.01; v += step) {
    ticks.push(Number(v.toFixed(4)));
  }
  if (ticks.length < 2) ticks.push(Number(step.toFixed(4)));
  return ticks;
}

function formatTick(v: number): string {
  if (v === 0) return "0";
  if (v >= 1000) return `${Math.round(v)}`;
  if (Number.isInteger(v)) return `${v}`;
  return v.toFixed(v < 1 ? 2 : 1).replace(/\.?0+$/, "");
}

interface Box {
  x1: number;
  y1: number;
  x2: number;
  y2: number;
}

function boxesOverlap(a: Box, b: Box): boolean {
  return !(a.x2 < b.x1 || a.x1 > b.x2 || a.y2 < b.y1 || a.y1 > b.y2);
}

function renderPanel(
  panel: PanelSpec,
  ox: number,
  oy: number,
  pw: number,
  ph: number
): string {
  const pad = { l: 48, r: 16, t: 38, b: 36 };
  const plotX = ox + pad.l;
  const plotY = oy + pad.t;
  const plotW = pw - pad.l - pad.r;
  const plotH = ph - pad.t - pad.b;

  const maxSpeed = Math.max(...panel.points.map((p) => p.speed), 1);
  const maxRss = Math.max(
    ...panel.points.map((p) => p.rss),
    panel.rafThreshold ? panel.rafThreshold * 1.35 : 0.1
  );

  const xTicks = niceTicks(maxSpeed * 1.12, 4);
  const yTicks = niceTicks(maxRss * 1.16, 4);
  const domX = Math.max(maxSpeed * 1.1, xTicks[xTicks.length - 1]!);
  const domY = Math.max(maxRss * 1.12, yTicks[yTicks.length - 1]!);

  const sx = (v: number) => plotX + (v / domX) * plotW;
  // Inverted linear Y-axis: 0 at top, higher memory/rAF downward so top-right = faster & better
  const sy = (v: number) => plotY + (v / domY) * plotH;

  const out: string[] = [];

  // Panel title & subtitle
  out.push(
    `<text x="${plotX}" y="${oy + 16}" font-size="13" font-weight="650" fill="#0F172A">${escXml(panel.title)}</text>`
  );
  out.push(
    `<text x="${plotX}" y="${oy + 30}" font-size="10.5" fill="#64748B">${escXml(panel.subtitle)}</text>`
  );

  // Optional 60fps frame-drop stall zone (rAF > 16.7 ms)
  if (panel.rafThreshold !== undefined && panel.rafThreshold < domY) {
    const ty = sy(panel.rafThreshold);
    const zoneH = Math.max(0, plotY + plotH - ty);
    out.push(
      `<rect x="${plotX}" y="${ty.toFixed(1)}" width="${plotW}" height="${zoneH.toFixed(1)}" fill="#FEF2F2" opacity="0.72" />`
    );
  }

  // Subtle gridlines & ticks
  for (const tx of xTicks) {
    const px = sx(tx);
    if (px > plotX + plotW + 1) continue;
    if (tx > 0) {
      out.push(
        `<line x1="${px.toFixed(1)}" y1="${plotY}" x2="${px.toFixed(1)}" y2="${plotY + plotH}" stroke="#E2E8F0" stroke-width="0.75" stroke-dasharray="2,3" />`
      );
    }
    out.push(
      `<text x="${px.toFixed(1)}" y="${plotY + plotH + 14}" text-anchor="middle" font-size="10" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" fill="#64748B">${formatTick(tx)}</text>`
    );
  }
  for (const ty of yTicks) {
    const py = sy(ty);
    if (py > plotY + plotH + 1) continue;
    if (py < plotY + plotH - 1) {
      out.push(
        `<line x1="${plotX}" y1="${py.toFixed(1)}" x2="${plotX + plotW}" y2="${py.toFixed(1)}" stroke="#E2E8F0" stroke-width="0.75" stroke-dasharray="2,3" />`
      );
    }
    out.push(
      `<text x="${plotX - 7}" y="${(py + 3.5).toFixed(1)}" text-anchor="end" font-size="10" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" fill="#64748B">${formatTick(ty)}</text>`
    );
  }

  // Clean L-axes
  out.push(
    `<line x1="${plotX}" y1="${plotY}" x2="${plotX}" y2="${plotY + plotH}" stroke="#CBD5E1" stroke-width="1" />`
  );
  out.push(
    `<line x1="${plotX}" y1="${plotY + plotH}" x2="${plotX + plotW}" y2="${plotY + plotH}" stroke="#CBD5E1" stroke-width="1" />`
  );

  // Optional 60fps reference line
  let thresholdLabelBox: Box | null = null;
  if (panel.rafThreshold !== undefined && panel.rafThreshold < domY) {
    const ty = sy(panel.rafThreshold);
    out.push(
      `<line x1="${plotX}" y1="${ty.toFixed(1)}" x2="${plotX + plotW}" y2="${ty.toFixed(1)}" stroke="#EF4444" stroke-width="1" stroke-dasharray="4,3" opacity="0.75" />`
    );
    const labelText = "> 16.7 ms drops frames";
    const lx = plotX + plotW - 4;
    const ly = plotY + plotH - 6;
    out.push(
      `<text x="${lx.toFixed(1)}" y="${ly.toFixed(1)}" text-anchor="end" font-size="8.8" fill="#DC2626" opacity="0.82">${escXml(labelText)}</text>`
    );
    thresholdLabelBox = {
      x1: lx - labelText.length * 5.2 - 4,
      y1: ly - 10,
      x2: lx + 2,
      y2: ly + 2,
    };
  }

  // Axis labels
  out.push(
    `<text x="${(plotX + plotW / 2).toFixed(1)}" y="${oy + ph - 5}" text-anchor="middle" font-size="10" fill="#64748B">Speed (MB/s · faster →)</text>`
  );
  out.push(
    `<text x="${ox + 13}" y="${(plotY + plotH / 2).toFixed(1)}" text-anchor="middle" transform="rotate(-90 ${ox + 13} ${(plotY + plotH / 2).toFixed(1)})" font-size="10" fill="#64748B">${escXml(panel.yLabel ?? "Peak RSS Δ (MB) · leaner →")}</text>`
  );

  // Map coordinates
  const mapped = panel.points.map((p) => ({
    ...p,
    px: sx(p.speed),
    py: sy(p.rss),
  }));

  // Obstacle boxes for ALL plotted markers (including blue halos) so no text brushes a halo
  const obstacles: Box[] = mapped.map((p) => {
    const r = p.kind === "other" ? 6 : 10.5;
    return { x1: p.px - r, y1: p.py - r, x2: p.px + r, y2: p.py + r };
  });
  if (thresholdLabelBox) obstacles.push(thresholdLabelBox);

  // Label CSV.js first, then gray competitors highest speed -> lowest
  const placementOrder = [...mapped].sort((a, b) => {
    const pa = a.kind === "other" ? 0 : 1;
    const pb = b.kind === "other" ? 0 : 1;
    if (pa !== pb) return pb - pa;
    return b.speed - a.speed;
  });

  const placements = new Map<
    string,
    { lx: number; ly: number; anchor: "start" | "end" | "middle"; box: Box; dist: number }
  >();

  // Candidate offset ring (near direct offsets first, then radial offsets for crowded clusters)
  const offsets: Array<{ dx: number; dy: number; anchor: "start" | "end" | "middle" }> = [
    { dx: 12, dy: 3.5, anchor: "start" },
    { dx: 12, dy: -7, anchor: "start" },
    { dx: -12, dy: 3.5, anchor: "end" },
    { dx: -12, dy: -7, anchor: "end" },
    { dx: 0, dy: -14, anchor: "middle" },
    { dx: 0, dy: 15, anchor: "middle" },
    { dx: 8, dy: 14, anchor: "start" },
    { dx: -8, dy: 14, anchor: "end" },
    // Extended offsets for tight left-axis clusters (with leader lines)
    { dx: 18, dy: -10, anchor: "start" },
    { dx: 18, dy: 4, anchor: "start" },
    { dx: 18, dy: 16, anchor: "start" },
    { dx: 26, dy: -18, anchor: "start" },
    { dx: 26, dy: -4, anchor: "start" },
    { dx: 26, dy: 10, anchor: "start" },
    { dx: 26, dy: 22, anchor: "start" },
    { dx: 38, dy: -26, anchor: "start" },
    { dx: 38, dy: -12, anchor: "start" },
    { dx: 38, dy: 2, anchor: "start" },
    { dx: 38, dy: 16, anchor: "start" },
    { dx: 38, dy: 30, anchor: "start" },
    { dx: 54, dy: -32, anchor: "start" },
    { dx: 54, dy: -18, anchor: "start" },
    { dx: 54, dy: -4, anchor: "start" },
    { dx: 54, dy: 12, anchor: "start" },
    { dx: 54, dy: 26, anchor: "start" },
    { dx: 72, dy: -24, anchor: "start" },
    { dx: 72, dy: -8, anchor: "start" },
    { dx: 72, dy: 8, anchor: "start" },
    { dx: 72, dy: 24, anchor: "start" },
    { dx: -18, dy: -14, anchor: "end" },
    { dx: -18, dy: 16, anchor: "end" },
    { dx: -28, dy: -22, anchor: "end" },
    { dx: -28, dy: 22, anchor: "end" },
    { dx: 0, dy: -22, anchor: "middle" },
    { dx: 0, dy: 26, anchor: "middle" },
  ];

  for (const p of placementOrder) {
    const isOurs = p.kind !== "other";
    const charW = isOurs ? 6.4 : 5.9;
    const textW = p.label.length * charW + 4;
    const textH = 12;

    let best: { lx: number; ly: number; anchor: "start" | "end" | "middle"; box: Box; dist: number; cost: number } | null = null;

    for (const c of offsets) {
      const lx = p.px + c.dx;
      const ly = p.py + c.dy;
      let bx1 = lx;
      if (c.anchor === "end") bx1 = lx - textW;
      else if (c.anchor === "middle") bx1 = lx - textW / 2;
      const box: Box = {
        x1: bx1 - 2,
        y1: ly - textH + 1,
        x2: bx1 + textW + 2,
        y2: ly + 3,
      };

      // Strictly inside plot frame
      if (
        box.x1 < plotX + 2 ||
        box.x2 > plotX + plotW - 1 ||
        box.y1 < plotY + 1 ||
        box.y2 > plotY + plotH - 1
      ) {
        continue;
      }

      const hits = obstacles.some((o) => boxesOverlap(box, o));
      if (hits) continue;

      const dist = Math.hypot(c.dx, c.dy);
      // Slight preference for placing labels directly right of left-edge dots
      const cost = dist + (c.anchor === "start" && p.px < plotX + plotW * 0.45 ? 0 : 1.5);
      if (!best || cost < best.cost) {
        best = { lx, ly, anchor: c.anchor, box, dist, cost };
      }
    }

    // Fallback scan across vertical strips if all ring candidates collided
    if (!best) {
      for (let dx = 14; dx <= 120; dx += 14) {
        for (let dy = -60; dy <= 60; dy += 13) {
          const lx = p.px + dx;
          const ly = p.py + dy;
          const box: Box = {
            x1: lx - 2,
            y1: ly - textH + 1,
            x2: lx + textW + 2,
            y2: ly + 3,
          };
          if (
            box.x1 < plotX + 2 ||
            box.x2 > plotX + plotW - 1 ||
            box.y1 < plotY + 1 ||
            box.y2 > plotY + plotH - 1
          ) {
            continue;
          }
          if (!obstacles.some((o) => boxesOverlap(box, o))) {
            const dist = Math.hypot(dx, dy);
            best = { lx, ly, anchor: "start", box, dist, cost: dist };
            break;
          }
        }
        if (best) break;
      }
    }

    if (!best) {
      const lx = Math.min(plotX + plotW - textW - 2, Math.max(plotX + 4, p.px + 8));
      const ly = Math.min(plotY + plotH - 4, Math.max(plotY + 12, p.py - 6));
      const box: Box = { x1: lx - 2, y1: ly - textH + 1, x2: lx + textW + 2, y2: ly + 3 };
      best = { lx, ly, anchor: "start", box, dist: Math.hypot(lx - p.px, ly - p.py), cost: 999 };
    }

    obstacles.push(best.box);
    placements.set(p.key, best);
  }

  // Draw leader lines first (behind markers & text)
  for (const p of mapped) {
    const pl = placements.get(p.key);
    if (!pl) continue;
    if (pl.dist > 14) {
      const targetX =
        pl.anchor === "start"
          ? pl.lx - 3
          : pl.anchor === "end"
            ? pl.lx + 3
            : pl.lx;
      const targetY = pl.ly - 3.5;
      const stroke = p.kind === "other" ? "#CBD5E1" : "#93C5FD";
      out.push(
        `<line x1="${p.px.toFixed(1)}" y1="${p.py.toFixed(1)}" x2="${targetX.toFixed(1)}" y2="${targetY.toFixed(1)}" stroke="${stroke}" stroke-width="0.9" />`
      );
    }
  }

  // Draw competitor markers first so blue supacsv always sits cleanly on top
  for (const p of mapped) {
    if (p.kind !== "other") continue;
    const dotFill = p.stalled ? "#EF4444" : "#9CA3AF";
    out.push(
      `<circle cx="${p.px.toFixed(1)}" cy="${p.py.toFixed(1)}" r="3.8" fill="${dotFill}" stroke="#FFFFFF" stroke-width="1" />`
    );
  }

  // Draw single blue diamond for supacsv
  for (const p of mapped) {
    if (p.kind !== "csvjs") continue;
    const x = p.px;
    const y = p.py;
    out.push(
      `<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="9.5" fill="#2563EB" opacity="0.14" />`
    );
    out.push(
      `<polygon points="${x.toFixed(1)},${(y - 5.8).toFixed(1)} ${(x + 5.8).toFixed(1)},${y.toFixed(1)} ${x.toFixed(1)},${(y + 5.8).toFixed(1)} ${(x - 5.8).toFixed(1)},${y.toFixed(1)}" fill="#2563EB" stroke="#FFFFFF" stroke-width="1.2" />`
    );
  }

  // Draw text labels last (always crisp and readable)
  for (const p of mapped) {
    const pl = placements.get(p.key);
    if (!pl) continue;
    const isOurs = p.kind === "csvjs";
    const fill = isOurs ? "#1D4ED8" : p.stalled ? "#B91C1C" : "#6B7280";
    const weight = isOurs ? "650" : "450";
    const size = isOurs ? "10.5" : "9.8";
    out.push(
      `<text x="${pl.lx.toFixed(1)}" y="${pl.ly.toFixed(1)}" text-anchor="${pl.anchor}" font-size="${size}" font-weight="${weight}" fill="${fill}">${escXml(p.label)}</text>`
    );
  }

  return out.join("\n");
}

export function renderGridSvg(
  title: string,
  subtitle: string,
  panels: PanelSpec[],
  cols: number,
  directionCue = "↗ Top-right = faster & leaner"
): string {
  const rows = Math.ceil(panels.length / cols);
  const marginX = 20;
  const headerH = 56;
  const gapX = 24;
  const gapY = 22;
  const panelW = 448;
  const panelH = 238;
  const W = marginX * 2 + cols * panelW + (cols - 1) * gapX;
  const H = headerH + rows * panelH + (rows - 1) * gapY + 16;

  const body: string[] = [];

  // Header
  body.push(
    `<text x="${marginX}" y="26" font-size="16" font-weight="700" fill="#0F172A">${escXml(title)}</text>`
  );
  body.push(
    `<text x="${marginX}" y="43" font-size="11" fill="#64748B">${escXml(subtitle)}</text>`
  );

  // Right-aligned direction cue (no legend needed; every point is labeled directly in-panel)
  const legRight = W - marginX;
  body.push(
    `<text x="${legRight}" y="43" text-anchor="end" font-size="10.5" fill="#64748B">${escXml(directionCue)}</text>`
  );
  body.push(
    `<line x1="${marginX}" y1="${headerH - 4}" x2="${W - marginX}" y2="${headerH - 4}" stroke="#E2E8F0" stroke-width="1" />`
  );

  for (let i = 0; i < panels.length; i++) {
    const col = i % cols;
    const row = Math.floor(i / cols);
    const ox = marginX + col * (panelW + gapX);
    const oy = headerH + 6 + row * (panelH + gapY);
    body.push(renderPanel(panels[i]!, ox, oy, panelW, panelH));
  }

  return [
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" font-family="-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif">`,
    `<rect x="0.5" y="0.5" width="${W - 1}" height="${H - 1}" rx="10" fill="#FFFFFF" stroke="#E2E8F0" />`,
    ...body,
    `</svg>`,
    "",
  ].join("\n");
}

function buildInMemPoints(
  mitataRows: MitataRow[],
  ramRows: RamRow[],
  groupPrefix: string,
  filename: string,
  libs: readonly string[] = ALL_INMEM_LIBS
): Point[] {
  const pts: Point[] = [];
  for (const libKey of libs) {
    const meta = LIB_META[libKey]!;
    const speedRow = mitataRows.find(
      (r) => r.group === groupPrefix && r.name === meta.mitataName
    );
    const ramRow = ramRows.find((r) => r.file === filename && r.lib === libKey);
    if (!speedRow || !ramRow) continue;
    pts.push({
      key: libKey,
      label: meta.chartLabel,
      speed: Number(speedRow.mbPerSec.toFixed(1)),
      rss: ramRow.rssDeltaMB,
      kind: meta.kind,
    });
  }
  return pts;
}

function buildStreamPoints(
  ramRows: RamRow[],
  filename: string,
  libs: readonly string[] = ALL_INMEM_LIBS
): Point[] {
  const pts: Point[] = [];
  for (const libKey of libs) {
    const meta = LIB_META[libKey]!;
    const row = ramRows.find((r) => r.file === filename && r.lib === libKey);
    if (!row || row.mbPerSec === undefined) continue;
    pts.push({
      key: libKey,
      label: meta.chartLabel,
      speed: Number(row.mbPerSec.toFixed(1)),
      rss: row.rssDeltaMB,
      kind: meta.kind,
    });
  }
  return pts;
}

function generateForRuntime(
  rt: "bun" | "node",
  rtTitle: string,
  mitataPath: string,
  inmemPath: string,
  stream1mPath: string,
  stream10mPath: string
): void {
  const mitata = readJson<{ results: MitataRow[] }>(mitataPath).results;
  const inmem = readJsonl<RamRow>(inmemPath);
  const s1m = readJsonl<RamRow>(stream1mPath);
  const s10m = readJsonl<RamRow>(stream10mPath);

  const csvPanels: PanelSpec[] = [
    {
      title: "iris.csv (small)",
      subtitle: "3.8 KB · 150 rows · objects (strings)",
      points: buildInMemPoints(
        mitata,
        inmem,
        "S1-CSV: iris.csv (3.8 KB) — parse (header: true, cast: false)",
        "iris.csv"
      ),
    },
    {
      title: "titanic.csv (small, quoted)",
      subtitle: "59 KB · 891 rows · objects (strings)",
      points: buildInMemPoints(
        mitata,
        inmem,
        "S2-CSV: titanic.csv (59 KB) — parse (header: true, cast: false)",
        "titanic.csv"
      ),
    },
    {
      title: "diamonds.csv (medium)",
      subtitle: "2.7 MB · 53,940 rows · objects (strings)",
      points: buildInMemPoints(
        mitata,
        inmem,
        "M3-CSV: diamonds.csv (2.7 MB) — parse (header: true, cast: false)",
        "diamonds.csv"
      ),
    },
    {
      title: "customers-100k.csv (large)",
      subtitle: "16.9 MB · 100,000 rows · objects (strings)",
      points: buildInMemPoints(
        mitata,
        inmem,
        "L3-CSV: customers-100k (16.9 MB) — parse (header: true, cast: false)",
        "customers-100000.csv"
      ),
    },
    {
      title: "customers-1M.csv (streamed)",
      subtitle: "165 MB · 1M rows · streamed",
      points: buildStreamPoints(s1m, "customers-1000000.csv", ALL_INMEM_LIBS),
    },
    {
      title: "customers-10M.csv (streamed)",
      subtitle: "1.65 GB · 10M rows · streamed (d3-dsv & neat-csv OOM)",
      points: buildStreamPoints(s10m, "customers-10000000.csv", TRUE_STREAM_LIBS),
    },
  ];

  const svg = renderGridSvg(
    `CSV parsing: speed vs. peak RSS Δ (${rtTitle})`,
    "Apple M3 Max (arm64) · Throughput from mitata p50 / streamed p50 · Peak RSS Δ from isolated subprocesses",
    csvPanels,
    2
  );
  if (fs.existsSync(stream1mPath) && fs.existsSync(stream10mPath)) {
    const outPath = path.join(outDir, `speed-vs-ram-${rt}.svg`);
    fs.writeFileSync(outPath, svg, "utf8");
    console.log(`wrote ${outPath}`);
  }
}

function generateEncodeForRuntime(
  rt: "bun" | "node",
  rtTitle: string,
  mitataPath: string,
  encodeRamPath: string
): void {
  if (!fs.existsSync(encodeRamPath)) return;
  const mitata = readJson<{ results: MitataRow[] }>(mitataPath).results;
  const encodeRam = readJsonl<RamRow>(encodeRamPath);

  const encodePanels: PanelSpec[] = [
    {
      title: "iris.csv (small)",
      subtitle: "3.8 KB · 150 rows · encode objects",
      points: buildInMemPoints(
        mitata,
        encodeRam,
        "S1-CSV: iris.csv (3.8 KB) — encode (objects)",
        "iris.csv",
        ALL_ENCODE_LIBS
      ),
    },
    {
      title: "titanic.csv (small, quoted)",
      subtitle: "59 KB · 891 rows · encode objects",
      points: buildInMemPoints(
        mitata,
        encodeRam,
        "S2-CSV: titanic.csv (59 KB) — encode (objects)",
        "titanic.csv",
        ALL_ENCODE_LIBS
      ),
    },
    {
      title: "diamonds.csv (medium)",
      subtitle: "2.7 MB · 53,940 rows · encode objects",
      points: buildInMemPoints(
        mitata,
        encodeRam,
        "M3-CSV: diamonds.csv (2.7 MB) — encode (objects)",
        "diamonds.csv",
        ALL_ENCODE_LIBS
      ),
    },
    {
      title: "customers-100k.csv (large)",
      subtitle: "16.9 MB · 100,000 rows · encode objects",
      points: buildInMemPoints(
        mitata,
        encodeRam,
        "L3-CSV: customers-100k (16.9 MB) — encode (objects)",
        "customers-100000.csv",
        ALL_ENCODE_LIBS
      ),
    },
  ];

  const svg = renderGridSvg(
    `CSV encoding: speed vs. peak RSS Δ (${rtTitle})`,
    "Apple M3 Max (arm64) · Throughput from mitata p50 · Peak RSS Δ from isolated subprocesses",
    encodePanels,
    2
  );
  const outPath = path.join(outDir, `encode-speed-vs-ram-${rt}.svg`);
  fs.writeFileSync(outPath, svg, "utf8");
  console.log(`wrote ${outPath}`);
}

interface ChromeBenchRow {
  dataset: string;
  sizeBytes: number;
  mode: string;
  worker: boolean;
  wallMs: number;
  maxFrameDeltaMs: number;
  heapDeltaMB: number;
  rows: number;
}

function generateForChrome(chromeJsonPath: string): void {
  const payload = readJson<{ userAgent: string; results: ChromeBenchRow[] }>(chromeJsonPath);
  const byDataset = new Map<string, ChromeBenchRow[]>();
  for (const r of payload.results) {
    const list = byDataset.get(r.dataset);
    if (list) list.push(r);
    else byDataset.set(r.dataset, [r]);
  }

  const meta: Array<{ file: string; title: string; subtitle: string }> = [
    { file: "iris.csv", title: "iris.csv (small)", subtitle: "3.8 KB · 150 rows · inline (< 3 MB)" },
    { file: "titanic.csv", title: "titanic.csv (small, quoted)", subtitle: "59 KB · 891 rows · inline (< 3 MB)" },
    { file: "diamonds.csv", title: "diamonds.csv (medium)", subtitle: "2.6 MB · 53,940 rows · inline (< 3 MB)" },
    { file: "airports.csv", title: "airports.csv (UTF-8)", subtitle: "12.2 MB · 86,436 rows · Web Worker (>= 3 MB)" },
    { file: "customers-100000.csv", title: "customers-100k.csv (large)", subtitle: "16.5 MB · 100,000 rows · Web Worker (>= 3 MB)" },
    { file: "customers-100000.tsv", title: "customers-100k.tsv (large TSV)", subtitle: "16.4 MB · 100,000 rows · Web Worker (>= 3 MB)" },
  ];

  const panels: PanelSpec[] = [];
  for (const m of meta) {
    const rows = byDataset.get(m.file);
    if (!rows || rows.length === 0) continue;
    const points: Point[] = rows.map((r) => {
      const mb = r.sizeBytes / (1024 * 1024);
      const speed = Number((mb / (r.wallMs / 1000)).toFixed(1));
      const isOurs = r.mode.startsWith("supacsv");
      return {
        key: r.mode,
        label: isOurs ? "supacsv/client" : r.mode,
        speed,
        rss: Number(r.maxFrameDeltaMs.toFixed(1)),
        kind: isOurs ? "csvjs" : "other",
        stalled: !isOurs && r.maxFrameDeltaMs > 17.0,
      };
    });
    panels.push({
      title: m.title,
      subtitle: m.subtitle,
      points,
      yLabel: "Max rAF (ms) · smoother →",
      rafThreshold: 16.7,
    });
  }

  const svg = renderGridSvg(
    "Browser parsing: speed vs. UI frame stall (Chrome 158)",
    "Apple M3 Max (arm64) · objects (strings) · Red points drop 60fps frames (> 16.7 ms max rAF)",
    panels,
    2,
    "↗ Top-right = faster & 60fps smooth"
  );
  const outPath = path.join(outDir, "speed-vs-ram-chrome.svg");
  fs.writeFileSync(outPath, svg, "utf8");
  console.log(`wrote ${outPath}`);
}

function generateEncodeForChrome(chromeEncodeJsonPath: string): void {
  const payload = readJson<{ userAgent: string; results: ChromeBenchRow[] }>(chromeEncodeJsonPath);
  const byDataset = new Map<string, ChromeBenchRow[]>();
  for (const r of payload.results) {
    const list = byDataset.get(r.dataset);
    if (list) list.push(r);
    else byDataset.set(r.dataset, [r]);
  }

  const meta: Array<{ file: string; title: string; subtitle: string }> = [
    { file: "iris.csv", title: "iris.csv (small)", subtitle: "3.8 KB · 150 rows · inline" },
    { file: "titanic.csv", title: "titanic.csv (small, quoted)", subtitle: "59 KB · 891 rows · inline" },
    { file: "diamonds.csv", title: "diamonds.csv (medium)", subtitle: "2.6 MB · 53,940 rows · Web Worker pool" },
    { file: "airports.csv", title: "airports.csv (UTF-8)", subtitle: "12.2 MB · 86,436 rows · Web Worker pool" },
    { file: "customers-100000.csv", title: "customers-100k.csv (large)", subtitle: "16.5 MB · 100,000 rows · Web Worker pool" },
    { file: "customers-100000.tsv", title: "customers-100k.tsv (large TSV)", subtitle: "16.4 MB · 100,000 rows · Web Worker pool" },
  ];

  const panels: PanelSpec[] = [];
  for (const m of meta) {
    const rows = byDataset.get(m.file);
    if (!rows || rows.length === 0) continue;
    const points: Point[] = rows.map((r) => {
      const mb = r.sizeBytes / (1024 * 1024);
      const speed = Number((mb / (r.wallMs / 1000)).toFixed(1));
      const isOurs = r.mode.startsWith("supacsv");
      return {
        key: r.mode,
        label: isOurs ? "supacsv/client" : r.mode,
        speed,
        rss: Number(r.maxFrameDeltaMs.toFixed(1)),
        kind: isOurs ? "csvjs" : "other",
        stalled: !isOurs && r.maxFrameDeltaMs > 17.0,
      };
    });
    panels.push({
      title: m.title,
      subtitle: m.subtitle,
      points,
      yLabel: "Max rAF (ms) · smoother →",
      rafThreshold: 16.7,
    });
  }

  const svg = renderGridSvg(
    "Browser encoding: speed vs. UI frame stall (Chrome 158)",
    "Apple M3 Max (arm64) · encode objects to Blob · Red points drop 60fps frames (> 16.7 ms max rAF)",
    panels,
    2,
    "↗ Top-right = faster & 60fps smooth"
  );
  const outPath = path.join(outDir, "encode-speed-vs-ram-chrome.svg");
  fs.writeFileSync(outPath, svg, "utf8");
  console.log(`wrote ${outPath}`);
}

function loadBenchmarkCsv(fileName: string): Record<string, any>[] {
  const csvPath = path.resolve(import.meta.dir, "..", "..", "benchmarks", fileName);
  return CSV.parse(fs.readFileSync(csvPath, "utf8"), { header: true, cast: true }) as Record<string, any>[];
}

function generateFromRuntimeCsv(rt: "bun" | "node", rtTitle: string): void {
  const rows = loadBenchmarkCsv(`${rt}.csv`);
  const pickPoints = (op: string, dataset: string, header: boolean, cast?: boolean): Point[] => {
    const matched = rows.filter(
      (r) =>
        r.operation === op &&
        r.dataset === dataset &&
        r.header === header &&
        (cast === undefined || r.cast === cast) &&
        r.mb_per_sec !== "" &&
        r.peak_rss_delta_mb !== ""
    );
    const seen = new Set<string>();
    const pts: Point[] = [];
    for (const r of matched) {
      const label = String(r.parser);
      if (seen.has(label)) continue;
      seen.add(label);
      const isOurs = label === "supacsv" || label === "supacsv/parallel";
      pts.push({
        key: label,
        label: isOurs ? "supacsv" : label,
        speed: Number(r.mb_per_sec),
        rss: Number(r.peak_rss_delta_mb),
        kind: isOurs ? "csvjs" : "other",
      });
    }
    return pts;
  };

  const parsePanels: PanelSpec[] = [
    {
      title: "iris.csv (small)",
      subtitle: "3.8 KB · 150 rows · objects (strings)",
      points: pickPoints("parse", "iris.csv", true, false),
    },
    {
      title: "diamonds.csv (medium)",
      subtitle: "2.7 MB · 53,940 rows · objects (strings)",
      points: pickPoints("parse", "diamonds.csv", true, false),
    },
    {
      title: "customers-100k.csv (large)",
      subtitle: "16.5 MB · 100,000 rows · objects (strings)",
      points: pickPoints("parse", "customers-100000.csv", true, false),
    },
    {
      title: "customers-10M.csv (streamed)",
      subtitle: "1.65 GB · 10M rows · streamed (d3-dsv & neat-csv OOM)",
      points: pickPoints("stream", "customers-10000000.csv", true, false),
    },
    {
      title: "customers-100k.csv (columnar)",
      subtitle: "16.5 MB · 100,000 rows · parallel columnar",
      points: pickPoints("columnar", "customers-100000.csv", true, true),
    },
    {
      title: "customers-1M.csv (columnar)",
      subtitle: "165 MB · 1M rows · parallel columnar",
      points: pickPoints("columnar", "customers-1000000.csv", true, true),
    },
  ];

  const parseSvg = renderGridSvg(
    `CSV parsing: speed vs. peak RSS Δ (${rtTitle})`,
    "Apple M3 Max (arm64) · Throughput from mitata p50 / streamed p50 · Peak RSS Δ from isolated subprocesses",
    parsePanels,
    2
  );
  const parseOut = path.join(outDir, `speed-vs-ram-${rt}.svg`);
  fs.writeFileSync(parseOut, parseSvg, "utf8");
  console.log(`wrote ${parseOut}`);

  const encodePanels: PanelSpec[] = [
    {
      title: "iris.csv (small)",
      subtitle: "3.8 KB · 150 rows · encode objects",
      points: pickPoints("encode", "iris.csv", true),
    },
    {
      title: "titanic.csv (small, quoted)",
      subtitle: "59 KB · 891 rows · encode objects",
      points: pickPoints("encode", "titanic.csv", true),
    },
    {
      title: "diamonds.csv (medium)",
      subtitle: "2.7 MB · 53,940 rows · encode objects",
      points: pickPoints("encode", "diamonds.csv", true),
    },
    {
      title: "customers-100k.csv (large)",
      subtitle: "16.9 MB · 100,000 rows · encode objects",
      points: pickPoints("encode", "customers-100000.csv", true),
    },
  ];

  const encodeSvg = renderGridSvg(
    `CSV encoding: speed vs. peak RSS Δ (${rtTitle})`,
    "Apple M3 Max (arm64) · Throughput from mitata p50 · Peak RSS Δ from isolated subprocesses",
    encodePanels,
    2
  );
  const encodeOut = path.join(outDir, `encode-speed-vs-ram-${rt}.svg`);
  fs.writeFileSync(encodeOut, encodeSvg, "utf8");
  console.log(`wrote ${encodeOut}`);
}

function generateFromChromeCsv(): void {
  const rows = loadBenchmarkCsv("chrome.csv");

  const parseMeta: Array<{ file: string; op: string; title: string; subtitle: string }> = [
    { file: "iris.csv", op: "parse", title: "iris.csv (small)", subtitle: "3.8 KB · 150 rows · inline (< 3 MB)" },
    { file: "titanic.csv", op: "parse", title: "titanic.csv (small, quoted)", subtitle: "59 KB · 891 rows · inline (< 3 MB)" },
    { file: "diamonds.csv", op: "parse", title: "diamonds.csv (medium)", subtitle: "2.6 MB · 53,940 rows · inline (< 3 MB)" },
    { file: "airports.csv", op: "stream", title: "airports.csv (UTF-8)", subtitle: "12.2 MB · 86,436 rows · Web Worker (>= 3 MB)" },
    { file: "customers-100000.csv", op: "stream", title: "customers-100k.csv (large)", subtitle: "16.5 MB · 100,000 rows · Web Worker (>= 3 MB)" },
    { file: "customers-100000.tsv", op: "stream", title: "customers-100k.tsv (large TSV)", subtitle: "16.4 MB · 100,000 rows · Web Worker (>= 3 MB)" },
  ];

  const parsePanels: PanelSpec[] = parseMeta.map((m) => {
    const matched = rows.filter(
      (r) => r.operation === m.op && r.dataset === m.file && r.header === true && r.cast === false
    );
    const points: Point[] = matched.map((r) => {
      const parser = String(r.parser);
      const isOurs = parser.startsWith("supacsv");
      const raf = Number(r.max_raf_ms);
      return {
        key: parser,
        label: isOurs ? "supacsv/client" : parser,
        speed: Number(r.mb_per_sec),
        rss: raf,
        kind: isOurs ? "csvjs" : "other",
        stalled: !isOurs && raf > 17.0,
      };
    });
    return {
      title: m.title,
      subtitle: m.subtitle,
      points,
      yLabel: "Max rAF (ms) · smoother →",
      rafThreshold: 16.7,
    };
  });

  const parseSvg = renderGridSvg(
    "Browser parsing: speed vs. UI frame stall (Chrome 158)",
    "Apple M3 Max (arm64) · objects (strings) · Red points drop 60fps frames (> 16.7 ms max rAF)",
    parsePanels,
    2,
    "↗ Top-right = faster & 60fps smooth"
  );
  const parseOut = path.join(outDir, "speed-vs-ram-chrome.svg");
  fs.writeFileSync(parseOut, parseSvg, "utf8");
  console.log(`wrote ${parseOut}`);

  const encodeMeta: Array<{ file: string; title: string; subtitle: string }> = [
    { file: "iris.csv", title: "iris.csv (small)", subtitle: "3.8 KB · 150 rows · inline" },
    { file: "titanic.csv", title: "titanic.csv (small, quoted)", subtitle: "59 KB · 891 rows · inline" },
    { file: "diamonds.csv", title: "diamonds.csv (medium)", subtitle: "2.6 MB · 53,940 rows · Web Worker pool" },
    { file: "airports.csv", title: "airports.csv (UTF-8)", subtitle: "12.2 MB · 86,436 rows · Web Worker pool" },
    { file: "customers-100000.csv", title: "customers-100k.csv (large)", subtitle: "16.5 MB · 100,000 rows · Web Worker pool" },
    { file: "customers-100000.tsv", title: "customers-100k.tsv (large TSV)", subtitle: "16.4 MB · 100,000 rows · Web Worker pool" },
  ];

  const encodePanels: PanelSpec[] = encodeMeta.map((m) => {
    const matched = rows.filter(
      (r) => r.operation === "encode" && r.dataset === m.file && r.header === true
    );
    const points: Point[] = matched.map((r) => {
      const parser = String(r.parser);
      const isOurs = parser.startsWith("supacsv");
      const raf = Number(r.max_raf_ms);
      return {
        key: parser,
        label: isOurs ? "supacsv/client" : parser,
        speed: Number(r.mb_per_sec),
        rss: raf,
        kind: isOurs ? "csvjs" : "other",
        stalled: !isOurs && raf > 17.0,
      };
    });
    return {
      title: m.title,
      subtitle: m.subtitle,
      points,
      yLabel: "Max rAF (ms) · smoother →",
      rafThreshold: 16.7,
    };
  });

  const encodeSvg = renderGridSvg(
    "Browser encoding: speed vs. UI frame stall (Chrome 158)",
    "Apple M3 Max (arm64) · encode objects to Blob · Red points drop 60fps frames (> 16.7 ms max rAF)",
    encodePanels,
    2,
    "↗ Top-right = faster & 60fps smooth"
  );
  const encodeOut = path.join(outDir, "encode-speed-vs-ram-chrome.svg");
  fs.writeFileSync(encodeOut, encodeSvg, "utf8");
  console.log(`wrote ${encodeOut}`);
}

if (import.meta.main) {
  generateFromRuntimeCsv("bun", "Bun 1.4.5");
  generateFromRuntimeCsv("node", "Node v26.14.0");
  generateFromChromeCsv();
}
