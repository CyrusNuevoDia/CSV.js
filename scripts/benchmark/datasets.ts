import fs from "node:fs";
import path from "node:path";
import * as CSV from "../../src/index";

interface DatasetSpec {
  name: string;
  urls: string[];
  description: string;
  generateTSV?: boolean;
  scaledMultipliers?: Array<{ name: string; multiplier: number }>;
}

const DATASETS: DatasetSpec[] = [
  {
    name: "iris.csv",
    urls: ["https://raw.githubusercontent.com/mwaskom/seaborn-data/master/iris.csv"],
    description: "Small (~3.9 KB, 150 rows, 5 cols)",
    generateTSV: true,
  },
  {
    name: "titanic.csv",
    urls: ["https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv"],
    description: "Small messy (~59 KB, 891 rows, 12 cols, quoted names & empties)",
    generateTSV: true,
  },
  {
    name: "diamonds.csv",
    urls: ["https://raw.githubusercontent.com/mwaskom/seaborn-data/master/diamonds.csv"],
    description: "Medium (~2.7 MB, 53.9k rows, 10 cols)",
    generateTSV: true,
  },
  {
    name: "airports.csv",
    urls: [
      "https://davidmegginson.github.io/ourairports-data/airports.csv",
      "https://raw.githubusercontent.com/davidmegginson/ourairports-data/main/airports.csv",
    ],
    description: "Large messy (~12.5 MB, ~86k rows, 18 cols, Unicode/URLs/quotes)",
  },
  {
    name: "customers-100000.csv",
    urls: [
      "https://raw.githubusercontent.com/gakudo-ai/open-datasets/refs/heads/main/customers-100000.csv",
    ],
    description: "Big uDSV benchmark (~16.9 MB, 100k rows, 12 cols)",
    generateTSV: true,
    scaledMultipliers: [
      { name: "customers-1000000.csv", multiplier: 10 },
      { name: "customers-10000000.csv", multiplier: 100 },
    ],
  },
];

const outDir = path.join(import.meta.dir, "..", "datasets");
fs.mkdirSync(outDir, { recursive: true });

function encodeMinimalTSVCell(cell: string): string {
  if (
    cell.includes("\t") ||
    cell.includes('"') ||
    cell.includes("\n") ||
    cell.includes("\r")
  ) {
    return `"${cell.replace(/"/g, '""')}"`;
  }
  return cell;
}

function writeTSVCounterpart(csvPath: string): void {
  const tsvName = path.basename(csvPath, ".csv") + ".tsv";
  const tsvPath = path.join(path.dirname(csvPath), tsvName);
  if (fs.existsSync(tsvPath) && fs.statSync(tsvPath).size > 0) {
    const bytes = fs.statSync(tsvPath).size;
    console.log(`cached  ${tsvName.padEnd(22)} ${(bytes / 1024).toFixed(1).padStart(9)} KB  (TSV)`);
    return;
  }

  const csvText = fs.readFileSync(csvPath, "utf8");
  const rows = CSV.parse(csvText, { delimiter: ",", header: false, cast: false }) as string[][];
  const lines = new Array<string>(rows.length);
  for (let r = 0; r < rows.length; r++) {
    const row = rows[r]!;
    let line = encodeMinimalTSVCell(row[0] ?? "");
    for (let c = 1; c < row.length; c++) {
      line += "\t" + encodeMinimalTSVCell(row[c] ?? "");
    }
    lines[r] = line;
  }
  const tsvText = lines.join("\n") + "\n";
  fs.writeFileSync(tsvPath, tsvText, "utf8");
  const bytes = Buffer.byteLength(tsvText, "utf8");
  console.log(`created ${tsvName.padEnd(22)} ${(bytes / 1024).toFixed(1).padStart(9)} KB  (${rows.length} lines, TSV)`);
}

async function fetchDataset(spec: DatasetSpec): Promise<void> {
  const outPath = path.join(outDir, spec.name);
  if (fs.existsSync(outPath) && fs.statSync(outPath).size > 0) {
    const bytes = fs.statSync(outPath).size;
    console.log(`cached  ${spec.name.padEnd(22)} ${(bytes / 1024).toFixed(1).padStart(9)} KB  (${spec.description})`);
  } else {
    let lastErr: unknown;
    let fetched = false;
    for (const url of spec.urls) {
      try {
        const res = await fetch(url);
        if (!res.ok) {
          throw new Error(`HTTP ${res.status} ${res.statusText}`);
        }
        const text = await res.text();
        if (text.length === 0 || text.trimStart().startsWith("<!DOCTYPE") || text.trimStart().startsWith("<html")) {
          throw new Error("Response looks like HTML instead of CSV");
        }
        fs.writeFileSync(outPath, text, "utf8");
        const bytes = Buffer.byteLength(text, "utf8");
        const lines = text.split(/\r?\n/).filter((l) => l.length > 0).length;
        console.log(
          `fetched ${spec.name.padEnd(22)} ${(bytes / 1024).toFixed(1).padStart(9)} KB  ~${lines} lines  (${spec.description})`
        );
        fetched = true;
        break;
      } catch (err) {
        lastErr = err;
      }
    }
    if (!fetched) {
      throw new Error(`Failed to fetch ${spec.name}: ${String(lastErr)}`);
    }
  }

  if (spec.generateTSV) {
    writeTSVCounterpart(outPath);
  }
  if (spec.scaledMultipliers) {
    for (const scaled of spec.scaledMultipliers) {
      writeScaledCSV(outPath, scaled.name, scaled.multiplier);
    }
  }
}

function writeScaledCSV(sourcePath: string, outName: string, multiplier: number): void {
  const outPath = path.join(path.dirname(sourcePath), outName);
  const srcBytes = fs.readFileSync(sourcePath);
  const nlPos = srcBytes.indexOf(10);
  if (nlPos === -1) throw new Error(`Missing newline in ${sourcePath}`);

  const header = srcBytes.subarray(0, nlPos + 1);
  let body = srcBytes.subarray(nlPos + 1);
  const needsTrailingNL = body[body.length - 1] !== 10;
  const lineEndBytes = header[nlPos - 1] === 13 ? Buffer.from("\r\n") : Buffer.from("\n");
  if (needsTrailingNL) {
    body = Buffer.concat([body, lineEndBytes]);
  }

  const expectedBytes = header.length + body.length * multiplier;
  if (fs.existsSync(outPath) && fs.statSync(outPath).size === expectedBytes) {
    console.log(`cached  ${outName.padEnd(22)} ${(expectedBytes / 1048576).toFixed(1).padStart(9)} MB  (${multiplier}x)`);
    return;
  }

  const fd = fs.openSync(outPath, "w");
  try {
    fs.writeSync(fd, header);
    for (let i = 0; i < multiplier; i++) {
      fs.writeSync(fd, body);
    }
  } finally {
    fs.closeSync(fd);
  }
  console.log(`created ${outName.padEnd(22)} ${(expectedBytes / 1048576).toFixed(1).padStart(9)} MB  (${multiplier}x scaled CSV)`);
}

for (const spec of DATASETS) {
  await fetchDataset(spec);
}
