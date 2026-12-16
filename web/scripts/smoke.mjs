import { execSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import zlib from "node:zlib";

const webDir = path.resolve(import.meta.dirname, "..");
const distDir = path.join(webDir, "dist");

execSync("npm run build", { cwd: webDir, stdio: "inherit" });

const indexPath = path.join(distDir, "index.html");
if (!fs.existsSync(indexPath)) {
  throw new Error("dist/index.html was not generated");
}

const html = fs.readFileSync(indexPath, "utf8");
const refs = [...html.matchAll(/(?:src|href)=["']([^"']+)["']/g)].map((m) => m[1]);
if (refs.length === 0) {
  throw new Error("dist/index.html references no assets");
}

for (const ref of refs) {
  const clean = ref.replace(/^\.\//, "").replace(/^\//, "");
  const full = path.join(distDir, clean);
  if (!fs.existsSync(full)) {
    throw new Error(`Referenced asset missing: ${full}`);
  }
}

function walkFiles(dir) {
  const out = [];
  for (const ent of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, ent.name);
    if (ent.isDirectory()) {
      out.push(...walkFiles(p));
    } else if (ent.name !== ".gitkeep") {
      out.push(p);
    }
  }
  return out;
}

let totalGzip = 0;
for (const file of walkFiles(distDir)) {
  const raw = fs.readFileSync(file);
  const gz = zlib.gzipSync(raw);
  totalGzip += gz.length;
  console.log(`${path.relative(distDir, file)}: raw=${raw.length}B gzip=${gz.length}B`);
}

const limit = 150 * 1024;
console.log(`Total gzip size: ${totalGzip}B (limit ${limit}B)`);
if (totalGzip >= limit) {
  throw new Error(`dist gzip size ${totalGzip}B exceeds 150KB limit`);
}
