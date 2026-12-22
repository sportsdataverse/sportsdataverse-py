// Loading the modules alone misses a broken selector adapter in Cheerio.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { load } from "cheerio";

const capture = readFileSync(
  new URL("../../tests/fixtures/mbb_ncaa/bkb_team_stats_5722355.html", import.meta.url)
);
const require = createRequire(import.meta.url);
for (const parse of [load, require("cheerio").load]) {
  const page = parse(capture);
  assert.equal(page("table").length, 4);
  assert.equal(page("tr").length, 141);
  assert.equal(page("table tr").eq(1).find("td").length, 6);
}
