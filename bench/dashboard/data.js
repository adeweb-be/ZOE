// The data of the dashboard. This is a plain ES module with no access to
// the DOM, so node can import it too.
//
// load(read) reads index.json, then each document of the index, and returns
// the model of the page as plain JSON data. read(path) returns a promise of
// the parsed JSON of a file of the site, by a path relative to the page.
//
// The model holds only numbers of the documents, with one exception: the
// ratio of each number of a B5 step to the number of the baseline of the
// document in the same step.

// The stacks that the ratios of a B5 table compare to. A document takes the
// first one that it holds: filestorage stands for zeo among the storages in
// the process of Zope.
export const BASELINES = ["zeo", "filestorage"];

function baselineOf(stacks) {
  return BASELINES.find((name) => stacks.includes(name)) ?? null;
}

// The numbers of a row of a B5 table, by their name in a step.
export const COLUMNS = [
  "ok_per_second",
  "p50_seconds",
  "p95_seconds",
  "p99_seconds",
  "conflicts_per_1000_ops",
  "first_attempt_share",
  "exhausted",
  "zope_cpu_ms_per_op",
  "server_cpu_ms_per_op",
  "store_write_kb_per_op",
  "objects_loaded_per_second",
  "objects_stored_per_second",
];

// The B5 scenarios that get a chart of users against the rate and the
// conflicts.
export const CURVES = ["edit", "create-spread"];

// The families of the tables. The page shows the latest document of each
// group, and a selector gives the earlier ones.
export const SELECTED = ["native", "versus", "client", "plone", "catalog", "vectors"];

// The families whose groups have a fixture.
const FIXTURED = ["plone", "catalog", "vectors"];

// The families whose groups have a scenario: a document of the retrieval
// benchmark holds the run of one scenario.
const SCENARIOED = ["vectors"];

// The keys of a document that the method of the page shows.
const METHOD = {
  shootout: ["machine", "python", "software", "run"],
  native: ["machine", "python", "software", "run", "rule"],
  versus: ["machine", "python", "software", "run", "rule"],
  client: ["machine", "python", "software", "run"],
  plone: [
    "machine",
    "python",
    "software",
    "run",
    "fixture",
    "settings",
    "stacks",
    "scenarios",
  ],
  catalog: ["machine", "run", "catalog", "settings", "server", "metrics"],
  vectors: ["machine", "run", "vectors", "server"],
};

export async function load(read) {
  const index = await read("index.json");
  // An entry of an index of version 1 has no family and no stacks: its
  // document is of zodbshootout, and its storage is its stack.
  const entries = (index.results ?? []).map((entry) => ({
    ...entry,
    family: entry.family ?? "shootout",
    stacks: entry.stacks ?? (entry.storage === undefined ? [] : [entry.storage]),
  }));
  const sources = await Promise.all(entries.map((entry) => read(entry.path)));
  const documents = entries.map((entry, at) => describe(entry, sources[at]));
  return {
    documents,
    shootout: shootoutCharts(entries, sources),
    selection: selection(entries),
  };
}

// Compare two strings by their code units, as Python compares them.
function compare(a, b) {
  return a < b ? -1 : a > b ? 1 : 0;
}

function describe(entry, source) {
  const document = { ...entry, method: {} };
  for (const key of METHOD[entry.family] ?? []) {
    document.method[key] = source[key];
  }
  if (entry.family === "plone") {
    document.baseline = baselineOf(source.stacks.map((stack) => stack.name));
    document.tables = ploneTables(source, document.baseline);
    document.series = ploneSeries(source);
  } else if (entry.family === "native") {
    document.cells = pairCells(source.cells);
  } else if (entry.family === "versus") {
    document.cells = pairCells(source.versus.cells);
  } else if (entry.family === "client") {
    document.rows = source.rows;
  } else if (entry.family === "catalog") {
    document.scenario_results = source.scenarios;
    document.tables = catalogTables(source);
  } else if (entry.family === "vectors") {
    document.scenario_results = source.scenarios;
  }
  return document;
}

function stepValue(step, name) {
  const number = name === "ok_per_second" ? step.ok_per_second?.median : step[name];
  return number ?? null;
}

function ratio(number, base) {
  if (number === null || base === null || base === 0) return null;
  return number / base;
}

// One table per scenario and step, with one row per stack that ran the
// step, in the order of the stacks of the document.
function ploneTables(source, baseline) {
  const order = source.stacks.map((stack) => stack.name);
  const tables = [];
  for (const scenario of source.scenarios) {
    const steps = source.steps.filter((step) => step.scenario === scenario.name);
    const numbers = [...new Set(steps.map((step) => step.step))].sort((a, b) => a - b);
    for (const number of numbers) {
      const ran = new Map();
      for (const step of steps) {
        if (step.step === number && !ran.has(step.stack)) ran.set(step.stack, step);
      }
      const base = ran.get(baseline);
      const rows = order
        .filter((name) => ran.has(name))
        .map((name) => {
          const step = ran.get(name);
          const values = {};
          const ratios = {};
          for (const column of COLUMNS) {
            values[column] = stepValue(step, column);
            ratios[column] = ratio(values[column], base ? stepValue(base, column) : null);
          }
          return {
            stack: name,
            values,
            ratios,
            range: {
              min: step.ok_per_second?.min ?? null,
              max: step.ok_per_second?.max ?? null,
            },
            p99_reliable: step.p99_reliable ?? null,
            verification: source.runs
              .filter((run) => run.scenario === scenario.name && run.stack === name)
              .map((run) => run.verification),
          };
        });
      tables.push({
        scenario: scenario.name,
        step: number,
        users: ran.values().next().value.users,
        rows,
      });
    }
  }
  return tables;
}

// One series per stack and scenario of CURVES: a point per step, in the
// order of the users.
function ploneSeries(source) {
  const series = [];
  for (const scenario of CURVES) {
    for (const stack of source.stacks) {
      const points = source.steps
        .filter((step) => step.scenario === scenario && step.stack === stack.name)
        .map((step) => ({
          users: step.users,
          ok_per_second: stepValue(step, "ok_per_second"),
          conflicts_per_1000_ops: stepValue(step, "conflicts_per_1000_ops"),
        }))
        .sort((a, b) => a.users - b.users);
      if (points.length) series.push({ scenario, stack: stack.name, points });
    }
  }
  return series;
}

// One entry per cell and scenario of the native gate or of a comparison. The
// result of a scenario comes from the document: the page applies no rule of
// the gate.
function pairCells(measured) {
  const cells = [];
  for (const cell of measured) {
    for (const scenario of cell.scenarios) {
      let verdict = null;
      if ("verdict" in scenario) verdict = scenario.verdict ?? "undecided";
      cells.push({
        mode: cell.mode,
        concurrency: cell.concurrency,
        object_size: cell.object_size,
        objects_per_transaction: cell.objects_per_transaction,
        scenario: scenario.name,
        ratio: scenario.ratio ?? null,
        low: scenario.low ?? null,
        high: scenario.high ?? null,
        verdict,
      });
    }
  }
  return cells;
}

// One table per list `cells` of a catalog scenario, depth first, in the
// order of the document. The label is the path of keys to the list, without
// `cells`. An item of a list adds its key, then its `mode`, its `name` or
// its position.
function catalogTables(source) {
  const tables = [];
  const walk = (scenario, value, path) => {
    for (const [key, item] of Object.entries(value)) {
      if (key === "cells" && Array.isArray(item)) {
        tables.push({ scenario, label: path.join(" · "), cells: item });
      } else if (Array.isArray(item)) {
        item.forEach((element, at) => {
          if (element !== null && typeof element === "object" && !Array.isArray(element)) {
            walk(scenario, element, [...path, key, String(element.mode ?? element.name ?? at)]);
          }
        });
      } else if (item !== null && typeof item === "object") {
        walk(scenario, item, [...path, key]);
      }
    }
  };
  for (const scenario of source.scenarios) walk(scenario.name, scenario, []);
  return tables;
}

// One chart per machine, Python build, cell and scenario of zodbshootout,
// over every run: a line per storage, a point per document.
function shootoutCharts(entries, sources) {
  const charts = new Map();
  entries.forEach((entry, at) => {
    if (entry.family !== "shootout") return;
    const source = sources[at];
    for (const scenario of source.scenarios) {
      const key = JSON.stringify([
        entry.machine,
        entry.python,
        scenario.mode,
        scenario.concurrency,
        scenario.object_size,
        scenario.name,
      ]);
      if (!charts.has(key)) {
        charts.set(key, {
          machine: entry.machine,
          python: entry.python,
          mode: scenario.mode,
          concurrency: scenario.concurrency,
          object_size: scenario.object_size,
          scenario: scenario.name,
          lines: [],
        });
      }
      const chart = charts.get(key);
      let line = chart.lines.find((item) => item.storage === source.storage);
      if (!line) {
        line = { storage: source.storage, points: [] };
        chart.lines.push(line);
      }
      line.points.push({
        started: source.run.started,
        commit: source.run.commit,
        ops_per_second: scenario.ops_per_second,
        p50_seconds: scenario.p50_seconds,
        p99_seconds: scenario.p99_seconds,
      });
    }
  });
  for (const chart of charts.values()) {
    for (const line of chart.lines) {
      line.points.sort((a, b) => compare(a.started, b.started));
    }
  }
  return [...charts.values()];
}

// One group per family of SELECTED, machine, Python build and, for plone,
// catalog and vectors, fixture, for plone the baseline, for vectors the
// scenarios, and for versus the rival, the first of its stacks: the newest
// document and the others, newest first. A catalog document and a vectors
// document have no Python build: their python is null.
function selection(entries) {
  const groups = new Map();
  for (const entry of entries) {
    if (!SELECTED.includes(entry.family)) continue;
    const fixture = FIXTURED.includes(entry.family) ? (entry.fixture ?? null) : null;
    const python = entry.python ?? null;
    const scenarios = SCENARIOED.includes(entry.family) ? (entry.scenarios ?? []).join(" ") : null;
    const parts = [entry.family, entry.machine, python, fixture];
    if (scenarios !== null) parts.push(scenarios);
    const rival = entry.family === "versus" ? entry.stacks[0] : null;
    if (rival !== null) parts.push(rival);
    const baseline = entry.family === "plone" ? baselineOf(entry.stacks) : null;
    if (baseline !== null) parts.push(baseline);
    const key = JSON.stringify(parts);
    if (!groups.has(key)) {
      const group = { family: entry.family, machine: entry.machine, python, fixture };
      if (scenarios !== null) group.scenario = scenarios;
      if (rival !== null) group.rival = rival;
      if (baseline !== null) group.baseline = baseline;
      groups.set(key, { ...group, members: [] });
    }
    groups.get(key).members.push(entry);
  }
  return [...groups.values()].map(({ members, ...group }) => {
    const newest = members
      .slice()
      .sort((a, b) => compare(b.started, a.started) || compare(b.path, a.path))
      .map((entry) => entry.path);
    return { ...group, latest: newest[0], earlier: newest.slice(1) };
  });
}
