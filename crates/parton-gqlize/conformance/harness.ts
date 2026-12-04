/**
 * The gqlize reference harness: runs a parton-gqlize conformance fixture
 * through the real gqlize and prints the golden result as JSON.
 *
 *   regen.sh <fixture.json>...      (see README.md next to this file)
 *
 * A fixture is plain JSON, read by this harness and by the Rust tests alike:
 *
 *   {
 *     "definitions": [ gqlize Definition, with `type: "STRING"` (a Sequelize
 *                      DataTypes name) or `type: ["DECIMAL", 10, 2]` ],
 *     "ormize":      { Ormize constructor options },
 *     "schema":      { createSchema options (JSON-able only) },
 *     "seed":        [ { "model": "Item", "rows": [ { ... } ] } ],
 *     "cases":       [ { "name": "...", "query": "...", "variables": { } } ]
 *   }
 *
 * Cases run in order against one database, so a mutation case is seen by the
 * cases after it.
 */
import { readFileSync } from "node:fs";
import { execSync } from "node:child_process";
import Sequelize from "sequelize";
import { graphql, printSchema } from "graphql";
import { Ormize } from "@azerothian/ormize";
import { createSchema } from "@azerothian/gqlize";
import SequelizeAdapter from "@azerothian/ormize-adapter-sequelize";

type Json = any;

/** `"STRING"` → `Sequelize.STRING`; `["DECIMAL", 10, 2]` → `Sequelize.DECIMAL(10, 2)`. */
function dataType(t: Json): Json {
  const dt: Json = (Sequelize as Json).DataTypes;
  if (typeof t === "string") {
    if (!(t in dt)) throw new Error(`unknown Sequelize data type ${t}`);
    return dt[t];
  }
  if (Array.isArray(t)) {
    const [name, ...args] = t;
    if (!(name in dt)) throw new Error(`unknown Sequelize data type ${name}`);
    return dt[name](...args);
  }
  throw new Error(`bad type ${JSON.stringify(t)}`);
}

function definition(def: Json): Json {
  const define: Json = {};
  for (const [field, spec] of Object.entries<Json>(def.define || {})) {
    define[field] = { ...spec, type: dataType(spec.type) };
  }
  return { ...def, define };
}

async function main() {
  const path = process.argv[2];
  const fixture = JSON.parse(readFileSync(path, "utf8"));

  const orm: Json = new Ormize(fixture.ormize || {});
  orm.registerAdapter(new SequelizeAdapter({}, { dialect: "sqlite", storage: ":memory:", logging: false }), "sqlite");
  for (const def of fixture.definitions) {
    await orm.addDefinition(definition(def));
  }
  await orm.initialise();
  await orm.sync();
  for (const { model, rows } of fixture.seed || []) {
    for (const row of rows) {
      await orm.models[model].create(row);
    }
  }

  const schema = await createSchema(orm, fixture.schema || {});
  const cases = [];
  for (const c of fixture.cases || []) {
    const response = await graphql({
      schema,
      source: c.query,
      variableValues: c.variables,
      contextValue: { instance: orm },
    });
    cases.push({ name: c.name, response: JSON.parse(JSON.stringify(response)) });
  }

  let commit = "unknown";
  try {
    commit = execSync("git -C /src rev-parse HEAD").toString().trim();
  } catch { /* not a git checkout */ }
  process.stdout.write(JSON.stringify({ gqlize: commit, sdl: printSchema(schema), cases }, null, 2) + "\n");
  await orm.close?.();
}

main().catch((e) => {
  process.stderr.write(String(e?.stack || e) + "\n");
  process.exit(1);
});
