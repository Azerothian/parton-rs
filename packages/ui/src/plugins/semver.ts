/**
 * The small part of semver that `requires` needs: `x.y.z` versions (a
 * pre-release tag is compared as text after the numbers) and ranges made of
 * `^`, `~`, `>=`, `>`, `<=`, `<`, `=`, exact versions, `*` / `x`, comparators
 * joined by spaces (all must hold) and `||` (any group may hold).
 */

type Version = [number, number, number, string];

const VERSION =
  /^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/;

export function parseVersion(v: string): Version | undefined {
  const m = VERSION.exec(v.trim());
  if (!m) return undefined;
  return [Number(m[1]), Number(m[2]), Number(m[3]), m[4] ?? ""];
}

function compare(a: Version, b: Version): number {
  for (let i = 0; i < 3; i++) {
    const d = (a[i] as number) - (b[i] as number);
    if (d !== 0) return d < 0 ? -1 : 1;
  }
  // a release sorts after its pre-releases
  if (a[3] === b[3]) return 0;
  if (a[3] === "") return 1;
  if (b[3] === "") return -1;
  return a[3] < b[3] ? -1 : 1;
}

/** `1`, `1.2`, `1.x`, `1.2.*`: the parts given, `undefined` for the rest. */
function partial(v: string): (number | undefined)[] | undefined {
  const parts = v.replace(/^v/, "").split(".");
  if (parts.length > 3) return undefined;
  const out: (number | undefined)[] = [];
  for (const p of parts) {
    if (p === "x" || p === "X" || p === "*") {
      out.push(undefined);
    } else if (/^\d+$/.test(p)) {
      if (out.includes(undefined)) return undefined;
      out.push(Number(p));
    } else {
      return undefined;
    }
  }
  while (out.length < 3) out.push(undefined);
  return out;
}

type Test = (v: Version) => boolean;

function comparator(c: string): Test | undefined {
  if (c === "*" || c === "x" || c === "X" || c === "") return () => true;
  const m = /^(\^|~|>=|<=|>|<|=)?(.+)$/.exec(c);
  if (!m) return undefined;
  const op = m[1] ?? "";
  const full = parseVersion(m[2]!);
  if (full) {
    const [maj, min, pat] = full;
    switch (op) {
      case "":
      case "=":
        return (v) => compare(v, full) === 0;
      case ">=":
        return (v) => compare(v, full) >= 0;
      case ">":
        return (v) => compare(v, full) > 0;
      case "<=":
        return (v) => compare(v, full) <= 0;
      case "<":
        return (v) => compare(v, full) < 0;
      case "~":
        return (v) =>
          compare(v, full) >= 0 && compare(v, [maj, min + 1, 0, "-"]) < 0;
      case "^": {
        const upper: Version =
          maj > 0
            ? [maj + 1, 0, 0, "-"]
            : min > 0
              ? [0, min + 1, 0, "-"]
              : [0, 0, pat + 1, "-"];
        return (v) => compare(v, full) >= 0 && compare(v, upper) < 0;
      }
    }
    return undefined;
  }
  // `1`, `1.2`, `1.x`: a prefix match (with `^` / `~` / `=` / none)
  const p = partial(m[2]!);
  if (!p || !["", "=", "^", "~"].includes(op)) return undefined;
  return (v) => p.every((n, i) => n === undefined || v[i] === n);
}

/** Whether `version` is in `range`. A version or range that does not parse never matches. */
export function satisfies(version: string, range: string): boolean {
  const v = parseVersion(version);
  if (!v) return false;
  return range.split("||").some((group) => {
    const tests = group
      .trim()
      .split(/\s+/)
      .map((c) => comparator(c));
    return tests.every((t) => t !== undefined) && tests.every((t) => t!(v));
  });
}

/** Whether `range` parses (every comparator in it is understood). */
export function validRange(range: string): boolean {
  return range.split("||").every((group) =>
    group
      .trim()
      .split(/\s+/)
      .every((c) => comparator(c) !== undefined),
  );
}
