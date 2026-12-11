import { describe, expect, it } from "vitest";
import type { VerifyReport } from "../src/api/types.ts";
import { effectsVerdict, failedSubmitsNote } from "../src/state/verdict.ts";

const clean: VerifyReport = {
  placed: 10, submitted: 10, failedSubmits: 0, completed: 9, compensated: 1, lost: 0, duplicated: 0, unfinished: 0, failed: 0,
  missingWorkflows: 0, missingEffects: 0, extraEffects: 0, strayEffects: 0, redeliveries: 2, badLines: 0,
};

// Review fix (stage 4): stray effects and unreadable effect lines were not
// shown, so the page could look clean while the checker found problems.
describe("effectsVerdict", () => {
  it("is good only when nothing is duplicated, stray or unreadable", () => {
    expect(effectsVerdict(clean)).toEqual({ state: "good", problems: [] });
  });

  it("is bad for duplicated effects", () => {
    expect(effectsVerdict({ ...clean, duplicated: 2 }).state).toBe("bad");
  });

  it("is bad, and says why, for stray effects and bad lines even with nothing duplicated", () => {
    expect(effectsVerdict({ ...clean, strayEffects: 3 })).toEqual({ state: "bad", problems: ["3 effects for orders this shop never placed"] });
    expect(effectsVerdict({ ...clean, badLines: 1 })).toEqual({ state: "bad", problems: ["1 unreadable line in the effects file"] });
  });
});

// Stage 6: an order whose start never reached the cluster is neither lost
// nor fine; the Lost counter says how many, so it is not silently dropped.
describe("failedSubmitsNote", () => {
  it("says nothing when every placed order reached the cluster", () => {
    expect(failedSubmitsNote(clean)).toBeUndefined();
  });

  it("names orders that never reached the cluster", () => {
    expect(failedSubmitsNote({ ...clean, placed: 12, failedSubmits: 2 })).toBe("2 orders never reached the cluster (not lost: they never ran)");
    expect(failedSubmitsNote({ ...clean, placed: 11, failedSubmits: 1 })).toBe("1 order never reached the cluster (not lost: it never ran)");
  });
});
