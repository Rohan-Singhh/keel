import { describe, expect, it } from "vitest";
import type { VerifyReport } from "../src/api/types.ts";
import { effectsVerdict } from "../src/state/verdict.ts";

const clean: VerifyReport = {
  submitted: 10, completed: 9, compensated: 1, lost: 0, duplicated: 0, unfinished: 0, failed: 0,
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
