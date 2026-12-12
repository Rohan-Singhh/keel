// What the checker's report means for the Duplicated counter. Pure.
//
// Duplicated is the number the checker headlines, but two other counts
// also mean "the effects file holds something it should not": effects for
// an order the shop never placed, and lines that are not a whole effect.
// Either one makes the verdict bad, and the counter says which.

import type { VerifyReport } from "../api/types.ts";

export interface EffectsVerdict {
  state: "good" | "bad";
  /** Problems besides duplicated effects, in words. */
  problems: string[];
}

const plural = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

export function effectsVerdict(r: VerifyReport): EffectsVerdict {
  const problems: string[] = [];
  if (r.strayEffects > 0) problems.push(`${plural(r.strayEffects, "effect", "effects")} for orders this shop never placed`);
  if (r.badLines > 0) problems.push(`${plural(r.badLines, "unreadable line", "unreadable lines")} in the effects file`);
  return { state: r.duplicated === 0 && problems.length === 0 ? "good" : "bad", problems };
}

/**
 * In-stock orders that were refunded: a step exhausted its attempts (in the
 * demo, workers killed mid-step) and the workflow compensated. The engine
 * doing its job, but an order was not delivered, so the page says so.
 * (Review fix, stage 6.)
 */
export function unexpectedRefundsNote(r: VerifyReport): string | undefined {
  const n = r.unexpectedRefunds ?? 0;
  if (n === 0) return undefined;
  return `${plural(n, "in-stock order", "in-stock orders")} refunded: a step ran out of attempts (undone, not lost)`;
}

/**
 * Orders whose start never reached the cluster: the shop gave up waiting
 * for an answer and no workflow exists under their key. Not lost (nothing
 * ran, and the customer was told), but never silently dropped either.
 */
export function failedSubmitsNote(r: VerifyReport): string | undefined {
  if (r.failedSubmits === 0) return undefined;
  const one = r.failedSubmits === 1;
  return `${plural(r.failedSubmits, "order", "orders")} never reached the cluster (not lost: ${one ? "it" : "they"} never ran)`;
}
