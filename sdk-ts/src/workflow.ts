import type { StepDef, WorkflowDef } from "./types.js";

/**
 * Packages a workflow: a name and an ordered list of steps. Nothing is sent
 * to the node until client.startWorkflow(); each start carries its steps.
 *
 * The shape is checked here, so a typo fails when the definition is made
 * rather than at the first start. The node checks limits again.
 */
export function defineWorkflow(name: string, steps: StepDef[]): WorkflowDef {
  if (name === "") throw new Error("defineWorkflow: name must not be empty");
  if (steps.length === 0) throw new Error("defineWorkflow: a workflow needs at least one step");
  steps.forEach((step, i) => checkStep(step, i));
  return Object.freeze({ name, steps: Object.freeze(steps.map((s) => Object.freeze({ ...s }))) });
}

function checkStep(step: StepDef, i: number): void {
  const where = `defineWorkflow: step ${i}`;
  switch (step.kind) {
    case "task":
      if (!step.name) throw new Error(`${where}: a task needs a name`);
      if (!step.queue) throw new Error(`${where}: a task needs a queue`);
      return;
    case "sleep":
      if (!(step.ms >= 1)) throw new Error(`${where}: a sleep needs ms >= 1`);
      return;
    default:
      throw new Error(`${where}: kind must be "task" or "sleep"`);
  }
}
