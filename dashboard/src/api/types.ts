// Wire shapes: what keeld and the order app send, field for field
// (snake_case, as on the wire). Only the fields the page reads are listed;
// see engine/internal/api/view.go and workflows.go for the full views.

export type WorkflowStatus = "running" | "completed" | "failed" | "compensating" | "compensated";

export type StepStatus =
  | "pending"
  | "running"
  | "sleeping"
  | "done"
  | "failed"
  | "compensating"
  | "compensated"
  | "compensation_failed";

export interface StepView {
  index: number;
  kind: "task" | "sleep";
  name?: string;
  queue?: string;
  status: StepStatus;
}

export interface HistoryEntry {
  at: number;
  kind: string; // workflow_started, attempt_started, step_done, ...
  step?: number; // absent for the workflow as a whole
  undo?: boolean; // about the step's undo job
  attempt?: number;
  worker?: string;
  error?: string;
}

/** A workflow. Event-stream frames leave out history, input, output and step payloads. */
export interface WorkflowView {
  id: string;
  name: string;
  idempotency_key?: string;
  status: WorkflowStatus;
  input?: unknown; // absent in event-stream frames
  error?: string;
  current_step: number;
  steps: StepView[];
  history?: HistoryEntry[];
  started_at: number;
  finished_at?: number;
}

export interface JobView {
  id: string;
  queue: string;
  status: "pending" | "leased" | "done" | "dead";
  attempt: number;
  worker?: string;
  last_error?: string;
  workflow_id?: string;
  step?: number;
  compensation?: boolean;
}

/** One `data:` frame of GET /v1/events: one applied event. */
export interface ChangeFrame {
  index: number; // log index: the identity of the event
  type: string; // job_submitted, lease_requested, job_acked, ...
  at: number;
  id: string;
  queue?: string;
  job?: JobView; // the job after the event
  jobs?: JobView[]; // lease_requested: jobs handed out
  dead?: JobView[]; // lease_requested: expired on their last attempt
  duplicate?: boolean;
  workflows?: WorkflowView[]; // workflows the event changed
  created?: JobView[]; // jobs the event created (a next step, an undo)
  error?: string; // Apply turned the event down; it changed nothing
}

export interface NodeView {
  id: string;
  url: string;
  role: string; // "leader" | "follower" | "candidate" | "unreachable"
  term: number;
  last_index: number;
  commit_index?: number;
  applied_index: number;
  reachable?: boolean;
}

/** GET /v1/cluster. */
export interface ClusterView {
  mode: string; // "single" or "raft"
  leader: string;
  term: number;
  nodes: NodeView[];
}

/** GET /v1/stats. */
export interface StatsView {
  queues: Record<string, Record<string, number>>;
  dead: number;
  workflows: Record<WorkflowStatus, number>;
  applied_index: number;
  last_index: number;
}

/** GET /shop/load (the order app's load generator). */
export interface LoadStatus {
  running: boolean;
  submitted: number;
  failed: number;
  total: number;
  perSecond: number;
}

/** POST /shop/load/verify (the order app's checker). */
export interface VerifyReport {
  /** Orders the shop wrote down, each before its first start attempt. */
  placed: number;
  /** Placed orders whose workflow exists; the other counts are about these. */
  submitted: number;
  /** Placed orders whose start never reached the cluster (nothing ran). Not lost. */
  failedSubmits: number;
  /** Refunded orders that were not placed out of stock (optional: older order apps do not send it). */
  unexpectedRefunds?: number;
  completed: number;
  compensated: number;
  lost: number;
  duplicated: number;
  unfinished: number;
  failed: number;
  missingWorkflows: number;
  missingEffects: number;
  extraEffects: number;
  strayEffects: number;
  redeliveries: number;
  badLines: number;
}

/** One row of GET /shop/orders. */
export interface OrderSummary {
  orderId: string;
  /** Unset while the cluster has not confirmed the order's start. */
  workflowId?: string;
  at: number;
}

/** A node's Raft status (GET /raft/status, inside GET /lab/cluster). */
export interface RaftStatus {
  id: string;
  role: string; // "leader" | "follower" | "candidate"
  term: number;
  leader?: string;
  last_index: number;
  commit_index: number;
  applied_index: number;
  /** Leader and ready: it has applied an entry of its own term. */
  serving: boolean;
}

/** One node as keellab sees it. */
export interface LabNode {
  id: string;
  url: string;
  process: "running" | "starting" | "stopped";
  cut: boolean;
  reachable: boolean;
  status?: RaftStatus | undefined;
}

/** The last change of leader, measured by keellab (times are unix ms on keellab's clock). */
export interface LeaderChange {
  from: string; // "" for the first election
  to: string; // "" while electing
  term: number;
  reason: string; // "killed" | "cut" | "lost"
  lost_at: number;
  elected_at: number;
  election_ms: number;
}

/** GET /lab/cluster (keellab). */
export interface LabCluster {
  nodes: LabNode[];
  leader: string;
  term: number;
  health: "healthy" | "electing" | "no_majority";
  last_change?: LeaderChange;
  now: number;
  /** keellab demo -public: only keellab's port is reachable, so the shop is at /shop/. */
  public?: boolean;
}
