// Starts the demo's processes for the end-to-end test and kills them after.

import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";

export interface Proc {
  child: ChildProcess;
  /** The first match of `ready` in stdout, e.g. the URL a server prints. */
  ready: string;
  output: () => string;
  /** Kills the process (TerminateProcess on Windows) and waits for it to exit. */
  kill: () => Promise<void>;
}

export async function startProc(cmd: string, args: string[], env: Record<string, string>, ready: RegExp): Promise<Proc> {
  const child = spawn(cmd, args, { env: { ...process.env, ...env }, stdio: ["ignore", "pipe", "pipe"] });
  let out = "";
  child.stdout!.on("data", (d: Buffer) => (out += d.toString()));
  child.stderr!.on("data", (d: Buffer) => (out += d.toString()));
  const kill = async (): Promise<void> => {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill();
      await exited;
    }
  };
  try {
    const match = await new Promise<string>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`${cmd} did not get ready in 15 s:\n${out}`)), 15_000);
      const check = (): void => {
        const m = ready.exec(out);
        if (m) {
          clearTimeout(timer);
          resolve(m[1] ?? m[0]);
        }
      };
      child.stdout!.on("data", check);
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`${cmd} exited with ${code}:\n${out}`));
      });
    });
    return { child, ready: match, output: () => out, kill };
  } catch (err) {
    await kill();
    throw err;
  }
}
