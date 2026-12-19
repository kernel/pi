import { Worker } from "node:worker_threads";
import type { CodemodeErrorKind, CodemodeSandboxOptions } from "../types.ts";
import { type CodemodeWasmModule, loadQuickJSWasm } from "../wasm.ts";
import { CodemodeSandboxBase, errorMessage, type VmChannel, type VmEvents, type VmLauncher } from "./execution.ts";
import { isOutOfMemoryError, isPooledWorkerToHostMessage, type PooledWorkerData, type WorkerData } from "./protocol.ts";

const MAX_TIMEOUT_MS = 2_147_483_647;
const DEFAULT_IDLE_WORKER_TIMEOUT_MS = 60_000;
/** Grace window for a worker to dispose its VM and report `idle` after a clean `done`. */
const IDLE_RETURN_TIMEOUT_MS = 250;

function defaultWorkerUrl(): URL {
	// `.ts` when running from source (tests, tsx), `.js` from the published dist.
	return new URL(import.meta.url.endsWith(".ts") ? "./worker.ts" : "./worker.js", import.meta.url);
}

// Node 24/26 --watch leaks dependency reports onto the worker channel (nodejs/node#65044).
function isWatchMessage(message: unknown): boolean {
	return typeof message === "object" && message !== null && ("watch:import" in message || "watch:require" in message);
}

function terminateWorker(worker: Worker, interrupt: Int32Array): void {
	Atomics.store(interrupt, 0, 1);
	// A non-interruptible built-in can delay Bun's terminate() until it returns (#10748).
	// Do not hold up the result while that worker exits.
	void worker.terminate().catch(() => undefined);
	// terminate() refs the worker internally; unref it after requesting termination.
	worker.unref();
}

/**
 * The default launcher. Custom worker entry points and lifecycle hooks always use this protocol.
 */
function directWorkerLauncher(options: CodemodeSandboxOptions): VmLauncher {
	return async (data, events) => {
		let module: CodemodeWasmModule;
		try {
			module = await (options.wasm ?? loadQuickJSWasm());
		} catch (error) {
			throw new Error(`Failed to load QuickJS: ${errorMessage(error)}`);
		}
		const interrupt = new SharedArrayBuffer(4);
		const interruptView = new Int32Array(interrupt);
		const workerData: WorkerData = { ...data, wasm: module, interrupt };
		const releaseWorker = options.acquireWorker?.();
		let worker: Worker;
		try {
			worker = new Worker(options.workerUrl ?? defaultWorkerUrl(), { workerData });
		} catch (error) {
			releaseWorker?.();
			throw new Error(`Failed to start worker: ${errorMessage(error)}`);
		}
		if (releaseWorker) worker.once("exit", releaseWorker);
		worker.on("message", (message: unknown) => {
			if (isWatchMessage(message)) return;
			events.message(message);
		});
		worker.on("error", (error: unknown) => {
			events.failure({
				kind: "sandbox",
				name: error instanceof Error ? error.name : undefined,
				message: errorMessage(error),
			});
		});
		worker.on("exit", (code) => {
			events.failure({ kind: "sandbox", message: `Worker exited with code ${code} before the script settled` });
		});
		const stop = async (): Promise<void> => {
			terminateWorker(worker, interruptView);
		};
		try {
			options.onWorkerStarted?.(new Promise<void>((resolve) => worker.once("exit", () => resolve())));
		} catch (error) {
			void stop();
			throw error;
		}
		return { post: (message) => worker.postMessage(message), stop };
	};
}

interface ActiveRun {
	runId: number;
	events: VmEvents;
	poisoned: boolean;
	receivedIdle: boolean;
	resolveStop: (() => void) | undefined;
}

interface PoolEntry {
	worker: Worker;
	interrupt: Int32Array;
	terminated: boolean;
	idleTimer: ReturnType<typeof setTimeout> | undefined;
	returnTimer: ReturnType<typeof setTimeout> | undefined;
	active: ActiveRun | undefined;
}

/**
 * Bounded warm worker pool owned by one `CodemodeSandbox`.
 *
 * Each execution still runs in a fresh QuickJS VM instance inside the worker (restored from a
 * cached post-`lockdown()` snapshot for non-deterministic runs) and is disposed when the run ends.
 * Only clean, non-OOM settlements return a worker to the idle pool; timeouts, aborts, crashes,
 * worker errors, OOM, and pool overflow unconditionally set the interrupt flag, terminate, and
 * unref the worker. Idle workers and their eviction timers are unref'd so processes exit cleanly.
 */
class WorkerPool {
	private readonly wasmOption: CodemodeSandboxOptions["wasm"];
	private readonly maxIdleWorkers: number;
	private readonly idleWorkerTimeoutMs: number;
	private readonly live = new Set<PoolEntry>();
	private readonly idle: PoolEntry[] = [];
	private nextRunId = 1;
	private closed = false;

	constructor(options: CodemodeSandboxOptions, maxIdleWorkers: number, idleWorkerTimeoutMs: number) {
		this.wasmOption = options.wasm;
		this.maxIdleWorkers = maxIdleWorkers;
		this.idleWorkerTimeoutMs = idleWorkerTimeoutMs;
	}

	readonly launch: VmLauncher = async (data, events): Promise<VmChannel> => {
		let module: CodemodeWasmModule;
		try {
			module = await (this.wasmOption ?? loadQuickJSWasm());
		} catch (error) {
			throw new Error(`Failed to load QuickJS: ${errorMessage(error)}`);
		}
		if (this.closed) throw new Error("Sandbox is closed");

		const entry = this.acquireWorker(module);
		const runId = this.nextRunId++;
		const active: ActiveRun = {
			runId,
			events,
			poisoned: false,
			receivedIdle: false,
			resolveStop: undefined,
		};
		entry.active = active;
		entry.worker.ref();

		try {
			entry.worker.postMessage({ type: "run", runId, data });
		} catch (error) {
			this.terminate(entry);
			throw new Error(`Failed to start script on worker: ${errorMessage(error)}`);
		}

		return {
			post: (message) => {
				if (entry.terminated || entry.active?.runId !== runId) return;
				entry.worker.postMessage({ type: "result", runId, message });
			},
			stop: (outcome) => this.release(entry, runId, outcome),
		};
	};

	close(): void {
		this.closed = true;
		for (const entry of [...this.live]) this.terminate(entry);
	}

	private acquireWorker(wasm: CodemodeWasmModule): PoolEntry {
		while (this.idle.length > 0) {
			const entry = this.idle.pop()!;
			clearTimeout(entry.idleTimer);
			entry.idleTimer = undefined;
			if (!entry.terminated) return entry;
		}
		return this.spawnWorker(wasm);
	}

	private spawnWorker(wasm: CodemodeWasmModule): PoolEntry {
		const interruptBuffer = new SharedArrayBuffer(4);
		const interrupt = new Int32Array(interruptBuffer);
		const workerData: PooledWorkerData = { pooled: true, wasm, interrupt: interruptBuffer };
		let worker: Worker;
		try {
			worker = new Worker(defaultWorkerUrl(), { workerData });
		} catch (error) {
			throw new Error(`Failed to start worker: ${errorMessage(error)}`);
		}
		const entry: PoolEntry = {
			worker,
			interrupt,
			terminated: false,
			idleTimer: undefined,
			returnTimer: undefined,
			active: undefined,
		};
		this.live.add(entry);

		worker.on("message", (message: unknown) => {
			if (isWatchMessage(message)) return;
			const active = entry.active;
			if (!active) return;
			if (!isPooledWorkerToHostMessage(message)) {
				active.poisoned = true;
				active.events.message(message);
				return;
			}
			if (message.runId !== active.runId) return;
			if (message.type === "idle") {
				active.receivedIdle = true;
				if (active.resolveStop) this.finishRecycle(entry, active);
				return;
			}
			const vmMessage = message.message;
			if (
				vmMessage.type === "crash" ||
				(vmMessage.type === "done" && !vmMessage.ok && isOutOfMemoryError(vmMessage.error))
			) {
				active.poisoned = true;
			}
			active.events.message(vmMessage);
		});
		worker.on("error", (error: unknown) => {
			const active = entry.active;
			const notify = active !== undefined && active.resolveStop === undefined;
			this.dropEntry(entry);
			if (notify) {
				active.events.failure({
					kind: "sandbox",
					name: error instanceof Error ? error.name : undefined,
					message: errorMessage(error),
				});
			}
		});
		worker.on("exit", (code) => {
			const active = entry.active;
			const notify = active !== undefined && active.resolveStop === undefined;
			this.dropEntry(entry);
			if (notify) {
				active.events.failure({
					kind: "sandbox",
					message: `Worker exited with code ${code} before the script settled`,
				});
			}
		});
		return entry;
	}

	private release(entry: PoolEntry, runId: number, outcome: "ok" | CodemodeErrorKind | undefined): Promise<void> {
		const active = entry.active;
		if (entry.terminated || !active || active.runId !== runId) return Promise.resolve();
		const canRecycle =
			!this.closed &&
			!active.poisoned &&
			(outcome === "ok" || outcome === "script") &&
			this.idle.length < this.maxIdleWorkers;
		if (!canRecycle) {
			this.terminate(entry);
			return Promise.resolve();
		}
		if (active.receivedIdle) {
			this.finishRecycle(entry, active);
			return Promise.resolve();
		}
		return new Promise<void>((resolve) => {
			active.resolveStop = resolve;
			entry.returnTimer = setTimeout(() => this.terminate(entry), IDLE_RETURN_TIMEOUT_MS);
			entry.returnTimer.unref();
		});
	}

	private finishRecycle(entry: PoolEntry, active: ActiveRun): void {
		clearTimeout(entry.returnTimer);
		entry.returnTimer = undefined;
		entry.active = undefined;
		const resolveStop = active.resolveStop;
		active.resolveStop = undefined;
		if (this.closed || entry.terminated || active.poisoned || this.idle.length >= this.maxIdleWorkers) {
			this.terminate(entry);
		} else {
			this.idle.push(entry);
			entry.worker.unref();
			if (Number.isFinite(this.idleWorkerTimeoutMs)) {
				entry.idleTimer = setTimeout(() => this.terminate(entry), this.idleWorkerTimeoutMs);
				entry.idleTimer.unref();
			}
		}
		resolveStop?.();
	}

	private dropEntry(entry: PoolEntry): void {
		if (entry.terminated) return;
		entry.terminated = true;
		clearTimeout(entry.idleTimer);
		entry.idleTimer = undefined;
		clearTimeout(entry.returnTimer);
		entry.returnTimer = undefined;
		this.live.delete(entry);
		const idx = this.idle.indexOf(entry);
		if (idx !== -1) this.idle.splice(idx, 1);
		const active = entry.active;
		entry.active = undefined;
		active?.resolveStop?.();
	}

	private terminate(entry: PoolEntry): void {
		if (entry.terminated) return;
		this.dropEntry(entry);
		terminateWorker(entry.worker, entry.interrupt);
	}
}

function createLauncher(options: CodemodeSandboxOptions): { launch: VmLauncher; pool: WorkerPool | undefined } {
	const maxIdleWorkers = options.maxIdleWorkers ?? 0;
	if (!Number.isSafeInteger(maxIdleWorkers) || maxIdleWorkers < 0) {
		throw new RangeError("maxIdleWorkers must be a non-negative integer");
	}
	const idleWorkerTimeoutMs = options.idleWorkerTimeoutMs ?? DEFAULT_IDLE_WORKER_TIMEOUT_MS;
	// Node clamps an overflowing timeout to 1 ms, evicting almost immediately.
	if (
		idleWorkerTimeoutMs !== Infinity &&
		(!Number.isInteger(idleWorkerTimeoutMs) || idleWorkerTimeoutMs < 0 || idleWorkerTimeoutMs > MAX_TIMEOUT_MS)
	) {
		throw new RangeError(`idleWorkerTimeoutMs must be an integer from 0 to ${MAX_TIMEOUT_MS} or Infinity`);
	}
	const bypassPool =
		maxIdleWorkers === 0 ||
		idleWorkerTimeoutMs === 0 ||
		options.workerUrl !== undefined ||
		options.acquireWorker !== undefined ||
		options.onWorkerStarted !== undefined;
	if (bypassPool) {
		return { launch: directWorkerLauncher(options), pool: undefined };
	}
	const pool = new WorkerPool(options, maxIdleWorkers, idleWorkerTimeoutMs);
	return { launch: pool.launch, pool };
}

/**
 * Runs JavaScript in a QuickJS VM (a separate wasm instance) inside a worker thread. The worker
 * keeps script execution off the host thread: QuickJS runs synchronously, so a spinning script on
 * the host thread would block its event loop. A positive `maxIdleWorkers` opts a long-lived
 * sandbox into worker reuse; each execution still creates a fresh VM. Requires
 * `node:worker_threads` (Node or Bun); see `InlineCodemodeSandbox` and `RemoteCodemodeSandbox` in
 * `@earendil-works/pi-codemode/portable` for other runtimes.
 */
export class CodemodeSandbox extends CodemodeSandboxBase {
	private readonly pool: WorkerPool | undefined;

	constructor(options: CodemodeSandboxOptions = {}) {
		const { launch, pool } = createLauncher(options);
		super(options, launch);
		this.pool = pool;
	}

	/** Aborts in-flight executions, terminates all pooled idle workers, and rejects new runs. */
	override async close(): Promise<void> {
		const closing = super.close();
		this.pool?.close();
		await closing;
	}
}
