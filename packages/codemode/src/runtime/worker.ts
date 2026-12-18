/**
 * Worker thread entry. Runs QuickJS VMs off the host thread so a spinning script never blocks it.
 *
 * Supports two startup modes selected by `workerData`:
 * - Legacy single-run mode (`workerData` carries `code`): runs one script in a fresh VM and waits
 *   for the host to terminate the worker.
 * - Pooled mode (`workerData` carries `{ pooled: true, wasm, interrupt }`): handles sequential
 *   `run` messages, creating a fresh VM per run from a cached post-`lockdown()` snapshot (for
 *   non-deterministic runs), disposing the VM completely after settlement, resetting the interrupt
 *   flag, and replying `{ type: "idle", runId }` only on clean non-OOM settlements.
 *
 * Importing this module starts the worker. Hosts that bundle their code (for example a Bun
 * compiled executable) add a file that imports `@earendil-works/pi-codemode/worker` as a separate
 * entrypoint and pass its URL or embedded-module string specifier as `workerUrl`.
 */
import { parentPort, workerData } from "node:worker_threads";
import {
	type HostToWorkerMessage,
	isHostToWorkerMessage,
	isOutOfMemoryError,
	isPooledHostToWorkerMessage,
	isPooledWorkerData,
	type PooledWorkerData,
	type PooledWorkerToHostMessage,
	type VmStartData,
	type WorkerData,
	type WorkerToHostMessage,
} from "./protocol.ts";
import { startVm, type VmSession, type VmSnapshotCache } from "./vm.ts";

function post(message: WorkerToHostMessage): void {
	parentPort?.postMessage(message);
}

function postPooled(message: PooledWorkerToHostMessage): void {
	parentPort?.postMessage(message);
}

function errorText(error: unknown): string {
	return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}

async function mainSingle(data: WorkerData): Promise<void> {
	const interrupt = new Int32Array(data.interrupt);
	// The VM lives until the host terminates the worker, so the session is never disposed.
	const session = await startVm({
		data,
		wasm: data.wasm,
		post,
		shouldInterrupt: () => Atomics.load(interrupt, 0) !== 0,
	});
	parentPort?.on("message", (message: unknown) => {
		if (isHostToWorkerMessage(message)) session.deliver(message);
	});
}

interface ActiveRun {
	runId: number;
	session: VmSession | undefined;
	settled: boolean;
	poisoned: boolean;
	earlyMessages: HostToWorkerMessage[];
}

function mainPooled(workerInit: PooledWorkerData): void {
	const interrupt = new Int32Array(workerInit.interrupt);
	const snapshotCache: VmSnapshotCache = {};
	let activeRun: ActiveRun | undefined;

	const finishRun = (run: ActiveRun): void => {
		if (activeRun !== run) return;
		activeRun = undefined;
		run.session?.dispose();
		run.session = undefined;
		if (!run.poisoned && Atomics.load(interrupt, 0) === 0) {
			Atomics.store(interrupt, 0, 0);
			postPooled({ type: "idle", runId: run.runId });
		}
	};

	const startRun = (runId: number, data: VmStartData): void => {
		if (activeRun) return;
		const run: ActiveRun = { runId, session: undefined, settled: false, poisoned: false, earlyMessages: [] };
		activeRun = run;
		startVm({
			data,
			wasm: workerInit.wasm,
			snapshotCache,
			post: (message) => {
				const terminal = message.type === "done" || message.type === "crash";
				// Once a terminal message is posted, interrupting a script that caught exit() or
				// exceeded output limits raises a secondary crash that should not replace the outcome.
				if (terminal && run.settled) return;
				if (terminal) {
					run.settled = true;
					if (message.type === "crash" || (!message.ok && isOutOfMemoryError(message.error))) {
						run.poisoned = true;
					}
				}
				postPooled({ type: "vm", runId: run.runId, message });
			},
			shouldInterrupt: () => run.settled || Atomics.load(interrupt, 0) !== 0,
		}).then(
			(session) => {
				run.session = session;
				if (run.settled) {
					finishRun(run);
					return;
				}
				for (const queued of run.earlyMessages.splice(0)) {
					session.deliver(queued);
					if (run.settled) {
						finishRun(run);
						return;
					}
				}
			},
			(error: unknown) => {
				if (!run.settled) {
					run.settled = true;
					run.poisoned = true;
					postPooled({ type: "vm", runId: run.runId, message: { type: "crash", message: errorText(error) } });
				}
				finishRun(run);
			},
		);
	};

	parentPort?.on("message", (message: unknown) => {
		if (!isPooledHostToWorkerMessage(message)) return;
		if (message.type === "run") {
			startRun(message.runId, message.data);
			return;
		}
		const run = activeRun;
		if (!run || run.runId !== message.runId || run.settled) return;
		if (!run.session) {
			run.earlyMessages.push(message.message);
			return;
		}
		run.session.deliver(message.message);
		if (run.settled) finishRun(run);
	});
}

if (parentPort) {
	if (isPooledWorkerData(workerData)) {
		mainPooled(workerData);
	} else {
		mainSingle(workerData as WorkerData).catch((error: unknown) => {
			post({ type: "crash", message: errorText(error) });
		});
	}
}
