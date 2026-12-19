import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { Worker } from "node:worker_threads";
import { afterEach, describe, expect, it, vi } from "vitest";
import { CodemodeSandbox, type CodemodeSandboxBase, type CodemodeTool, loadQuickJSWasm } from "../src/index.ts";
import { startVm, type VmSnapshotCache } from "../src/runtime/vm.ts";

const sandboxes: CodemodeSandboxBase[] = [];

function createSandbox(options: ConstructorParameters<typeof CodemodeSandbox>[0] = {}): CodemodeSandbox {
	const sandbox = new CodemodeSandbox(options);
	sandboxes.push(sandbox);
	return sandbox;
}

function trackWorkers() {
	const seen = new Set<Worker>();
	const terminated = new Set<Worker>();
	const origPost = Worker.prototype.postMessage;
	const origTerminate = Worker.prototype.terminate;
	vi.spyOn(Worker.prototype, "postMessage").mockImplementation(function (this: Worker, ...args) {
		seen.add(this);
		return origPost.apply(this, args);
	});
	vi.spyOn(Worker.prototype, "terminate").mockImplementation(function (this: Worker) {
		terminated.add(this);
		return origTerminate.call(this);
	});
	return { seen, terminated };
}

afterEach(async () => {
	await Promise.all(sandboxes.splice(0).map((sandbox) => sandbox.close()));
	vi.restoreAllMocks();
});

const echo: CodemodeTool = { name: "echo", execute: (args) => args };

describe("CodemodeSandbox worker pool", () => {
	it("reuses one worker across sequential executions and terminates it on close()", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ tools: [echo], maxIdleWorkers: 2 });

		for (let i = 0; i < 6; i++) {
			const result = await sandbox.execute(`return await tools.echo(${i})`);
			expect(result).toMatchObject({ ok: true, value: i });
		}
		expect(seen.size).toBe(1);
		expect(terminated.size).toBe(0);

		await sandbox.close();
		expect(terminated.size).toBe(1);
	});

	it("caps idle workers and terminates overflow workers from concurrent bursts", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ tools: [echo], maxIdleWorkers: 2 });

		const results = await Promise.all(
			Array.from({ length: 6 }, (_, i) => sandbox.execute(`return await tools.echo(${i})`)),
		);
		expect(results.map((r) => (r.ok ? r.value : r.error))).toEqual([0, 1, 2, 3, 4, 5]);
		expect(seen.size).toBeGreaterThanOrEqual(2);
		expect(seen.size - terminated.size).toBeLessThanOrEqual(2);

		await sandbox.close();
		expect(terminated.size).toBe(seen.size);
	});

	it.each([undefined, 0])("does not retain workers with maxIdleWorkers=%s", async (maxIdleWorkers) => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ tools: [echo], maxIdleWorkers });

		expect(await sandbox.execute("return await tools.echo(1)")).toMatchObject({ ok: true, value: 1 });
		expect(await sandbox.execute("return await tools.echo(2)")).toMatchObject({ ok: true, value: 2 });
		expect(seen.size).toBe(2);
		expect(terminated.size).toBe(2);
	});

	it("uses the single-run protocol when idle retention is disabled", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ maxIdleWorkers: 2, idleWorkerTimeoutMs: 0 });
		expect(await sandbox.execute("return 1")).toMatchObject({ ok: true, value: 1 });
		// A single-run worker receives the script at construction, not in a run message.
		expect(seen.size).toBe(0);
		expect(terminated.size).toBe(1);
	});

	it("evicts idle workers after idleWorkerTimeoutMs and spawns fresh ones on demand", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ maxIdleWorkers: 2, idleWorkerTimeoutMs: 50 });

		expect(await sandbox.execute("return 1")).toMatchObject({ ok: true, value: 1 });
		expect(seen.size).toBe(1);
		expect(terminated.size).toBe(0);

		await new Promise((resolve) => setTimeout(resolve, 150));
		expect(terminated.size).toBe(1);

		expect(await sandbox.execute("return 2")).toMatchObject({ ok: true, value: 2 });
		expect(seen.size).toBe(2);
	});

	it("validates pool option bounds", () => {
		expect(() => createSandbox({ maxIdleWorkers: -1 })).toThrow(RangeError);
		expect(() => createSandbox({ maxIdleWorkers: 1.5 })).toThrow(RangeError);
		expect(() => createSandbox({ idleWorkerTimeoutMs: -1 })).toThrow(RangeError);
		expect(() => createSandbox({ idleWorkerTimeoutMs: Number.NaN })).toThrow(RangeError);
		expect(() => createSandbox({ idleWorkerTimeoutMs: 2_147_483_648 })).toThrow(RangeError);
		expect(() => createSandbox({ idleWorkerTimeoutMs: 2_147_483_647 })).not.toThrow();
		expect(() => createSandbox({ idleWorkerTimeoutMs: Infinity })).not.toThrow();
	});

	it("isolates globals, prototypes, and store() across reused workers", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ tools: [echo], maxIdleWorkers: 1 });

		const first = await sandbox.execute(
			`
			globalThis.leaked = "secret";
			try { Object.prototype.polluted = "yes"; } catch {}
			try { Array.prototype.toJSON = () => "hacked"; } catch {}
			store("k", "from-first");
			return [globalThis.leaked, load("k"), Object.isFrozen(Object.prototype), Object.isFrozen(Math)];
			`,
			{ store: { init: 1 } },
		);
		expect(first).toMatchObject({
			ok: true,
			value: ["secret", "from-first", true, true],
			storeWrites: { set: { k: "from-first" }, delete: [] },
		});

		const second = await sandbox.execute(`
			return [
				typeof globalThis.leaked,
				"polluted" in ({}),
				JSON.stringify([1, 2]),
				load("k"),
				load("init"),
			];
		`);
		expect(second).toMatchObject({
			ok: true,
			value: ["undefined", false, "[1,2]", null, null],
		});
		expect(seen.size).toBe(1);
		expect(terminated.size).toBe(0);
	});

	it("reuses workers after syntax errors and thrown exceptions", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ maxIdleWorkers: 1 });

		const syntax = await sandbox.execute("const x = ;");
		expect(syntax).toMatchObject({ ok: false, error: { kind: "script", name: "SyntaxError" } });

		const thrown = await sandbox.execute("throw new Error('boom')");
		expect(thrown).toMatchObject({ ok: false, error: { kind: "script", name: "Error", message: "boom" } });

		const recovered = await sandbox.execute("return 42");
		expect(recovered).toMatchObject({ ok: true, value: 42 });
		expect(seen.size).toBe(1);
		expect(terminated.size).toBe(0);
	});

	it("terminates workers on OOM, timeout, and abort without reusing them", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({
			maxIdleWorkers: 1,
			memoryLimitBytes: 16 * 1024 * 1024,
			tools: [
				{
					name: "hang",
					execute: () => new Promise(() => {}),
				},
			],
		});

		// Uncaught OOM poisons and terminates the worker.
		const oom = await sandbox.execute(
			"const chunks = []; for (;;) chunks.push('x'.repeat(1 << 20) + chunks.length);",
		);
		expect(oom).toMatchObject({ ok: false, error: { kind: "script", name: "InternalError" } });
		expect(oom.ok ? "" : oom.error.message).toContain("out of memory");
		expect(seen.size).toBe(1);
		expect(terminated.size).toBe(1);
		const oomWorker = [...seen][0];

		// Timeout terminates the worker and never returns it to the pool.
		const timedOut = await sandbox.execute("while (true) {}", { timeoutMs: 100 });
		expect(timedOut).toMatchObject({ ok: false, error: { kind: "timeout" } });
		expect(seen.size).toBe(2);
		expect(terminated.size).toBe(2);

		// Abort terminates the worker and never returns it to the pool.
		const controller = new AbortController();
		const abortRun = sandbox.execute("await tools.hang()", { signal: controller.signal });
		await new Promise((resolve) => setTimeout(resolve, 40));
		controller.abort(new Error("stop"));
		expect(await abortRun).toMatchObject({ ok: false, error: { kind: "aborted", message: "stop" } });
		expect(seen.size).toBe(3);
		expect(terminated.size).toBe(3);

		// Next clean run spawns a brand-new healthy worker.
		const after = await sandbox.execute("return 'ok'");
		expect(after).toMatchObject({ ok: true, value: "ok" });
		expect(seen.size).toBe(4);
		expect(terminated.has(oomWorker)).toBe(true);
	});

	it("interrupts and recycles cleanly when a script catches exit()", async () => {
		const { seen, terminated } = trackWorkers();
		const sandbox = createSandbox({ maxIdleWorkers: 1 });

		const result = await sandbox.execute("try { exit(); } catch {} while (true) {}");
		expect(result).toMatchObject({ ok: true, value: undefined });
		expect(await sandbox.execute("return 'next'")).toMatchObject({ ok: true, value: "next" });
		expect(seen.size).toBe(1);
		expect(terminated.size).toBe(0);
	});

	it("produces distinct Math.random() sequences across consecutive restored runs and preserves Math.random lockdown", async () => {
		const { seen } = trackWorkers();
		const sandbox = createSandbox({ maxIdleWorkers: 1 });

		const code = `
			const values = Array.from({ length: 8 }, () => Math.random());
			let constructError = "";
			try { new Math.random(); } catch (error) { constructError = error.name; }
			let mutateError = "";
			try { (() => { "use strict"; Math.random = () => 0; })(); } catch (error) { mutateError = error.name; }
			return {
				values,
				name: Math.random.name,
				length: Math.random.length,
				frozen: Object.isFrozen(Math) && Object.isFrozen(Math.random),
				constructError,
				mutateError,
			};
		`;
		const first = await sandbox.execute(code);
		const second = await sandbox.execute(code);
		const third = await sandbox.execute(code);
		expect(seen.size).toBe(1);

		for (const result of [first, second, third]) {
			expect(result.ok).toBe(true);
			if (!result.ok) continue;
			const data = result.value as {
				values: number[];
				name: string;
				length: number;
				frozen: boolean;
				constructError: string;
				mutateError: string;
			};
			expect(data.name).toBe("random");
			expect(data.length).toBe(0);
			expect(data.frozen).toBe(true);
			expect(data.constructError).toBe("TypeError");
			expect(data.mutateError).toBe("TypeError");
			expect(data.values.every((v) => Number.isFinite(v) && v >= 0 && v < 1)).toBe(true);
		}
		const seq1 = (first.ok ? (first.value as { values: number[] }).values : []) as number[];
		const seq2 = (second.ok ? (second.value as { values: number[] }).values : []) as number[];
		const seq3 = (third.ok ? (third.value as { values: number[] }).values : []) as number[];
		expect(seq1).not.toEqual(seq2);
		expect(seq2).not.toEqual(seq3);
		expect(seq1).not.toEqual(seq3);
	});

	it("preserves deterministic reproducibility alongside non-deterministic pooled runs on the same worker", async () => {
		const { seen } = trackWorkers();
		const sandbox = createSandbox({ maxIdleWorkers: 1 });
		const code = "return [Date.now(), Math.random(), Math.random(), typeof WeakRef]";

		const runOnce = async (seed: number) => {
			const run = sandbox.start(code, { startedAt: 1_700_000_000_000, seed, onCall: () => {} });
			return run.result;
		};

		const det1 = await runOnce(42);
		const nondet1 = await sandbox.execute(code);
		const det2 = await runOnce(42);
		const nondet2 = await sandbox.execute(code);

		expect(seen.size).toBe(1);
		expect(det1.ok && det2.ok).toBe(true);
		if (det1.ok && det2.ok) {
			expect(det1.value).toEqual(det2.value);
			expect((det1.value as unknown[])[3]).toBe("undefined");
		}
		expect(nondet1.ok && nondet2.ok).toBe(true);
		if (nondet1.ok && nondet2.ok) {
			expect((nondet1.value as unknown[])[3]).toBe("function");
			expect((nondet2.value as unknown[])[3]).toBe("function");
			expect((nondet1.value as number[])[1]).not.toBe((nondet2.value as number[])[1]);
		}
	});

	it("rebuilds the snapshot cache when memoryLimitBytes changes", async () => {
		const wasm = await loadQuickJSWasm();
		const cache: VmSnapshotCache = {};
		const runWithLimit = async (memoryLimitBytes: number | undefined, code: string) => {
			let done: unknown;
			const session = await startVm({
				data: { code, tools: [], globals: [], memoryLimitBytes, store: {} },
				wasm,
				snapshotCache: cache,
				post: (message) => {
					if (message.type === "done" || message.type === "crash") done = message;
				},
				shouldInterrupt: () => false,
			});
			session.dispose();
			return done;
		};

		expect(await runWithLimit(undefined, "return 1")).toMatchObject({ type: "done", ok: true, value: "1" });
		const firstSnap = cache.entry?.snapshot;
		expect(firstSnap).toBeDefined();

		expect(await runWithLimit(16 * 1024 * 1024, "return 2")).toMatchObject({ type: "done", ok: true, value: "2" });
		expect(cache.entry?.snapshot).not.toBe(firstSnap);

		const oom = await runWithLimit(
			16 * 1024 * 1024,
			"const a = []; for (;;) a.push('x'.repeat(1 << 20) + a.length);",
		);
		expect(oom).toMatchObject({ type: "done", ok: false });
		expect((oom as { error: string }).error).toContain("out of memory");
	});

	it("lets Node exit without hanging when sandbox.close() is not called", async () => {
		const dir = await mkdtemp(join(tmpdir(), "pi-codemode-pool-exit-"));
		const script = join(dir, "exit.ts");
		const hostUrl = new URL("../src/runtime/host.ts", import.meta.url).href;
		try {
			await writeFile(
				script,
				[
					`import { CodemodeSandbox } from ${JSON.stringify(hostUrl)};`,
					`const sandbox = new CodemodeSandbox({ maxIdleWorkers: 2, idleWorkerTimeoutMs: 60_000 });`,
					`const res = await sandbox.execute("return 7");`,
					`console.log(JSON.stringify(res));`,
				].join("\n"),
			);
			const started = performance.now();
			const { stdout } = await promisify(execFile)(process.execPath, ["--conditions=source", script], {
				timeout: 10_000,
			});
			expect(JSON.parse(stdout.trim())).toMatchObject({ ok: true, value: 7 });
			expect(performance.now() - started).toBeLessThan(5_000);
		} finally {
			await rm(dir, { recursive: true, force: true });
		}
	});
});
