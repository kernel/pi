/**
 * Microbenchmark suite covering Session, Writer, CachedStorage, Harness, ConversationViews,
 * ConversationTranscript, read tool UTF-8 sizing, and Chord copyJson/isJsonValue.
 *
 *   node --conditions=source --experimental-strip-types test/session-harness-perf-bench.ts
 */

import { setTimeout as delay } from "node:timers/promises";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { copyJson, isJsonValue, type JsonValue } from "@earendil-works/chord/json";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxText, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { num, obj } from "@earendil-works/pi-schema";
import type { CompactionResult } from "../src/harness/types.ts";
import { idFromNumber } from "../src/ids.ts";
import {
	ConversationTranscript,
	type ConversationView,
	createRegistry,
	createSession,
	defineDoc,
	defineExtension,
	defineTool,
	type EntryId,
	type EntryRecord,
	Harness,
	LiveDoc,
	MemoryStorage,
} from "../src/index.ts";
import type { Transaction } from "../src/session/transaction.ts";
import { createReadTool } from "../src/tools/read.ts";
import type {
	CommitResult,
	ConversationId,
	DocumentAddress,
	DocumentPoint,
	Seq,
	StorageWrite,
	TaskId,
	TaskRecord,
} from "../src/types.ts";
import { ControlledStorage } from "./session-support.ts";

const label = process.argv[2] ?? "run";

async function benchCopyJson() {
	const payload = {
		role: "assistant",
		model: "claude-sonnet-4-5",
		provider: "anthropic",
		stopReason: "toolUse",
		timestamp: 1700000000000,
		usage: {
			input: 1200,
			output: 300,
			cacheRead: 800,
			cacheWrite: 0,
			totalTokens: 1500,
			cost: { input: 0.01, output: 0.02, cacheRead: 0, cacheWrite: 0, total: 0.03 },
		},
		content: Array.from({ length: 20 }, (_, i) => ({
			type: i % 2 === 0 ? "text" : "toolCall",
			id: `call_${i}`,
			name: "read",
			text: "hello world ".repeat(10),
			arguments: { path: `/tmp/file_${i}.ts`, offset: i * 10, limit: 100 },
		})),
	};
	for (let i = 0; i < 500; i++) {
		copyJson(payload);
		isJsonValue(payload);
	}
	const iterations = 10_000;
	let t0 = performance.now();
	for (let i = 0; i < iterations; i++) copyJson(payload);
	const copyMs = performance.now() - t0;
	t0 = performance.now();
	for (let i = 0; i < iterations; i++) isJsonValue(payload);
	const checkMs = performance.now() - t0;
	return {
		copyJsonUsPerOp: +((copyMs * 1000) / iterations).toFixed(2),
		isJsonValueUsPerOp: +((checkMs * 1000) / iterations).toFixed(2),
	};
}

async function benchWatchFanout() {
	const Note = defineDoc<{ n: number }>({
		kind: "bench.note",
		version: 1,
		scope: "conversation",
		history: "latest",
		fork: "initial",
		initial: () => ({ n: 0 }),
		checkpointWhen: () => false,
	});
	const storage = new MemoryStorage();
	const session = createSession(storage);
	const count = 5_000;
	const convIds = await session.commit(async (tx) => {
		const ids: ConversationId[] = [];
		for (let i = 0; i < count; i++) {
			const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
			(await tx.doc(Note, c.id)).n = 1;
			ids.push(c.id);
		}
		return ids;
	}, context);
	const obs = await Promise.all(
		convIds.map((id) => session.observeDoc(Note, id, { advance: () => {}, end: () => {} }, context)),
	);
	const target = convIds[0]!;
	const commits = 100;
	const t0 = performance.now();
	for (let i = 0; i < commits; i++) {
		await session.commit(async (tx) => {
			(await tx.doc(Note, target)).n = i + 2;
		}, context);
	}
	const ms = performance.now() - t0;
	for (const o of obs) o?.detach();
	await session.close(context);
	return { watchers: count, commits, totalMs: +ms.toFixed(1), msPerCommit: +(ms / commits).toFixed(3) };
}

async function benchConversationViewsFanout() {
	const storage = new MemoryStorage();
	const models = createModels();
	const harness = await Harness.open(storage, { models, registry: createRegistry() }, context);
	const count = 500;
	const convs = [];
	for (let i = 0; i < count; i++) {
		convs.push(await harness.createConversation({ ownership: { kind: "ownerless" } }, context));
	}
	const obs = await Promise.all(
		convs.map((c) => harness.observeConversation(c.id, { advance: () => {}, end: () => {} }, context)),
	);
	const target = convs[0]!;
	const commits = 100;
	const t0 = performance.now();
	for (let i = 0; i < commits; i++) {
		await target.commit(async (tx) => {
			(await tx.doc(LiveDoc, target.id)).compactionFailure = {
				taskId: idFromNumber<TaskId<CompactionResult>>(1),
				trigger: "manual",
				error: `${i}`,
			};
		}, context);
	}
	const ms = performance.now() - t0;
	for (const o of obs) o.detach();
	await harness.close(context);
	return { mounts: count, commits, totalMs: +ms.toFixed(1), msPerCommit: +(ms / commits).toFixed(3) };
}

class CountingStorage extends MemoryStorage {
	findDocumentCalls = 0;
	override findDocument(address: DocumentAddress, at: DocumentPoint, ctx: typeof context) {
		this.findDocumentCalls++;
		return super.findDocument(address, at, ctx);
	}
}

async function benchOpenAndViewBuild() {
	const raw = new ControlledStorage();
	const s = createSession(raw);
	const BenchTask = {
		definition: {
			name: "bench.task",
			version: 1,
			initial: () => ({ phase: "run" }),
			phases: { run: async () => {} },
			abort: async () => {},
		},
	};
	const statuses = ["pending", "waiting", "sleeping", "running", "completing"] as const;
	const taskCount = 50;
	const convId = await s.commit(async (tx) => {
		const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
		const taskIds: { id: TaskId; status: (typeof statuses)[number] }[] = [];
		for (let i = 0; i < taskCount; i++) {
			const id = await tx.createTask(
				BenchTask as never,
				{},
				{ ownership: { kind: "conversation" }, conversationId: c.id },
			);
			taskIds.push({ id, status: statuses[i % statuses.length]! });
		}
		return { convId: c.id, taskIds };
	}, context);
	await s.commit(async (tx) => {
		const existingTasks = await Promise.all(convId.taskIds.map(({ id }) => tx.task(id)));
		for (let i = 0; i < convId.taskIds.length; i++) {
			const status = convId.taskIds[i]!.status;
			const existing = existingTasks[i];
			if (status === "pending" || existing === undefined) continue;
			const state =
				status === "waiting"
					? { status, checkpoint: { phase: "wait" }, on: [], policy: "allSettled" as const }
					: status === "sleeping"
						? { status, checkpoint: { phase: "sleep" }, until: Date.now() + 60_000 }
						: status === "completing"
							? { status, outcome: { status: "completed" as const, result: null } }
							: { status, checkpoint: { phase: "run" } };
			const { memos: _memos, ...rest } = existing;
			const next = status === "completing" ? { ...rest, state } : { ...existing, state };
			(tx as Transaction).setTask(next as TaskRecord<JsonValue, JsonValue, JsonValue>);
		}
	}, context);
	await s.close(context);

	const latency = 10;
	const wrapped = new Proxy(raw.reopen(), {
		get(target, prop) {
			const val = Reflect.get(target, prop, target);
			if (typeof val !== "function") return val;
			if (
				prop === "scanTasks" ||
				prop === "findDocument" ||
				prop === "document" ||
				prop === "conversation" ||
				prop === "task" ||
				prop === "scanSubmissions"
			) {
				return async (...args: unknown[]) => {
					await delay(latency);
					return val.apply(target, args);
				};
			}
			return val.bind(target);
		},
	});
	const models = createModels();
	const t0 = performance.now();
	const harness = await Harness.open(wrapped, { models, registry: createRegistry() }, context);
	const openMs = performance.now() - t0;

	const t1 = performance.now();
	const obs = await harness.observeConversation(convId.convId, { advance: () => {}, end: () => {} }, context);
	const viewBuildMs = performance.now() - t1;
	obs.detach();
	await harness.close(context);
	return {
		latencyMs: latency,
		liveTasks: taskCount,
		openMs: +openMs.toFixed(1),
		viewBuildMs: +viewBuildMs.toFixed(1),
	};
}

async function benchLoadScopesParallel() {
	const raw = new ControlledStorage();
	const s = createSession(raw);
	const BenchTask = {
		definition: {
			name: "bench.task",
			version: 1,
			initial: () => ({ phase: "run" }),
			phases: { run: async () => {} },
			abort: async () => {},
		},
	};
	const taskCount = 50;
	await s.commit(async (tx) => {
		for (let i = 0; i < taskCount; i++) {
			const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
			await tx.createTask(BenchTask as never, {}, { ownership: { kind: "conversation" }, conversationId: c.id });
		}
	}, context);
	await s.close(context);

	const latency = 5;
	const wrapped = new Proxy(raw.reopen(), {
		get(target, prop) {
			const val = Reflect.get(target, prop, target);
			if (typeof val !== "function") return val;
			if (prop === "scanTasks" || prop === "conversation" || prop === "task" || prop === "scanSubmissions") {
				return async (...args: unknown[]) => {
					await delay(latency);
					return val.apply(target, args);
				};
			}
			return val.bind(target);
		},
	});
	const models = createModels();
	const t0 = performance.now();
	const harness = await Harness.open(wrapped, { models, registry: createRegistry() }, context);
	await harness.inspect(context);
	const openAndInspectMs = performance.now() - t0;
	await harness.close(context);
	return { latencyMs: latency, distinctLiveConvs: taskCount, openAndInspectMs: +openAndInspectMs.toFixed(1) };
}

async function benchNewConversationAndNestedCalls() {
	const storage = new CountingStorage();
	const models = createModels();
	const harness = await Harness.open(storage, { models, registry: createRegistry() }, context);
	storage.findDocumentCalls = 0;
	await harness.createConversation({ ownership: { kind: "ownerless" } }, context);
	const newConvFindDocCalls = storage.findDocumentCalls;
	await harness.close(context);

	const faux = fauxProvider();
	const models2 = createModels();
	models2.setProvider(faux.provider);
	const registry = createRegistry();
	const leaf = defineTool({
		name: "leaf",
		description: "leaf",
		parameters: obj({ n: num() }),
		execute: async () => ({ output: [{ type: "text", text: "ok" }] }),
	});
	const fan = defineTool({
		name: "fan",
		description: "fan",
		parameters: obj({ count: num() }),
		execute: async (args, api, callContext) => {
			await Promise.all(
				Array.from({ length: args.count }, (_, n) =>
					api.executeTool("leaf", { n }, callContext, { progress: false }),
				),
			);
			return { output: [{ type: "text", text: "done" }] };
		},
	});
	registry.install(defineExtension({ name: "bench", tools: [leaf, fan] }));
	const s2 = new CountingStorage();
	let totalCommits = 0;
	const origCommit = s2.commit.bind(s2);
	s2.commit = (
		batches: readonly (readonly StorageWrite[])[],
		receive: (i: number, seq: Seq) => void,
		ctx: typeof context,
	): Promise<CommitResult> => {
		totalCommits += batches.length;
		return origCommit(batches, receive, ctx);
	};
	const h2 = await Harness.open(s2, { models: models2, registry }, context);
	h2.resume();
	const root = await h2.root(context, { agent: { model: { provider: "faux", modelId: "faux-1" } } });
	faux.setResponses([
		fauxAssistantMessage([fauxToolCall("fan", { count: 100 }, { id: "fan" })], { stopReason: "toolUse" }),
		fauxAssistantMessage([fauxText("done")]),
	]);
	s2.findDocumentCalls = 0;
	totalCommits = 0;
	await (await root.submit({ type: "input", content: "go" }, context)).wait(context);
	await h2.waitForIdle(context);
	const nested100FindDocCalls = s2.findDocumentCalls;
	const nested100Commits = totalCommits;
	await h2.close(context);
	return { newConvFindDocCalls, nested100FindDocCalls, nested100Commits };
}

async function benchReadUtf8Sizing() {
	const chunkSize = 25;
	const totalBytes = 60 * 1024;
	const buf = new Uint8Array(totalBytes).fill(65);
	const tool = createReadTool();
	const reader = {
		info: async () => ({ ok: true as const, value: { size: totalBytes, mtimeMs: 1 } }),
		read: async (pos: number, len: number) => ({
			ok: true as const,
			value: buf.subarray(pos, Math.min(pos + Math.min(len, chunkSize), totalBytes)),
		}),
		scanLines: async () => ({
			ok: true as const,
			value: {
				newlines: 0,
				start: 0,
				end: totalBytes,
				lastLineStart: 0,
				selectedBytes: totalBytes,
				firstLineBytes: totalBytes,
			},
		}),
		close: async () => {},
	};
	const env = {
		cwd: "/tmp",
		absolutePath: async (p: string) => ({ ok: true as const, value: p }),
		exists: async () => ({ ok: true as const, value: true }),
		openBinaryReader: async () => ({ ok: true as const, value: reader }),
	};
	const api = {
		env,
		agent: async () => ({ model: undefined }),
		models: { getModel: () => undefined },
	};
	const t0 = performance.now();
	await tool.execute({ path: "/tmp/big.txt" }, api as never, context);
	const readHeadMs = performance.now() - t0;
	return { readHeadSmallChunksMs: +readHeadMs.toFixed(2), chunkSize, totalBytes };
}

async function benchTranscriptDocsOnly() {
	const conv = { id: idFromNumber<ConversationId>(1) };
	const entries: EntryRecord[] = Array.from({ length: 2000 }, (_, i) => ({
		id: idFromNumber<EntryId>(i + 1),
		conversationId: conv.id,
		kind: "note",
	}));
	const transcript = new ConversationTranscript(async () => ({ items: [] }), { pageSize: 50 });
	const view: ConversationView = { conversation: conv, entries, docs: { "pi.live": { n: 0 } } };
	transcript.merge(view);
	const iterations = 10_000;
	const t0 = performance.now();
	for (let i = 1; i <= iterations; i++) {
		transcript.merge({ conversation: conv, entries, docs: { "pi.live": { n: i } } });
	}
	const ms = performance.now() - t0;
	return {
		entries: entries.length,
		iterations,
		totalMs: +ms.toFixed(2),
		usPerMerge: +((ms * 1000) / iterations).toFixed(2),
	};
}

async function benchWriterCoalescing() {
	let commitCalls = 0;
	let totalBatches = 0;
	const raw = new MemoryStorage();
	const orig = raw.commit.bind(raw);
	raw.commit = (batches, receive, ctx) => {
		commitCalls++;
		totalBatches += batches.length;
		return orig(batches, receive, ctx);
	};
	const session = createSession(raw);
	const convIds = await session.commit(async (tx) => {
		const ids: ConversationId[] = [];
		for (let i = 0; i < 10; i++) ids.push((await tx.createConversation({ ownership: { kind: "ownerless" } })).id);
		return ids;
	}, context);
	commitCalls = 0;
	totalBatches = 0;
	await Promise.all(convIds.map((id) => session.commit((tx) => tx.appendEntry(id, { kind: "note" }), context)));
	await session.close(context);
	return { concurrentCommits: 10, storageCommitCalls: commitCalls, totalBatches };
}

const results = {
	label,
	copyJson: await benchCopyJson(),
	watchFanout: await benchWatchFanout(),
	conversationViewsFanout: await benchConversationViewsFanout(),
	openAndViewBuild: await benchOpenAndViewBuild(),
	loadScopesParallel: await benchLoadScopesParallel(),
	queries: await benchNewConversationAndNestedCalls(),
	readUtf8: await benchReadUtf8Sizing(),
	transcriptDocsOnly: await benchTranscriptDocsOnly(),
	writerCoalescing: await benchWriterCoalescing(),
};
console.log(JSON.stringify(results, null, 2));
