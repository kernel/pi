import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import { fauxAssistantMessage, fauxText, fauxToolCall } from "@earendil-works/pi-ai";
import { obj } from "@earendil-works/pi-schema";
import { describe, expect, it, vi } from "vitest";
import { idFromNumber } from "../src/ids.ts";
import {
	ConversationTranscript,
	createRegistry,
	createSession,
	defineDoc,
	defineDocFamily,
	defineTask,
	defineTool,
	type EntryId,
	type EntryRecord,
	Harness,
	MemoryStorage,
} from "../src/index.ts";
import { CachedStorage } from "../src/session/cached-storage.ts";
import { SessionImpl } from "../src/session/session.ts";
import { Writer } from "../src/session/writer.ts";
import { commitWrites } from "../src/testing/commit-writes.ts";
import { createReadTool } from "../src/tools/read.ts";
import type {
	CommitResult,
	ConversationId,
	DocumentAddress,
	DocumentPoint,
	Seq,
	StorageWrite,
	SubmissionId,
	TaskId,
	TaskRecord,
} from "../src/types.ts";
import { chatSetup, openChat } from "./chat-support.ts";
import { addTool } from "./harness-support.ts";
import { context, createConversation } from "./session-support.ts";
import { deferred } from "./task-support.ts";

const NoteDoc = defineDoc<{ n: number }>({
	kind: "test.perf.note",
	version: 1,
	scope: "conversation",
	history: "latest",
	fork: "initial",
	initial: () => ({ n: 0 }),
	checkpointWhen: () => false,
});

const TaskDoc = defineDocFamily<{ v: number }, null>({
	kind: "test.perf.taskdoc",
	version: 1,
	scope: "task",
	family: true,
	initial: () => ({ v: 0 }),
	checkpointWhen: () => false,
});

const DummyTask = defineTask<Record<string, never>, { phase: "run" }, null>({
	name: "test.perf.dummy",
	version: 1,
	initial: () => ({ phase: "run" }),
	phases: { run: async () => {} },
	abort: async () => {},
});

class CountingStorage extends MemoryStorage {
	findDocumentCalls = 0;
	taskReads = 0;
	conversationReads = 0;
	submissionReads = 0;
	override findDocument(address: DocumentAddress, at: DocumentPoint, ctx: Context) {
		this.findDocumentCalls++;
		return super.findDocument(address, at, ctx);
	}
	override task(id: TaskId, ctx: Context) {
		this.taskReads++;
		return super.task(id, ctx);
	}
	override conversation(id: ConversationId, ctx: Context) {
		this.conversationReads++;
		return super.conversation(id, ctx);
	}
	override submission(...args: Parameters<MemoryStorage["submission"]>) {
		this.submissionReads++;
		return super.submission(...args);
	}
}

describe("session and harness perf optimizations", () => {
	it("skips findDocument on brand-new non-fork conversations for doc and retireDoc", async () => {
		const storage = new CountingStorage();
		const session = createSession(storage);
		storage.findDocumentCalls = 0;
		await session.commit(async (tx) => {
			const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
			(await tx.doc(NoteDoc, c.id)).n = 7;
			await tx.retireDoc(NoteDoc, c.id);
			(await tx.doc(NoteDoc, c.id)).n = 8;
		}, context);
		expect(storage.findDocumentCalls).toBe(0);
		await session.close(context);
	});

	it("skips findDocument misses for task-scoped docs on tasks created in the Session", async () => {
		const storage = new CountingStorage();
		const session = createSession(storage);
		const taskId = await session.commit(async (tx) => {
			const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
			return tx.createTask(DummyTask, {}, { ownership: { kind: "conversation" }, conversationId: c.id });
		}, context);
		storage.findDocumentCalls = 0;
		await session.commit(async (tx) => {
			(await tx.doc(TaskDoc, taskId, "a", null)).v = 1;
			(await tx.doc(TaskDoc, taskId, "b", null)).v = 2;
		}, context);
		expect(storage.findDocumentCalls).toBe(0);
		// Existing key loads from cache; missing key still skips Storage.
		await session.commit(async (tx) => {
			expect((await tx.doc(TaskDoc, taskId, "a", null)).v).toBe(1);
			(await tx.doc(TaskDoc, taskId, "c", null)).v = 3;
		}, context);
		expect(storage.findDocumentCalls).toBe(0);
		await session.close(context);
	});

	it("delivers task-doc observer retirement and owner end once per commit", async () => {
		const storage = new CountingStorage();
		const session = new SessionImpl(storage);
		const taskId = await session.commit(async (tx) => {
			const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
			const id = await tx.createTask(DummyTask, {}, { ownership: { kind: "conversation" }, conversationId: c.id });
			(await tx.doc(TaskDoc, id, "only", null)).v = 1;
			return id;
		}, context);
		const calls: unknown[] = [];
		const ends: unknown[] = [];
		const obs = (await session.observeDoc(
			TaskDoc,
			taskId,
			"only",
			{
				advance: (call) => calls.push(call),
				end: (end) => ends.push(end),
			},
			context,
		))!;
		await session.commitWith(async (tx) => {
			const existing = (await tx.task(taskId))!;
			const { memos: _memos, ...rest } = existing;
			tx.setTask({ ...rest, state: { status: "terminal", outcome: { status: "completed", result: null } } });
		}, context);
		expect(calls).toHaveLength(1);
		expect(calls[0]).toMatchObject({ kind: "value", retired: true });
		expect(ends).toHaveLength(1);
		expect(ends[0]).toEqual({ kind: "ended" });
		obs.detach();
		await session.close(context);
	});

	it("caps idle cached documents at 2000 while keeping attached and held docs", async () => {
		const storage = new MemoryStorage();
		const session = new SessionImpl(
			storage,
			() => 1_000,
			() => 600_000,
		);
		const pinnedConv = await createConversation(session);
		const heldConv = await createConversation(session);
		await session.commit(async (tx) => {
			(await tx.doc(NoteDoc, pinnedConv)).n = 1;
			(await tx.doc(NoteDoc, heldConv)).n = 1;
		}, context);
		const obs = (await session.observeDoc(NoteDoc, pinnedConv, { advance: () => {}, end: () => {} }, context))!;
		await session.commit(
			async (tx) => {
				(await tx.doc(NoteDoc, heldConv)).n = 2;
			},
			context,
			{ persistence: { kind: "deferred", withinMs: Number.POSITIVE_INFINITY } },
		);
		await session.commit(async (tx) => {
			for (let i = 0; i < 2050; i++) {
				const c = await tx.createConversation({ ownership: { kind: "ownerless" } });
				(await tx.doc(NoteDoc, c.id)).n = i;
			}
		}, context);
		await session.readOnLine(async () => {});
		expect(session.documentCacheSizes.cached).toBe(2000);
		expect(session.documentCacheSizes.attached).toBe(2);
		expect(await session.snapshot(NoteDoc, pinnedConv, context)).toEqual({ n: 1 });
		expect(await session.snapshot(NoteDoc, heldConv, context)).toEqual({ n: 2 });
		obs.detach();
		await session.close(context);
	});

	it("warms CachedStorage from scans without overwriting fresher published writes and caches submission misses", async () => {
		const backend = new CountingStorage();
		const convId = idFromNumber<ConversationId>(1);
		const taskId = idFromNumber<TaskId<JsonValue>>(2);
		const subId = idFromNumber<SubmissionId>(3);
		const makeTask = (status: "pending" | "running"): TaskRecord<JsonValue, JsonValue, JsonValue> => ({
			id: taskId,
			conversationId: convId,
			kind: "test.task",
			version: 1,
			input: null,
			background: false,
			abortRequested: false,
			state: { status, checkpoint: { phase: "run" } },
		});
		await commitWrites(
			backend,
			[
				{ type: "conversation", value: { id: convId } },
				{ type: "task", value: makeTask("pending") },
				{
					type: "submission",
					value: {
						id: subId,
						conversationId: convId,
						type: "input",
						status: "queued",
					},
				},
			],
			context,
		);
		const cached = new CachedStorage(backend);
		await cached.scanConversations({}, 10, undefined, context);
		await cached.scanTasks({}, 10, undefined, context);
		await cached.scanSubmissions({}, 10, undefined, context);
		expect(await cached.conversation(convId, context)).toBeDefined();
		expect(await cached.task(taskId, context)).toBeDefined();
		expect(await cached.submission(subId, context)).toBeDefined();
		expect(backend.conversationReads).toBe(0);
		expect(backend.taskReads).toBe(0);
		expect(backend.submissionReads).toBe(0);

		// A fresh CachedStorage warms submission cache from scanSubmissions.
		const cached2 = new CachedStorage(backend);
		await cached2.scanSubmissions({}, 10, undefined, context);
		expect(await cached2.submission(subId, context)).toBeDefined();
		expect(backend.submissionReads).toBe(0);

		// Overlapping stale scan must not overwrite a fresher published write.
		const gate = deferred();
		const origScan = backend.scanTasks.bind(backend);
		const scanSpy = vi.spyOn(backend, "scanTasks").mockImplementationOnce(async (...args) => {
			const result = await origScan(...args);
			await gate.promise;
			return result;
		});
		const cached3 = new CachedStorage(backend);
		const scanning = cached3.scanTasks({}, 10, undefined, context);
		await Promise.resolve();
		cached3.published([{ type: "task", value: makeTask("running") }]);
		gate.resolve();
		await scanning;
		scanSpy.mockRestore();
		expect((await cached3.task(taskId, context))?.state.status).toBe("running");
	});

	it("coalesces same-tick Writer.admit() calls into one commit batch", async () => {
		const calls: (readonly (readonly StorageWrite[])[])[] = [];
		const writer = new Writer({
			commit: async (batches, receive) => {
				calls.push(batches);
				batches.forEach((_, index) => {
					receive(index, (index + 1) as Seq);
				});
				return { kind: "stored", stored: batches.length };
			},
			stored: () => {},
			publishing: (publish) => {
				publish();
				return undefined;
			},
			failure: () => undefined,
			fail: () => {},
			report: () => {},
		});
		const makeSpec = (index: number) => ({
			index,
			writes: [{ type: "conversation", value: { id: idFromNumber<ConversationId>(index + 1) } }] as const,
			keys: [`conv:${index + 1}`],
			context,
			publish: () => undefined,
			discard: () => {},
		});
		const a = writer.admit(makeSpec(0));
		const b = writer.admit(makeSpec(1));
		const c = writer.admit(makeSpec(2));
		await Promise.all([a.outcome, b.outcome, c.outcome, writer.drained()]);
		expect(calls).toHaveLength(1);
		expect(calls[0]).toHaveLength(3);
	});

	it("skips validateValue on holdable deferred commits and validates full value in storeHeld", async () => {
		const storage = new MemoryStorage();
		const validateValue = vi.fn((value: unknown) => {
			if (JSON.stringify(value).includes("REJECT")) throw new Error("rejected");
		});
		const session = createSession(storage, { validateValue, persistWithinMs: Infinity });
		const convId = await session.commit(
			async (tx) => (await tx.createConversation({ ownership: { kind: "ownerless" } })).id,
			context,
		);
		await session.commit(async (tx) => {
			await tx.doc(NoteDoc, convId);
		}, context);
		validateValue.mockClear();
		await session.commit(
			async (tx) => {
				(await tx.doc(NoteDoc, convId)).n = 5;
			},
			context,
			{ persistence: { kind: "deferred" } },
		);
		expect(validateValue).not.toHaveBeenCalled();
		await session.close(context);
		expect(validateValue).toHaveBeenCalled();
	});

	it("runs TaskScheduler.open() scans in parallel", async () => {
		const storage = new MemoryStorage();
		let inFlight = 0;
		let maxInFlight = 0;
		const origScan = storage.scanTasks.bind(storage);
		storage.scanTasks = async (...args) => {
			inFlight++;
			maxInFlight = Math.max(maxInFlight, inFlight);
			await new Promise((resolve) => setTimeout(resolve, 10));
			try {
				return await origScan(...args);
			} finally {
				inFlight--;
			}
		};
		const harness = await Harness.open(storage, { models: chatSetup().models, registry: createRegistry() }, context);
		expect(maxInFlight).toBe(5);
		await harness.close(context);
	});

	it("folds MADE_NESTED_CALLS memo into startNestedCall's commit", async () => {
		const setup = chatSetup();
		addTool(
			setup.registry,
			defineTool({
				name: "leaf",
				description: "leaf",
				parameters: obj({}),
				execute: async () => ({ output: [{ type: "text", text: "ok" }] }),
			}),
		);
		addTool(
			setup.registry,
			defineTool({
				name: "caller",
				description: "caller",
				parameters: obj({}),
				execute: async (_args, api, callContext) => {
					await api.executeTool("leaf", {}, callContext, { progress: false });
					return { output: [{ type: "text", text: "done" }] };
				},
			}),
		);
		setup.faux.setResponses([
			fauxAssistantMessage([fauxToolCall("caller", {}, { id: "c1" })], { stopReason: "toolUse" }),
			fauxAssistantMessage([fauxText("done")]),
		]);
		const storage = new MemoryStorage();
		const memoOnlyCommits: (readonly StorageWrite[])[] = [];
		const origCommit = storage.commit.bind(storage);
		storage.commit = (batches, receive, ctx): Promise<CommitResult> => {
			for (const batch of batches) {
				if (
					batch.length === 1 &&
					batch[0]!.type === "task" &&
					batch[0]!.value.memos !== undefined &&
					Object.hasOwn(batch[0]!.value.memos, "pi.tool.madeNestedCalls")
				) {
					memoOnlyCommits.push(batch);
				}
			}
			return origCommit(batches, receive, ctx);
		};
		const { harness, root } = await openChat(storage, setup);
		await (await root.submit({ type: "input", content: "go" }, context)).wait(context);
		await harness.waitForIdle(context);
		expect(memoOnlyCommits).toHaveLength(0);
		await harness.close(context);
	});

	it("avoids rescanning entries on docs-only ConversationTranscript updates including fresh arrays", () => {
		const conv = { id: idFromNumber<ConversationId>(1) };
		const entries: EntryRecord[] = Array.from({ length: 100 }, (_, i) => ({
			id: idFromNumber<EntryId>(i + 1),
			conversationId: conv.id,
			kind: "note",
		}));
		const transcript = new ConversationTranscript(async () => ({ items: [] }));
		const first = transcript.merge({ conversation: conv, entries, docs: { "pi.live": { n: 1 } } });
		const second = transcript.merge({ conversation: conv, entries, docs: { "pi.live": { n: 2 } } });
		const third = transcript.merge({ conversation: conv, entries: [...entries], docs: { "pi.live": { n: 3 } } });
		expect(second.items).toBe(first.items);
		expect(third.items).toBe(first.items);
		expect(third.docs).toEqual({ "pi.live": { n: 3 } });
	});

	it("tracks UTF-8 byte lengths incrementally in read tool across split multi-byte chunks", async () => {
		const text = `${"é".repeat(1000)}${"🚀".repeat(500)}\nsecond line\n`;
		const buf = new TextEncoder().encode(text);
		const tool = createReadTool();
		const reader = {
			info: async () => ({ ok: true as const, value: { size: buf.length, mtimeMs: 1 } }),
			read: async (pos: number, len: number) => ({
				ok: true as const,
				value: buf.subarray(pos, Math.min(pos + Math.min(len, 3), buf.length)),
			}),
			scanLines: async () => ({
				ok: true as const,
				value: {
					newlines: 2,
					start: 0,
					end: buf.length,
					lastLineStart: buf.length,
					selectedBytes: buf.length,
					firstLineBytes: buf.indexOf(10),
				},
			}),
			close: async () => {},
		};
		const api = {
			env: {
				cwd: "/tmp",
				absolutePath: async (p: string) => ({ ok: true as const, value: p }),
				exists: async () => ({ ok: true as const, value: true }),
				openBinaryReader: async () => ({ ok: true as const, value: reader }),
			},
			agent: async () => ({ model: undefined }),
			models: { getModel: () => undefined },
		};
		const result = await tool.execute({ path: "/tmp/utf8.txt" }, api as never, context);
		expect(result.structuredOutput).toBe(text);
	});

	it("parallelizes ConversationViews.#build() document loads and dispatches only touched mounts", async () => {
		const storage = new CountingStorage();
		let inFlight = 0;
		let maxInFlight = 0;
		const origFind = storage.findDocument.bind(storage);
		storage.findDocument = async (...args) => {
			inFlight++;
			maxInFlight = Math.max(maxInFlight, inFlight);
			await new Promise((resolve) => setTimeout(resolve, 10));
			try {
				return await origFind(...args);
			} finally {
				inFlight--;
			}
		};
		const harness = await Harness.open(storage, { models: chatSetup().models, registry: createRegistry() }, context);
		const c1 = await harness.createConversation({ ownership: { kind: "ownerless" } }, context);
		const c2 = await harness.createConversation({ ownership: { kind: "ownerless" } }, context);
		const c1Calls: unknown[] = [];
		const c2Calls: unknown[] = [];
		await (harness as unknown as SessionImpl).unloadDocuments();
		inFlight = 0;
		maxInFlight = 0;
		const o1 = await harness.observeConversation(
			c1.id,
			{ advance: (call) => c1Calls.push(call), end: () => {} },
			context,
		);
		const o2 = await harness.observeConversation(
			c2.id,
			{ advance: (call) => c2Calls.push(call), end: () => {} },
			context,
		);
		expect(maxInFlight).toBe(5);
		await c1.commit(async (tx) => {
			await tx.appendEntry(c1.id, { kind: "note" });
		}, context);
		expect(c1Calls).toHaveLength(1);
		expect(c2Calls).toHaveLength(0);
		o1.detach();
		o2.detach();
		await harness.close(context);
	});
});
