import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import { commitWrites, registerStorageConformance } from "@earendil-works/pi-durable/testing";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { StorageRequestError } from "../src/errors.ts";
import { idFromNumber } from "../src/ids.ts";
import type { PostgresPool } from "../src/storage/postgres/database.ts";
import {
	applyPostgresMigrations,
	CURRENT_POSTGRES_SCHEMA_VERSION,
	POSTGRES_MIGRATIONS,
	PostgresStorage,
	type PostgresValueCodec,
} from "../src/storage/postgres/index.ts";
import type {
	CommitResult,
	ConversationId,
	DocumentCreate,
	DocumentId,
	EntryId,
	Id,
	Seq,
	Storage,
	StorageWrite,
	SubmissionId,
	TaskId,
} from "../src/types.ts";
import { ROOT_CONVERSATION_ID } from "../src/types.ts";

// Set to a database the tests may create and drop schemas in, e.g. postgres://postgres:pg@localhost:5432/postgres.
const url = process.env.PI_DURABLE_POSTGRES_URL;
const describePostgres = describe.skipIf(url === undefined);
const context = BACKGROUND_CONTEXT;
const schema = `pi_durable_test_${randomUUID().replaceAll("-", "")}`;
const openStorages = new Set<Storage>();
let pool: pg.Pool;

beforeAll(async () => {
	if (url === undefined) return;
	pool = new pg.Pool({ connectionString: url, max: 20 });
	await applyPostgresMigrations(pool, schema);
});

afterEach(async () => {
	for (const storage of openStorages) await storage.close(context);
	openStorages.clear();
});

afterAll(async () => {
	if (url === undefined) return;
	await pool.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
	await pool.end();
});

async function openStorage(session: string = randomUUID(), codec?: PostgresValueCodec): Promise<PostgresStorage> {
	const storage = await PostgresStorage.open(pool, { session, schema, codec });
	openStorages.add(storage);
	return storage;
}

/** Reopens the Session after every commit, so each later call reads what an earlier process persisted. */
class ReopeningStorage implements Storage {
	private current: PostgresStorage;
	private readonly session: string;
	private closed = false;
	private readonly codec: PostgresValueCodec | undefined;

	constructor(current: PostgresStorage, session: string, codec?: PostgresValueCodec) {
		this.current = current;
		this.session = session;
		this.codec = codec;
	}

	async commit(
		batches: readonly (readonly StorageWrite[])[],
		receive: (index: number, seq: Seq) => void,
		commitContext: Context,
	): Promise<CommitResult> {
		if (this.closed) return this.current.commit(batches, receive, commitContext);
		try {
			return await this.current.commit(batches, receive, commitContext);
		} finally {
			await this.current.close(context);
			this.current = await PostgresStorage.open(pool, { session: this.session, schema, codec: this.codec });
		}
	}

	mintId<I extends Id<string>>(): Promise<I> {
		return this.current.mintId<I>();
	}
	conversation: Storage["conversation"] = (id, readContext) => this.current.conversation(id, readContext);
	scanConversations: Storage["scanConversations"] = (query, limit, cursor, readContext) =>
		this.current.scanConversations(query, limit, cursor, readContext);
	entry(id: EntryId, readContext: Context): ReturnType<Storage["entry"]>;
	entry(conversationId: ConversationId, id: EntryId, readContext: Context): ReturnType<Storage["entry"]>;
	entry(idOrConversationId: EntryId | ConversationId, idOrContext: EntryId | Context, readContext?: Context) {
		if (readContext === undefined) {
			return this.current.entry(idFromNumber<EntryId>(idOrConversationId), idOrContext as Context);
		}
		if (typeof idOrContext !== "number") throw new TypeError("Storage.entry() requires an entry ID");
		return this.current.entry(
			idFromNumber<ConversationId>(idOrConversationId),
			idFromNumber<EntryId>(idOrContext),
			readContext,
		);
	}
	findLatestHeadMarker: Storage["findLatestHeadMarker"] = (conversationId, at, readContext) =>
		this.current.findLatestHeadMarker(conversationId, at, readContext);
	scanEntries: Storage["scanEntries"] = (query, limit, cursor, readContext) =>
		this.current.scanEntries(query, limit, cursor, readContext);
	task: Storage["task"] = (id, readContext) => this.current.task(id, readContext);
	scanTasks: Storage["scanTasks"] = (query, limit, cursor, readContext) =>
		this.current.scanTasks(query, limit, cursor, readContext);
	submission: Storage["submission"] = (id, readContext) => this.current.submission(id, readContext);
	scanSubmissions: Storage["scanSubmissions"] = (query, limit, cursor, readContext) =>
		this.current.scanSubmissions(query, limit, cursor, readContext);
	submissionByRequest: Storage["submissionByRequest"] = (conversationId, requestId, readContext) =>
		this.current.submissionByRequest(conversationId, requestId, readContext);
	findDocument: Storage["findDocument"] = (address, at, readContext) =>
		this.current.findDocument(address, at, readContext);
	document: Storage["document"] = (id, at, readContext) => this.current.document(id, at, readContext);
	scanDocuments: Storage["scanDocuments"] = (query, limit, cursor, readContext) =>
		this.current.scanDocuments(query, limit, cursor, readContext);

	async close(closeContext: Context): Promise<void> {
		if (this.closed) return;
		this.closed = true;
		await this.current.close(closeContext);
	}
}

registerStorageConformance({ describe: describePostgres, expect, it }, "PostgresStorage", async (use) =>
	use(await openStorage()),
);

registerStorageConformance({ describe: describePostgres, expect, it }, "PostgresStorage across reopen", async (use) => {
	const session = randomUUID();
	const storage = new ReopeningStorage(await PostgresStorage.open(pool, { session, schema }), session);
	try {
		await use(storage);
	} finally {
		await storage.close(context);
	}
});

const testCodec: PostgresValueCodec = {
	async encode(address, json) {
		return JSON.stringify(Buffer.from(JSON.stringify({ address, json })).toString("base64"));
	},
	async decode(address, json) {
		const stored = JSON.parse(json) as unknown;
		if (typeof stored !== "string") return json;
		const decoded = JSON.parse(Buffer.from(stored, "base64").toString()) as { address: unknown; json: string };
		expect(decoded.address).toEqual(address);
		return decoded.json;
	},
};

registerStorageConformance(
	{ describe: describePostgres, expect, it },
	"PostgresStorage codec across reopen",
	async (use) => {
		const session = randomUUID();
		const storage = new ReopeningStorage(await openStorage(session, testCodec), session, testCodec);
		try {
			await use(storage);
		} finally {
			await storage.close(context);
		}
	},
);

describePostgres("Postgres value codec", () => {
	it("does not retain a stale entry window when a commit overlaps decoding", async () => {
		const session = randomUUID();
		const first = await openStorage(session, testCodec);
		await createRoot(first);
		const oldId = await first.mintId<EntryId>();
		await commitWrites(first, [message(oldId)], context);
		await first.close(context);
		let enter!: () => void;
		let release!: () => void;
		const entered = new Promise<void>((resolve) => {
			enter = resolve;
		});
		const released = new Promise<void>((resolve) => {
			release = resolve;
		});
		let blocked = false;
		const storage = await openStorage(session, {
			...testCodec,
			async decode(address, json) {
				if (address.table === "entries" && !blocked) {
					blocked = true;
					enter();
					await released;
					await new Promise<void>((resolve) => setTimeout(resolve, 0));
				}
				return testCodec.decode(address, json);
			},
		});
		const reading = storage.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 10, undefined, context);
		await entered;
		const newId = await storage.mintId<EntryId>();
		await commitWrites(storage, [message(newId)], context);
		const during = await storage.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 10, undefined, context);
		expect(during.items.map((entry) => entry.id)).toContain(newId);
		release();
		await reading;
		const after = await storage.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 10, undefined, context);
		expect(after.items.map((entry) => entry.id)).toContain(newId);
	});

	it("rejects encoded records without a decoder", async () => {
		const session = randomUUID();
		const first = await openStorage(session, testCodec);
		await createRoot(first);
		const id = await first.mintId<EntryId>();
		await commitWrites(first, [message(id)], context);
		await first.close(context);
		const plain = await openStorage(session);
		await expect(plain.entry(id, context)).rejects.toThrow("compatible value codec");
	});
	it("persists transformed records and reads legacy records through the codec", async () => {
		const session = randomUUID();
		const legacy = await openStorage(session);
		await createRoot(legacy);
		const first = await legacy.mintId<EntryId>();
		await commitWrites(legacy, [message(first)], context);
		await legacy.close(context);
		const encrypted = await openStorage(session, testCodec);
		expect((await encrypted.entry(first, context))?.entry.id).toBe(first);
		const second = await encrypted.mintId<EntryId>();
		await commitWrites(encrypted, [message(second)], context);
		const rows = await pool.query(
			`SELECT json_typeof(record) AS type FROM "${schema}".entries WHERE session_id=$1 ORDER BY id`,
			[session],
		);
		expect(rows.rows.map((row) => row.type)).toEqual(["object", "string"]);
	});

	it("does not write plaintext when encoding fails", async () => {
		const session = randomUUID();
		const storage = await openStorage(session, {
			...testCodec,
			async encode() {
				throw new Error("codec unavailable");
			},
		});
		await createRoot(storage);
		const id = await storage.mintId<EntryId>();
		const result = await storage.commit([[message(id)]], () => {}, context);
		expect(result.stored).toBe(0);
		expect(result.kind).toBe("refused");
		const rows = await pool.query(`SELECT id FROM "${schema}".entries WHERE session_id=$1`, [session]);
		expect(rows.rows).toEqual([]);
	});
});

async function createRoot(storage: Storage): Promise<Seq> {
	return commitWrites(storage, [{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }], context);
}

function message(id: EntryId): StorageWrite {
	return { type: "entry", value: { id, conversationId: ROOT_CONVERSATION_ID, kind: "message" } };
}

describePostgres("PostgresStorage ownership", () => {
	it("keeps Sessions in one schema independent", async () => {
		const first = await openStorage();
		const second = await openStorage();
		await createRoot(first);
		expect(await first.mintId()).toBe(2);
		expect(await second.mintId()).toBe(2);
		expect(await second.conversation(ROOT_CONVERSATION_ID, context)).toBeUndefined();
		await expect(createRoot(second)).resolves.toBe(1);
	});

	it("hands a Session to a later open and rejects the earlier owner's commits", async () => {
		const session = randomUUID();
		const first = await openStorage(session);
		await createRoot(first);
		const second = await openStorage(session);
		const entryId = await first.mintId<EntryId>();
		await expect(commitWrites(first, [message(entryId)], context)).rejects.toThrow("was opened by another process");
		await expect(first.mintId()).rejects.toThrow("lost ownership");
		await expect(commitWrites(second, [message(entryId)], context)).resolves.toBe(2);
	});

	it("rejects commits after another process takes ownership", async () => {
		const session = randomUUID();
		const storage = await openStorage(session);
		await createRoot(storage);
		await pool.query(`UPDATE "${schema}".sessions SET owner = 'another-process' WHERE session_id = $1`, [session]);
		const entryId = await storage.mintId<EntryId>();
		await expect(commitWrites(storage, [message(entryId)], context)).rejects.toThrow("was opened by another process");
		await expect(storage.conversation(ROOT_CONVERSATION_ID, context)).rejects.toThrow("lost ownership");
	});

	it("persists the ID and commit sequence across reopen", async () => {
		const session = randomUUID();
		const first = await openStorage(session);
		await createRoot(first);
		const minted = await first.mintId<EntryId>();
		await commitWrites(first, [message(minted)], context);
		await first.close(context);
		const second = await openStorage(session);
		expect(await second.mintId()).toBe(minted + 1);
		await expect(createRoot(second)).rejects.toThrow("already belongs to conversation");
		const entryId = await second.mintId<EntryId>();
		await expect(commitWrites(second, [message(entryId)], context)).resolves.toBe(3);
	});
});

describePostgres("PostgresStorage round trips", () => {
	it("stores a group of batches in one call, and a copy once the batches before it are durable", async () => {
		let queries = 0;
		const counting: PostgresPool = {
			query: (text, values) => {
				queries++;
				return pool.query(text, values);
			},
			connect: () => pool.connect(),
		};
		const storage = await PostgresStorage.open(counting, { session: randomUUID(), schema, migrate: false });
		openStorages.add(storage);
		await createRoot(storage);
		const ids = [await storage.mintId<EntryId>(), await storage.mintId<EntryId>(), await storage.mintId<EntryId>()];
		const receipts: number[] = [];
		queries = 0;
		const grouped = await storage.commit(
			ids.map((id) => [message(id)]),
			(index) => receipts.push(index),
			context,
		);
		expect(grouped).toEqual({ kind: "stored", stored: 3 });
		expect(receipts).toEqual([0, 1, 2]);
		expect(queries).toBe(1);

		const sourceId = await storage.mintId<DocumentId>();
		const copyId = await storage.mintId<DocumentId>();
		const childId = await storage.mintId<ConversationId>();
		const record = (id: DocumentId, conversationId: ConversationId): DocumentCreate => ({
			id,
			kind: "trip",
			scope: { kind: "conversation", conversationId },
			history: "rewindable",
			fork: "asOf",
		});
		queries = 0;
		const copied = await storage.commit(
			[
				[
					{
						type: "document.create",
						record: record(sourceId, ROOT_CONVERSATION_ID),
						content: { kind: "base", version: 1, value: { n: 1 } },
					},
				],
				[{ type: "document.change", id: sourceId, content: { kind: "delta", version: 1, ops: [["s", ["n"], 2]] } }],
				[
					{ type: "conversation", value: { id: childId } },
					{ type: "document.copy", record: record(copyId, childId), source: { id: sourceId, at: "current" } },
				],
			],
			() => {},
			context,
		);
		expect(copied).toEqual({ kind: "stored", stored: 3 });
		// The two batches before the copy in one call, the copy's source read once they are durable, then the copy's call.
		expect(queries).toBe(3);
		expect((await storage.document(copyId, "current", context))?.value).toEqual({ n: 2 });
	});
});

describePostgres("PostgresStorage reads that overlap a commit", () => {
	/** A pool whose next query containing `match` runs in Postgres at once and is answered only when released. */
	function holdingPool() {
		let held: { readonly match: string; readonly reached: () => void; readonly released: Promise<void> } | undefined;
		const holding: PostgresPool = {
			query: async (text, values) => {
				const result = await pool.query(text, values);
				const hold = held;
				if (hold !== undefined && text.includes(hold.match)) {
					held = undefined;
					hold.reached();
					await hold.released;
				}
				return result;
			},
			connect: () => pool.connect(),
		};
		return {
			pool: holding,
			hold(match: string): { readonly reached: Promise<void>; readonly release: () => void } {
				const reached = Promise.withResolvers<void>();
				const released = Promise.withResolvers<void>();
				held = { match, reached: reached.resolve, released: released.promise };
				return { reached: reached.promise, release: released.resolve };
			},
		};
	}

	/** A Session holding one document with the text "a", reopened so nothing of it is cached. */
	async function reopenedWithDocument() {
		const session = randomUUID();
		const first = await openStorage(session);
		await createRoot(first);
		const id = await first.mintId<DocumentId>();
		const record: DocumentCreate = {
			id,
			kind: "overlap",
			scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID },
			history: "latest",
			fork: "current",
		};
		await commitWrites(
			first,
			[{ type: "document.create", record, content: { kind: "base", version: 1, value: { text: "a" } } }],
			context,
		);
		await first.close(context);
		const gate = holdingPool();
		const storage = await PostgresStorage.open(gate.pool, { session, schema, migrate: false });
		openStorages.add(storage);
		const append: StorageWrite = {
			type: "document.change",
			id,
			content: { kind: "delta", version: 1, ops: [["a", ["text"], "b"]] },
		};
		return { storage, gate, id, append };
	}

	it("does not apply a commit twice to a document read after Postgres stored it and before it was absorbed", async () => {
		const { storage, gate, id, append } = await reopenedWithDocument();
		const stored = gate.hold("commit_batches");
		const committing = commitWrites(storage, [append], context);
		try {
			await stored.reached;
			expect((await storage.document(id, "current", context))?.value).toEqual({ text: "ab" });
		} finally {
			stored.release();
		}
		await committing;
		expect((await storage.document(id, "current", context))?.value).toEqual({ text: "ab" });
	});

	it("does not put back a document read before a commit and answered after it", async () => {
		const { storage, gate, id, append } = await reopenedWithDocument();
		const read = gate.hold("LEFT JOIN LATERAL");
		const reading = storage.document(id, "current", context);
		try {
			await read.reached;
			await commitWrites(storage, [append], context);
		} finally {
			read.release();
		}
		expect((await reading)?.value).toEqual({ text: "a" });
		expect((await storage.document(id, "current", context))?.value).toEqual({ text: "ab" });
	});
});

describePostgres("PostgresStorage invalid requests", () => {
	it("fail the read with StorageRequestError, not the Session", async () => {
		const storage = await openStorage();
		await createRoot(storage);
		const entryId = await storage.mintId<EntryId>();
		const documentId = await storage.mintId<DocumentId>();
		const seq = await commitWrites(
			storage,
			[
				message(entryId),
				{
					type: "document.create",
					record: {
						id: documentId,
						kind: "latest",
						scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID },
						history: "latest",
						fork: "current",
					},
					content: { kind: "base", version: 1, value: {} },
				},
			],
			context,
		);
		const unknown = idFromNumber<ConversationId>(999_999);
		await expect(storage.entry(unknown, entryId, context)).rejects.toBeInstanceOf(StorageRequestError);
		await expect(storage.findLatestHeadMarker(unknown, undefined, context)).rejects.toBeInstanceOf(
			StorageRequestError,
		);
		await expect(storage.document(documentId, seq, context)).rejects.toBeInstanceOf(StorageRequestError);
	});
});

describePostgres("Postgres migrations", () => {
	it("are idempotent and record the current version", async () => {
		await applyPostgresMigrations(pool, schema);
		const result = await pool.query<{ version: number }>(`SELECT version FROM "${schema}".durable_schema`);
		expect(result.rows).toEqual([{ version: CURRENT_POSTGRES_SCHEMA_VERSION }]);
	});

	it("serialize concurrent first opens of a fresh schema", async () => {
		const fresh = `pi_durable_test_${randomUUID().replaceAll("-", "")}`;
		try {
			const storages = await Promise.all(
				Array.from({ length: 4 }, () => PostgresStorage.open(pool, { session: randomUUID(), schema: fresh })),
			);
			for (const storage of storages) await storage.close(context);
		} finally {
			await pool.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
		}
	});

	it("reject a schema newer than this package supports", async () => {
		const fresh = `pi_durable_test_${randomUUID().replaceAll("-", "")}`;
		try {
			await applyPostgresMigrations(pool, fresh);
			await pool.query(`UPDATE "${fresh}".durable_schema SET version = 99`);
			await expect(PostgresStorage.open(pool, { session: randomUUID(), schema: fresh })).rejects.toThrow(
				"is newer than supported version",
			);
		} finally {
			await pool.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
		}
	});

	it("skips locking and DDL when the schema is already current", async () => {
		const statements: string[] = [];
		const recording: PostgresPool = {
			query: (text, values) => {
				statements.push(text);
				return pool.query(text, values);
			},
			connect: () => pool.connect(),
		};
		await applyPostgresMigrations(recording, schema);
		expect(statements).toHaveLength(1);
		expect(statements[0]).not.toMatch(/BEGIN|advisory|CREATE|ALTER/);
	});

	it("upgrades v3 commit functions in place without bumping schema version", async () => {
		const fresh = `pi_durable_test_${randomUUID().replaceAll("-", "")}`;
		try {
			// Run the original migration history without the repeatable function update.
			await applyPostgresMigrations(pool, fresh, [...POSTGRES_MIGRATIONS]);
			const legacy = await pool.query<{ helper: string | null }>(
				`SELECT to_regprocedure('"${fresh}".commit_batch_locked(text,bigint,json)') AS helper`,
			);
			expect(legacy.rows[0]?.helper).toBeNull();
			await applyPostgresMigrations(pool, fresh);
			const version = await pool.query<{ version: number }>(`SELECT version FROM "${fresh}".durable_schema`);
			expect(version.rows).toEqual([{ version: CURRENT_POSTGRES_SCHEMA_VERSION }]);
			const fnCheck = await pool.query<{ proname: string }>(
				`SELECT p.proname FROM pg_catalog.pg_proc p
				 JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
				 WHERE n.nspname = $1 AND p.proname IN ('commit_batch_locked', 'commit_batch', 'commit_batches')
				 ORDER BY p.proname`,
				[fresh],
			);
			expect(fnCheck.rows.map((r) => r.proname)).toEqual(["commit_batch", "commit_batch_locked", "commit_batches"]);
			const storage = await PostgresStorage.open(pool, { session: randomUUID(), schema: fresh, migrate: false });
			openStorages.add(storage);
			await createRoot(storage);
			expect((await storage.conversation(ROOT_CONVERSATION_ID, context))?.id).toBe(ROOT_CONVERSATION_ID);
		} finally {
			await pool.query(`DROP SCHEMA IF EXISTS "${fresh}" CASCADE`);
		}
	});
});

describePostgres("PostgresStorage performance invariants", () => {
	it("skips dead-tuple rewrites on identical task and submission updates", async () => {
		const session = randomUUID();
		const storage = await openStorage(session);
		await createRoot(storage);
		const taskId = await storage.mintId<TaskId<JsonValue>>();
		const task: StorageWrite = {
			type: "task",
			value: {
				id: taskId,
				conversationId: ROOT_CONVERSATION_ID,
				kind: "noop.task",
				version: 1,
				input: { k: "v" },
				state: { status: "pending", checkpoint: { step: 1 } },
				background: false,
				abortRequested: false,
			},
		};
		const subId = await storage.mintId<SubmissionId>();
		const sub: StorageWrite = {
			type: "submission",
			value: {
				id: subId,
				conversationId: ROOT_CONVERSATION_ID,
				requestId: "req-noop",
				type: "write",
				status: "queued",
			},
		};
		await commitWrites(storage, [task, sub], context);
		const beforeTask = (
			await pool.query<{ ctid: string; xmin: string }>(
				`SELECT ctid::text, xmin::text FROM "${schema}".tasks WHERE session_id = $1 AND id = $2`,
				[session, taskId],
			)
		).rows[0]!;
		const beforeSub = (
			await pool.query<{ ctid: string; xmin: string }>(
				`SELECT ctid::text, xmin::text FROM "${schema}".submissions WHERE session_id = $1 AND id = $2`,
				[session, subId],
			)
		).rows[0]!;
		await commitWrites(storage, [task, sub], context);
		const afterTask = (
			await pool.query<{ ctid: string; xmin: string }>(
				`SELECT ctid::text, xmin::text FROM "${schema}".tasks WHERE session_id = $1 AND id = $2`,
				[session, taskId],
			)
		).rows[0]!;
		const afterSub = (
			await pool.query<{ ctid: string; xmin: string }>(
				`SELECT ctid::text, xmin::text FROM "${schema}".submissions WHERE session_id = $1 AND id = $2`,
				[session, subId],
			)
		).rows[0]!;
		expect(afterTask).toEqual(beforeTask);
		expect(afterSub).toEqual(beforeSub);
	});

	it("commits grouped batches without subtransactions and updates sessions once on prefix refusal or success", async () => {
		const session = randomUUID();
		const storage = await openStorage(session);
		await createRoot(storage);
		const beforeRefuse = (
			await pool.query<{ ctid: string; xmin: string; next_seq: string }>(
				`SELECT ctid::text, xmin::text, next_seq::text FROM "${schema}".sessions WHERE session_id = $1`,
				[session],
			)
		).rows[0]!;
		// Refusal on batch 0 leaves the sessions row untouched.
		const zeroRefusal = await storage.commit(
			[[{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }]],
			() => {},
			context,
		);
		expect(zeroRefusal.kind).toBe("refused");
		expect(zeroRefusal.stored).toBe(0);
		const afterZeroRefuse = (
			await pool.query<{ ctid: string; xmin: string; next_seq: string }>(
				`SELECT ctid::text, xmin::text, next_seq::text FROM "${schema}".sessions WHERE session_id = $1`,
				[session],
			)
		).rows[0]!;
		expect(afterZeroRefuse).toEqual(beforeRefuse);

		const entryIds: EntryId[] = [];
		for (let i = 0; i < 8; i++) entryIds.push(await storage.mintId<EntryId>());
		const ok = await storage.commit(
			entryIds.map((id) => [message(id)]),
			() => {},
			context,
		);
		expect(ok).toEqual({ kind: "stored", stored: 8 });
		// Inspect this batch's own rows: transaction IDs consumed by other clients are irrelevant.
		const inserted = await pool.query<{ writers: number }>(
			`SELECT count(DISTINCT xmin::text)::int AS writers FROM "${schema}".entries WHERE session_id = $1`,
			[session],
		);
		expect(inserted.rows[0]?.writers).toBe(1);

		// Prefix refusal stores batches before the failing batch and advances sessions to match.
		const keepId = await storage.mintId<EntryId>();
		const afterId = await storage.mintId<EntryId>();
		const partial = await storage.commit(
			[[message(keepId)], [{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }], [message(afterId)]],
			() => {},
			context,
		);
		expect(partial.kind).toBe("refused");
		expect(partial.stored).toBe(1);
		expect((await storage.entry(keepId, context))?.entry.id).toBe(keepId);
		expect(await storage.entry(afterId, context)).toBeUndefined();

		// Direct commit_batch still raises matching SQLSTATEs.
		await expect(
			pool.query(
				`SELECT "${schema}".commit_batch($1, (SELECT owner FROM "${schema}".sessions WHERE session_id = $1), 11, 100, $2::json)`,
				[
					session,
					JSON.stringify({
						claims: [{ id: 1, type: "conversation" }],
						conversations: [],
						entries: [],
						tasks: [],
						submissions: [],
						documents: [],
					}),
				],
			),
		).rejects.toMatchObject({ code: "DU003" });
	});

	it("preserves lone UTF-16 surrogates, NUL escapes, and pipe-containing document kinds through commit_batch_locked", async () => {
		const storage = await openStorage();
		await createRoot(storage);
		const entryId = await storage.mintId<EntryId>();
		const payload = "a\ud800b\u0000c";
		await commitWrites(
			storage,
			[
				{
					type: "entry",
					value: { id: entryId, conversationId: ROOT_CONVERSATION_ID, kind: "message", text: payload } as never,
				},
			],
			context,
		);
		expect(((await storage.entry(entryId, context))?.entry as { text?: string }).text).toBe(payload);

		const docA = await storage.mintId<DocumentId>();
		const docB = await storage.mintId<DocumentId>();
		await commitWrites(
			storage,
			[
				{
					type: "document.create",
					record: {
						id: docA,
						kind: "a|session|0|0",
						key: "x",
						scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID },
						history: "latest",
						fork: "current",
					},
					content: { kind: "base", version: 1, value: { n: 1 } },
				},
				{
					type: "document.create",
					record: {
						id: docB,
						kind: "a",
						key: "session|0|0|x",
						scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID },
						history: "latest",
						fork: "current",
					},
					content: { kind: "base", version: 1, value: { n: 2 } },
				},
			],
			context,
		);
		expect((await storage.document(docA, "current", context))?.value).toEqual({ n: 1 });
		expect((await storage.document(docB, "current", context))?.value).toEqual({ n: 2 });
	});

	it("caches findDocument misses and invalidates them when a document is created in that scope", async () => {
		let docSelects = 0;
		const counting: PostgresPool = {
			query: (text, values) => {
				if (text.includes(`FROM "${schema}".documents`) && text.includes("key_value = $6")) docSelects++;
				return pool.query(text, values);
			},
			connect: () => pool.connect(),
		};
		const storage = await PostgresStorage.open(counting, { session: randomUUID(), schema, migrate: false });
		openStorages.add(storage);
		await createRoot(storage);
		const address = {
			kind: "notes",
			key: "missing",
			scope: { kind: "conversation" as const, conversationId: ROOT_CONVERSATION_ID },
		};
		expect(await storage.findDocument(address, "current", context)).toBeUndefined();
		expect(await storage.findDocument(address, "current", context)).toBeUndefined();
		expect(docSelects).toBe(1);

		const id = await storage.mintId<DocumentId>();
		await commitWrites(
			storage,
			[
				{
					type: "document.create",
					record: {
						id,
						kind: "notes",
						key: "missing",
						scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID },
						history: "latest",
						fork: "current",
					},
					content: { kind: "base", version: 1, value: { ok: true } },
				},
			],
			context,
		);
		expect((await storage.findDocument(address, "current", context))?.id).toBe(id);
		expect(docSelects).toBe(2);
	});

	it("serves readEntriesAscending from cached entryWindow and skips 257-entry preload for cold limit=1 scans", async () => {
		let entryQueries = 0;
		let decodedEntries = 0;
		const counting: PostgresPool = {
			query: (text, values) => {
				if (text.includes(`FROM "${schema}".entries`)) entryQueries++;
				return pool.query(text, values);
			},
			connect: () => pool.connect(),
		};
		const countingCodec: PostgresValueCodec = {
			encode: testCodec.encode,
			async decode(address, json) {
				if (address.table === "entries") decodedEntries++;
				return testCodec.decode(address, json);
			},
		};
		const session = randomUUID();
		const writer = await openStorage(session, countingCodec);
		await createRoot(writer);
		const ids: EntryId[] = [];
		for (let i = 0; i < 40; i++) ids.push(await writer.mintId<EntryId>());
		await commitWrites(writer, ids.map(message), context);
		await writer.close(context);

		const reader = await PostgresStorage.open(counting, {
			session,
			schema,
			migrate: false,
			codec: countingCodec,
		});
		openStorages.add(reader);
		entryQueries = 0;
		decodedEntries = 0;
		const latest = await reader.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 1, undefined, context);
		expect(latest.items.map((e) => e.id)).toEqual([ids.at(-1)!]);
		expect(decodedEntries).toBeLessThanOrEqual(2);
		expect(entryQueries).toBe(1);

		// Repeat limit=1 hits the seeded window.
		expect(
			(await reader.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 1, undefined, context)).items.map(
				(e) => e.id,
			),
		).toEqual([ids.at(-1)!]);
		expect(entryQueries).toBe(1);

		// Load whole window, then ascending scans run from cache with zero DB queries.
		await reader.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 50, undefined, context);
		entryQueries = 0;
		const asc = await reader.scanEntries(
			{ conversationId: ROOT_CONVERSATION_ID, order: "ascending" },
			10,
			undefined,
			context,
		);
		expect(asc.items.map((e) => e.id)).toEqual(ids.slice(0, 10));
		expect(entryQueries).toBe(0);
	});

	it("runs codec encode and decode concurrently with a bound of 16", async () => {
		let encodeInFlight = 0;
		let encodePeak = 0;
		let decodeInFlight = 0;
		let decodePeak = 0;
		const concurrentCodec: PostgresValueCodec = {
			async encode(address, json) {
				encodeInFlight++;
				encodePeak = Math.max(encodePeak, encodeInFlight);
				await new Promise((resolve) => setTimeout(resolve, 5));
				encodeInFlight--;
				return testCodec.encode(address, json);
			},
			async decode(address, json) {
				decodeInFlight++;
				decodePeak = Math.max(decodePeak, decodeInFlight);
				await new Promise((resolve) => setTimeout(resolve, 5));
				decodeInFlight--;
				return testCodec.decode(address, json);
			},
		};
		const session = randomUUID();
		const writer = await openStorage(session, concurrentCodec);
		await createRoot(writer);
		const ids: EntryId[] = [];
		for (let i = 0; i < 24; i++) ids.push(await writer.mintId<EntryId>());
		await commitWrites(writer, ids.map(message), context);
		expect(encodePeak).toBeGreaterThan(1);
		expect(encodePeak).toBeLessThanOrEqual(16);
		await writer.close(context);

		const reader = await openStorage(session, concurrentCodec);
		const scanned = await reader.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 24, undefined, context);
		expect(scanned.items.map((e) => e.id)).toEqual([...ids].reverse());
		expect(decodePeak).toBeGreaterThan(1);
		expect(decodePeak).toBeLessThanOrEqual(16);
	});

	it("invalidates only the affected scope when retiring a document known via findDocument", async () => {
		const session = randomUUID();
		const writer = await openStorage(session);
		await createRoot(writer);
		const otherConv = await writer.mintId<ConversationId>();
		const docA = await writer.mintId<DocumentId>();
		const docB = await writer.mintId<DocumentId>();
		await commitWrites(
			writer,
			[
				{ type: "conversation", value: { id: otherConv } },
				{
					type: "document.create",
					record: {
						id: docA,
						kind: "scoped",
						key: "a",
						scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID },
						history: "latest",
						fork: "current",
					},
					content: { kind: "base", version: 1, value: { n: 1 } },
				},
				{
					type: "document.create",
					record: {
						id: docB,
						kind: "scoped",
						key: "b",
						scope: { kind: "conversation", conversationId: otherConv },
						history: "latest",
						fork: "current",
					},
					content: { kind: "base", version: 1, value: { n: 2 } },
				},
			],
			context,
		);
		await writer.close(context);

		let docSelects = 0;
		const counting: PostgresPool = {
			query: (text, values) => {
				if (text.includes(`FROM "${schema}".documents`)) docSelects++;
				return pool.query(text, values);
			},
			connect: () => pool.connect(),
		};
		const reader = await PostgresStorage.open(counting, { session, schema, migrate: false });
		openStorages.add(reader);
		const addrA = {
			kind: "scoped",
			key: "a",
			scope: { kind: "conversation" as const, conversationId: ROOT_CONVERSATION_ID },
		};
		const addrB = {
			kind: "scoped",
			key: "b",
			scope: { kind: "conversation" as const, conversationId: otherConv },
		};
		expect((await reader.findDocument(addrA, "current", context))?.id).toBe(docA);
		expect((await reader.findDocument(addrB, "current", context))?.id).toBe(docB);
		await commitWrites(reader, [{ type: "document.retire", id: docA }], context);
		docSelects = 0;
		expect((await reader.findDocument(addrB, "current", context))?.id).toBe(docB);
		expect(docSelects).toBe(0);
		expect(await reader.findDocument(addrA, "current", context)).toBeUndefined();
		expect(docSelects).toBe(1);
	});

	it("supports opt-in preparedStatements across distinct schemas on one pool", async () => {
		const otherSchema = `pi_durable_test_${randomUUID().replaceAll("-", "")}`;
		try {
			await applyPostgresMigrations(pool, otherSchema);
			const s1 = await PostgresStorage.open(pool, {
				session: randomUUID(),
				schema,
				migrate: false,
				preparedStatements: true,
			});
			const s2 = await PostgresStorage.open(pool, {
				session: randomUUID(),
				schema: otherSchema,
				migrate: false,
				preparedStatements: true,
			});
			openStorages.add(s1);
			openStorages.add(s2);
			await createRoot(s1);
			await createRoot(s2);
			const e1 = await s1.mintId<EntryId>();
			const e2 = await s2.mintId<EntryId>();
			await commitWrites(s1, [message(e1)], context);
			await commitWrites(s2, [message(e2)], context);
			expect((await s1.entry(e1, context))?.entry.id).toBe(e1);
			expect((await s2.entry(e2, context))?.entry.id).toBe(e2);
			expect(
				(await s1.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 10, undefined, context)).items,
			).toHaveLength(1);
			expect(
				(await s2.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 10, undefined, context)).items,
			).toHaveLength(1);
		} finally {
			await pool.query(`DROP SCHEMA IF EXISTS "${otherSchema}" CASCADE`);
		}
	});

	it("does not mistake a bounded scan after eviction for the latest entries", async () => {
		const storage = await openStorage();
		await createRoot(storage);
		const ids = [await storage.mintId<EntryId>(), await storage.mintId<EntryId>(), await storage.mintId<EntryId>()];
		await commitWrites(storage, ids.map(message), context);
		const root = { conversationId: ROOT_CONVERSATION_ID };
		await storage.scanEntries(root, 10, undefined, context);

		// Evict the entry records, but leave the root's window of IDs in the cache.
		const other = await storage.mintId<ConversationId>();
		const writes: StorageWrite[] = [{ type: "conversation", value: { id: other } }];
		for (let i = 0; i < 4096; i++) {
			writes.push({
				type: "entry",
				value: { id: await storage.mintId<EntryId>(), conversationId: other, kind: "message" },
			});
		}
		await commitWrites(storage, writes, context);
		const latest = async () => (await storage.scanEntries(root, 1, undefined, context)).items[0]?.id;
		expect(await latest()).toBe(ids[2]);
		await storage.scanEntries({ ...root, maxEntryId: ids[0] }, 10, undefined, context);
		expect(await latest()).toBe(ids[2]);
		const asc = await storage.scanEntries({ ...root, order: "ascending" }, 10, undefined, context);
		expect(asc.items.map((entry) => entry.id)).toEqual(ids);
	});

	it("does not prepend an overlapping page twice", async () => {
		const storage = await openStorage();
		await createRoot(storage);
		const ids = [await storage.mintId<EntryId>(), await storage.mintId<EntryId>(), await storage.mintId<EntryId>()];
		await commitWrites(storage, ids.map(message), context);
		const scan = (limit: number) =>
			storage.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, limit, undefined, context);
		await scan(1);
		await Promise.all([scan(3), scan(3)]);
		expect((await scan(10)).items.map((entry) => entry.id)).toEqual([...ids].reverse());
	});

	it("uses one prepared query per descending range on a single connection", async () => {
		const single = new pg.Pool({ connectionString: url, max: 1 });
		try {
			const storage = await PostgresStorage.open(single, {
				session: randomUUID(),
				schema,
				migrate: false,
				preparedStatements: true,
			});
			await createRoot(storage);
			const ids = [
				await storage.mintId<EntryId>(),
				await storage.mintId<EntryId>(),
				await storage.mintId<EntryId>(),
			];
			await commitWrites(storage, ids.map(message), context);
			const root = { conversationId: ROOT_CONVERSATION_ID };
			await storage.scanEntries({ ...root, maxEntryId: ids[0] }, 1, undefined, context);
			await storage.scanEntries(root, 1, undefined, context);
			const page = await storage.scanEntries(root, 10, undefined, context);
			expect(page.items.map((entry) => entry.id)).toEqual([...ids].reverse());
			await storage.close(context);
		} finally {
			await single.end();
		}
	});

	it("bounds caches and safely falls back when entries referenced by entryWindows or headMarkers are evicted", async () => {
		const storage = await openStorage();
		await createRoot(storage);
		const headId = await storage.mintId<EntryId>();
		await commitWrites(
			storage,
			[{ type: "entry", value: { id: headId, conversationId: ROOT_CONVERSATION_ID, kind: "head", head: headId } }],
			context,
		);
		expect((await storage.findLatestHeadMarker(ROOT_CONVERSATION_ID, undefined, context))?.id).toBe(headId);
		expect(
			(await storage.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 10, undefined, context)).items,
		).toHaveLength(1);

		const extraWrites: StorageWrite[] = [];
		for (let i = 0; i < 4200; i++) {
			extraWrites.push({
				type: "entry",
				value: { id: await storage.mintId<EntryId>(), conversationId: ROOT_CONVERSATION_ID, kind: "message" },
			});
		}
		// Commit in chunks to exercise LRU eviction of older entries without losing read correctness.
		for (let offset = 0; offset < extraWrites.length; offset += 500) {
			await commitWrites(storage, extraWrites.slice(offset, offset + 500), context);
		}
		// Load every entry individually to push headId out of the 4096-entry LRU cache.
		for (let i = 0; i < extraWrites.length; i++) {
			const write = extraWrites[i] as Extract<StorageWrite, { type: "entry" }>;
			await storage.entry(write.value.id, context);
		}
		expect((await storage.findLatestHeadMarker(ROOT_CONVERSATION_ID, undefined, context))?.id).toBe(headId);
		const asc = await storage.scanEntries(
			{ conversationId: ROOT_CONVERSATION_ID, order: "ascending" },
			5,
			undefined,
			context,
		);
		expect(asc.items[0]?.id).toBe(headId);
		const desc = await storage.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 5, undefined, context);
		expect(desc.items).toHaveLength(5);
	});
});
