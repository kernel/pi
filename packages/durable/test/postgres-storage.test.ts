import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { commitWrites, registerStorageConformance } from "@earendil-works/pi-durable/testing";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { StorageRequestError } from "../src/errors.ts";
import { idFromNumber } from "../src/ids.ts";
import type { PostgresPool } from "../src/storage/postgres/database.ts";
import {
	applyPostgresMigrations,
	CURRENT_POSTGRES_SCHEMA_VERSION,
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
		const read = gate.hold("json_agg");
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
});
