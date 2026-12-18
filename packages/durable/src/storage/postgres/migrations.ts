import { inTransaction, type PostgresPool, type PostgresQueryable } from "./database.ts";

export type PostgresMigration = {
	readonly version: number;
	/** Statements with `{schema}` standing for the quoted schema name. */
	readonly statements: readonly string[];
};

// Every table is keyed by session_id first, so one schema holds any number of independent Sessions.
// Records are `json`, not `jsonb`: `json` keeps the exact text, including key order and `\u0000` escapes that `jsonb`
// rejects.
const INITIAL_SCHEMA: readonly string[] = [
	`CREATE TABLE {schema}.sessions (
		session_id TEXT PRIMARY KEY,
		next_id BIGINT NOT NULL,
		next_seq BIGINT NOT NULL,
		owner TEXT NOT NULL
	)`,
	`CREATE TABLE {schema}.record_ids (
		session_id TEXT NOT NULL,
		id BIGINT NOT NULL,
		record_type TEXT NOT NULL CHECK (record_type IN ('conversation', 'entry', 'task', 'submission', 'document')),
		PRIMARY KEY (session_id, id)
	)`,
	`CREATE TABLE {schema}.conversations (
		session_id TEXT NOT NULL,
		id BIGINT NOT NULL,
		owner_conversation_id BIGINT,
		owner_task_id BIGINT,
		record JSON NOT NULL,
		PRIMARY KEY (session_id, id)
	)`,
	"CREATE INDEX conversations_by_owner_conversation ON {schema}.conversations (session_id, owner_conversation_id, id)",
	"CREATE INDEX conversations_by_owner_task ON {schema}.conversations (session_id, owner_task_id, id)",
	`CREATE TABLE {schema}.entries (
		session_id TEXT NOT NULL,
		id BIGINT NOT NULL,
		conversation_id BIGINT NOT NULL,
		head BIGINT,
		commit_seq BIGINT NOT NULL,
		record JSON NOT NULL,
		PRIMARY KEY (session_id, id)
	)`,
	"CREATE INDEX entries_by_conversation ON {schema}.entries (session_id, conversation_id, id DESC)",
	`CREATE INDEX entry_heads_by_conversation ON {schema}.entries (session_id, conversation_id, id DESC)
		WHERE head IS NOT NULL`,
	`CREATE TABLE {schema}.tasks (
		session_id TEXT NOT NULL,
		id BIGINT NOT NULL,
		conversation_id BIGINT NOT NULL,
		kind TEXT NOT NULL,
		status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'waiting', 'completing', 'terminal')),
		abort_requested BOOLEAN NOT NULL,
		background BOOLEAN NOT NULL,
		record JSON NOT NULL,
		PRIMARY KEY (session_id, id)
	)`,
	"CREATE INDEX tasks_by_status ON {schema}.tasks (session_id, status, id)",
	"CREATE INDEX tasks_by_conversation ON {schema}.tasks (session_id, conversation_id, id)",
	"CREATE INDEX tasks_by_kind ON {schema}.tasks (session_id, kind, id)",
	"CREATE INDEX tasks_by_abort_requested ON {schema}.tasks (session_id, abort_requested, id)",
	"CREATE INDEX tasks_by_background ON {schema}.tasks (session_id, background, id)",
	`CREATE TABLE {schema}.submissions (
		session_id TEXT NOT NULL,
		id BIGINT NOT NULL,
		conversation_id BIGINT NOT NULL,
		request_id TEXT,
		status TEXT NOT NULL CHECK (status IN ('queued', 'placed', 'done', 'unanswered')),
		record JSON NOT NULL,
		PRIMARY KEY (session_id, id)
	)`,
	"CREATE INDEX submissions_by_request ON {schema}.submissions (session_id, conversation_id, request_id)",
	"CREATE INDEX submissions_by_conversation ON {schema}.submissions (session_id, conversation_id, id)",
	"CREATE INDEX submissions_by_status ON {schema}.submissions (session_id, status, id)",
	`CREATE TABLE {schema}.documents (
		session_id TEXT NOT NULL,
		id BIGINT NOT NULL,
		kind TEXT NOT NULL,
		family SMALLINT NOT NULL CHECK (family IN (0, 1)),
		key_value TEXT NOT NULL,
		scope_kind TEXT NOT NULL CHECK (scope_kind IN ('session', 'conversation', 'task')),
		owner_id BIGINT NOT NULL,
		created_at BIGINT NOT NULL,
		retired_at BIGINT,
		record JSON NOT NULL,
		PRIMARY KEY (session_id, id)
	)`,
	`CREATE INDEX documents_by_address ON {schema}.documents
		(session_id, kind, scope_kind, owner_id, family, key_value, created_at DESC, retired_at)`,
	"CREATE INDEX documents_by_scope ON {schema}.documents (session_id, scope_kind, owner_id, id)",
	"CREATE INDEX documents_by_scope_kind ON {schema}.documents (session_id, scope_kind, owner_id, kind, id)",
	`CREATE TABLE {schema}.document_revisions (
		session_id TEXT NOT NULL,
		document_id BIGINT NOT NULL,
		seq BIGINT NOT NULL,
		kind TEXT NOT NULL CHECK (kind IN ('base', 'delta')),
		version INTEGER NOT NULL,
		content JSON NOT NULL,
		PRIMARY KEY (session_id, document_id, seq)
	)`,
	"CREATE INDEX document_revisions_by_kind ON {schema}.document_revisions (session_id, document_id, kind, seq DESC)",
];

const COMMIT_FUNCTION_MARKER = "pi-durable-commit-opt:v1";

// Runs one batch after the caller has locked the session row and checked ownership. Validates DU003 to DU009 before
// any write and returns refusal details through OUT parameters, so `commit_batches` keeps prior batches without
// opening a subtransaction per batch.
//
// Records and content travel inside the batch as JSON text and are cast to `json` on insert. Postgres accepts a
// lone UTF-16 surrogate escape when it stores `json` but rejects it in any function that decodes string values,
// such as `json_to_recordset` and `->>`; `json_each` slices top-level arrays without decoding nested strings, and
// the current-only test matches the stored record's text.
const COMMIT_BATCH_LOCKED_FUNCTION = `CREATE OR REPLACE FUNCTION {schema}.commit_batch_locked(
	p_session TEXT, p_seq BIGINT, p_batch JSON,
	OUT p_code TEXT, OUT p_message TEXT
) LANGUAGE plpgsql AS $fn$
-- ${COMMIT_FUNCTION_MARKER}
DECLARE
	v_field RECORD;
	v_claims JSON;
	v_conversations JSON;
	v_entries JSON;
	v_tasks JSON;
	v_submissions JSON;
	v_documents JSON;
	v_has_claims BOOLEAN;
	v_has_conversations BOOLEAN;
	v_has_entries BOOLEAN;
	v_has_tasks BOOLEAN;
	v_has_submissions BOOLEAN;
	v_has_documents BOOLEAN;
	v_has_doc_create BOOLEAN := FALSE;
	v_has_doc_retire_existing BOOLEAN := FALSE;
	v_has_doc_clear BOOLEAN := FALSE;
	v_has_doc_content BOOLEAN := FALSE;
	v_id BIGINT;
	v_type TEXT;
	v_exists BOOLEAN;
	v_version INTEGER;
	v_key TEXT;
	v_live JSONB := '{}'::jsonb;
	v_count INTEGER;
	doc RECORD;
	stored RECORD;
	live RECORD;
BEGIN
	FOR v_field IN SELECT key, value FROM json_each(p_batch) LOOP
		CASE v_field.key
			WHEN 'claims' THEN v_claims := v_field.value;
			WHEN 'conversations' THEN v_conversations := v_field.value;
			WHEN 'entries' THEN v_entries := v_field.value;
			WHEN 'tasks' THEN v_tasks := v_field.value;
			WHEN 'submissions' THEN v_submissions := v_field.value;
			WHEN 'documents' THEN v_documents := v_field.value;
			ELSE NULL;
		END CASE;
	END LOOP;

	v_has_claims := v_claims IS NOT NULL AND CASE WHEN v_claims::text IN ('[]', 'null') THEN FALSE ELSE json_array_length(v_claims) > 0 END;
	v_has_conversations := v_conversations IS NOT NULL AND CASE WHEN v_conversations::text IN ('[]', 'null') THEN FALSE ELSE json_array_length(v_conversations) > 0 END;
	v_has_entries := v_entries IS NOT NULL AND CASE WHEN v_entries::text IN ('[]', 'null') THEN FALSE ELSE json_array_length(v_entries) > 0 END;
	v_has_tasks := v_tasks IS NOT NULL AND CASE WHEN v_tasks::text IN ('[]', 'null') THEN FALSE ELSE json_array_length(v_tasks) > 0 END;
	v_has_submissions := v_submissions IS NOT NULL AND CASE WHEN v_submissions::text IN ('[]', 'null') THEN FALSE ELSE json_array_length(v_submissions) > 0 END;
	v_has_documents := v_documents IS NOT NULL AND CASE WHEN v_documents::text IN ('[]', 'null') THEN FALSE ELSE json_array_length(v_documents) > 0 END;

	IF v_has_claims THEN
		SELECT c.id, r.record_type INTO v_id, v_type
			FROM json_to_recordset(v_claims) AS c(id BIGINT, type TEXT)
			JOIN {schema}.record_ids r ON r.session_id = p_session AND r.id = c.id
			WHERE c.type IN ('conversation', 'entry', 'document') OR r.record_type <> c.type
			LIMIT 1;
		IF FOUND THEN
			p_code := 'DU003';
			p_message := format('ID %s already belongs to %s', v_id, v_type);
			RETURN;
		END IF;
	END IF;

	IF v_has_documents THEN
		FOR doc IN SELECT * FROM json_to_recordset(v_documents) AS x(
			id BIGINT, is_create BOOLEAN, retire BOOLEAN, kind TEXT, family SMALLINT, key_value TEXT,
			scope_kind TEXT, owner_id BIGINT, content_kind TEXT, version INTEGER)
		LOOP
			SELECT x.retired_at, x.kind, x.family, x.key_value, x.scope_kind, x.owner_id
				INTO stored FROM {schema}.documents x WHERE x.session_id = p_session AND x.id = doc.id;
			v_exists := FOUND;
			IF NOT doc.is_create AND NOT v_exists THEN
				p_code := 'DU004';
				p_message := format('Unknown document: %s', doc.id);
				RETURN;
			END IF;
			IF doc.is_create AND v_exists THEN
				p_code := 'DU005';
				p_message := format('Document %s already exists', doc.id);
				RETURN;
			END IF;
			IF v_exists AND stored.retired_at IS NOT NULL THEN
				p_code := 'DU006';
				p_message := format('Document %s is retired', doc.id);
				RETURN;
			END IF;
			IF doc.content_kind = 'delta' THEN
				SELECT r.version INTO v_version FROM {schema}.document_revisions r
					WHERE r.session_id = p_session AND r.document_id = doc.id ORDER BY r.seq DESC LIMIT 1;
				IF NOT FOUND THEN
					p_code := 'DU007';
					p_message := format('Document %s delta has no base', doc.id);
					RETURN;
				END IF;
				IF v_version <> doc.version THEN
					p_code := 'DU008';
					p_message := format('Document %s version transition requires a base', doc.id);
					RETURN;
				END IF;
			END IF;
			IF doc.is_create OR doc.retire THEN
				IF doc.is_create THEN
					v_key := json_build_array(doc.kind, doc.scope_kind, doc.owner_id, doc.family, doc.key_value)::text;
				ELSE
					v_key := json_build_array(stored.kind, stored.scope_kind, stored.owner_id, stored.family, stored.key_value)::text;
				END IF;
				IF NOT v_live ? v_key THEN
					IF doc.is_create THEN
						SELECT count(*) INTO v_count FROM {schema}.documents x WHERE x.session_id = p_session
							AND x.kind = doc.kind AND x.scope_kind = doc.scope_kind AND x.owner_id = doc.owner_id
							AND x.family = doc.family AND x.key_value = doc.key_value AND x.retired_at IS NULL;
					ELSE
						SELECT count(*) INTO v_count FROM {schema}.documents x WHERE x.session_id = p_session
							AND x.kind = stored.kind AND x.scope_kind = stored.scope_kind AND x.owner_id = stored.owner_id
							AND x.family = stored.family AND x.key_value = stored.key_value AND x.retired_at IS NULL;
					END IF;
					v_count := LEAST(v_count, 1);
				ELSE
					v_count := (v_live->>v_key)::integer;
				END IF;
				IF doc.retire AND v_exists THEN v_count := v_count - 1; END IF;
				IF doc.is_create AND NOT doc.retire THEN v_count := v_count + 1; END IF;
				v_live := v_live || jsonb_build_object(v_key, v_count);
			END IF;
			IF doc.is_create THEN v_has_doc_create := TRUE; END IF;
			IF doc.retire AND NOT doc.is_create THEN v_has_doc_retire_existing := TRUE; END IF;
			IF NOT doc.is_create AND (doc.retire OR doc.content_kind = 'base') THEN v_has_doc_clear := TRUE; END IF;
			IF doc.content_kind IS NOT NULL THEN v_has_doc_content := TRUE; END IF;
		END LOOP;
		FOR live IN SELECT value FROM jsonb_each_text(v_live) LOOP
			IF live.value::integer > 1 THEN
				p_code := 'DU009';
				p_message := 'Document address already has a current incarnation';
				RETURN;
			END IF;
		END LOOP;
	END IF;

	IF v_has_claims THEN
		INSERT INTO {schema}.record_ids (session_id, id, record_type)
			SELECT p_session, c.id, c.type FROM json_to_recordset(v_claims) AS c(id BIGINT, type TEXT)
			ON CONFLICT (session_id, id) DO NOTHING;
	END IF;
	IF v_has_conversations THEN
		INSERT INTO {schema}.conversations (session_id, id, owner_conversation_id, owner_task_id, record)
			SELECT p_session, x.id, x.owner_conversation_id, x.owner_task_id, x.record::json
			FROM json_to_recordset(v_conversations)
				AS x(id BIGINT, owner_conversation_id BIGINT, owner_task_id BIGINT, record TEXT);
	END IF;
	IF v_has_entries THEN
		INSERT INTO {schema}.entries (session_id, id, conversation_id, head, commit_seq, record)
			SELECT p_session, x.id, x.conversation_id, x.head, p_seq, x.record::json
			FROM json_to_recordset(v_entries) AS x(id BIGINT, conversation_id BIGINT, head BIGINT, record TEXT);
	END IF;
	IF v_has_tasks THEN
		INSERT INTO {schema}.tasks (session_id, id, conversation_id, kind, status, abort_requested, background, record)
			SELECT p_session, x.id, x.conversation_id, x.kind, x.status, x.abort_requested, x.background, x.record::json
			FROM json_to_recordset(v_tasks) AS x(id BIGINT, conversation_id BIGINT, kind TEXT, status TEXT,
				abort_requested BOOLEAN, background BOOLEAN, record TEXT)
			ON CONFLICT (session_id, id) DO UPDATE SET conversation_id = excluded.conversation_id, kind = excluded.kind,
				status = excluded.status, abort_requested = excluded.abort_requested, background = excluded.background,
				record = excluded.record
			WHERE {schema}.tasks.conversation_id IS DISTINCT FROM excluded.conversation_id
				OR {schema}.tasks.kind IS DISTINCT FROM excluded.kind
				OR {schema}.tasks.status IS DISTINCT FROM excluded.status
				OR {schema}.tasks.abort_requested IS DISTINCT FROM excluded.abort_requested
				OR {schema}.tasks.background IS DISTINCT FROM excluded.background
				OR {schema}.tasks.record::text IS DISTINCT FROM excluded.record::text;
	END IF;
	IF v_has_submissions THEN
		INSERT INTO {schema}.submissions (session_id, id, conversation_id, request_id, status, record)
			SELECT p_session, x.id, x.conversation_id, x.request_id, x.status, x.record::json
			FROM json_to_recordset(v_submissions)
				AS x(id BIGINT, conversation_id BIGINT, request_id TEXT, status TEXT, record TEXT)
			ON CONFLICT (session_id, id) DO UPDATE SET conversation_id = excluded.conversation_id,
				request_id = excluded.request_id, status = excluded.status, record = excluded.record
			WHERE {schema}.submissions.conversation_id IS DISTINCT FROM excluded.conversation_id
				OR {schema}.submissions.request_id IS DISTINCT FROM excluded.request_id
				OR {schema}.submissions.status IS DISTINCT FROM excluded.status
				OR {schema}.submissions.record::text IS DISTINCT FROM excluded.record::text;
	END IF;

	-- A retired record gains retiredAt by appending to its text, which keeps the rest of the record verbatim.
	IF v_has_doc_retire_existing THEN
		UPDATE {schema}.documents x SET retired_at = p_seq,
			record = (left(x.record::text, length(x.record::text) - 1) || ',"retiredAt":' || p_seq || '}')::json
			FROM json_to_recordset(v_documents) AS d(id BIGINT, is_create BOOLEAN, retire BOOLEAN)
			WHERE x.session_id = p_session AND x.id = d.id AND d.retire AND NOT d.is_create;
	END IF;
	IF v_has_doc_create THEN
		INSERT INTO {schema}.documents
			(session_id, id, kind, family, key_value, scope_kind, owner_id, created_at, retired_at, record)
			SELECT p_session, d.id, d.kind, d.family, d.key_value, d.scope_kind, d.owner_id, p_seq,
				CASE WHEN d.retire THEN p_seq END, d.record::json
			FROM json_to_recordset(v_documents) AS d(id BIGINT, is_create BOOLEAN, retire BOOLEAN, kind TEXT,
				family SMALLINT, key_value TEXT, scope_kind TEXT, owner_id BIGINT, record TEXT)
			WHERE d.is_create;
	END IF;
	-- A current-only document keeps no history: a base replaces its revisions, and a retirement clears them. The
	-- record is matched as text; its only object values are the adapter's own, so the pair cannot appear elsewhere.
	IF v_has_doc_clear THEN
		DELETE FROM {schema}.document_revisions r
			USING json_to_recordset(v_documents) AS d(id BIGINT, retire BOOLEAN, content_kind TEXT)
			JOIN {schema}.documents x ON x.session_id = p_session AND x.id = d.id
			WHERE r.session_id = p_session AND r.document_id = d.id
				AND (x.scope_kind <> 'conversation' OR x.record::text LIKE '%"history":"latest"%')
				AND (d.retire OR d.content_kind = 'base');
	END IF;
	IF v_has_doc_content THEN
		INSERT INTO {schema}.document_revisions (session_id, document_id, seq, kind, version, content)
			SELECT p_session, d.id, p_seq, d.content_kind, d.version, d.content::json
			FROM json_to_recordset(v_documents)
				AS d(id BIGINT, retire BOOLEAN, content_kind TEXT, version INTEGER, content TEXT)
			JOIN {schema}.documents x ON x.session_id = p_session AND x.id = d.id
			WHERE d.content_kind IS NOT NULL
				AND NOT (d.retire AND (x.scope_kind <> 'conversation' OR x.record::text LIKE '%"history":"latest"%'));
	END IF;
END
$fn$`;

// One commit is one call. The function locks the session row, checks that the caller still owns the session at
// the sequence it expects, delegates validation and writes to `commit_batch_locked`, raises on any refusal, and
// advances the session.
const COMMIT_FUNCTION = `CREATE OR REPLACE FUNCTION {schema}.commit_batch(
	p_session TEXT, p_owner TEXT, p_seq BIGINT, p_next_id BIGINT, p_batch JSON
) RETURNS BIGINT LANGUAGE plpgsql AS $fn$
-- ${COMMIT_FUNCTION_MARKER}
DECLARE
	v_owner TEXT;
	v_seq BIGINT;
	v_code TEXT;
	v_message TEXT;
BEGIN
	SELECT owner, next_seq INTO v_owner, v_seq FROM {schema}.sessions WHERE session_id = p_session FOR UPDATE;
	IF NOT FOUND THEN
		RAISE EXCEPTION 'Durable Postgres session metadata is missing' USING ERRCODE = 'DU001';
	END IF;
	IF v_owner <> p_owner OR v_seq <> p_seq THEN
		RAISE EXCEPTION 'Durable Postgres session % was opened by another process', p_session USING ERRCODE = 'DU002';
	END IF;

	SELECT b.p_code, b.p_message INTO v_code, v_message
		FROM {schema}.commit_batch_locked(p_session, p_seq, p_batch) AS b;
	IF v_code IS NOT NULL THEN
		RAISE EXCEPTION '%', v_message USING ERRCODE = v_code;
	END IF;

	UPDATE {schema}.sessions SET next_id = GREATEST(next_id, p_next_id), next_seq = p_seq + 1
		WHERE session_id = p_session;
	RETURN p_seq;
END
$fn$`;

/**
 * Stores a group of batches in one call. The session row is locked and its owner checked once; then
 * `commit_batch_locked` validates DU003 to DU009 before writing each batch, so a refusal keeps the batches before
 * it and ends the call without a subtransaction, while any unexpected error raises and rolls back everything. The
 * session row is updated once at the end when at least one batch was stored.
 */
const COMMIT_BATCHES_FUNCTION = `CREATE OR REPLACE FUNCTION {schema}.commit_batches(
	p_session TEXT, p_owner TEXT, p_seq BIGINT, p_next_id BIGINT, p_batches JSON
) RETURNS JSON LANGUAGE plpgsql AS $fn$
-- ${COMMIT_FUNCTION_MARKER}
DECLARE
	v_owner TEXT;
	v_seq BIGINT;
	v_batch JSON;
	v_stored INTEGER := 0;
	v_code TEXT;
	v_message TEXT;
BEGIN
	SELECT owner, next_seq INTO v_owner, v_seq FROM {schema}.sessions WHERE session_id = p_session FOR UPDATE;
	IF NOT FOUND THEN
		RAISE EXCEPTION 'Durable Postgres session metadata is missing' USING ERRCODE = 'DU001';
	END IF;
	IF v_owner <> p_owner OR v_seq <> p_seq THEN
		RAISE EXCEPTION 'Durable Postgres session % was opened by another process', p_session USING ERRCODE = 'DU002';
	END IF;
	FOR v_batch IN SELECT value FROM json_array_elements(p_batches) LOOP
		SELECT b.p_code, b.p_message INTO v_code, v_message
			FROM {schema}.commit_batch_locked(p_session, p_seq + v_stored, v_batch) AS b;
		IF v_code IS NOT NULL THEN
			IF v_stored > 0 THEN
				UPDATE {schema}.sessions SET next_id = GREATEST(next_id, p_next_id), next_seq = p_seq + v_stored
					WHERE session_id = p_session;
			END IF;
			RETURN json_build_object('stored', v_stored, 'code', v_code, 'message', v_message);
		END IF;
		v_stored := v_stored + 1;
	END LOOP;
	IF v_stored > 0 THEN
		UPDATE {schema}.sessions SET next_id = GREATEST(next_id, p_next_id), next_seq = p_seq + v_stored
			WHERE session_id = p_session;
	END IF;
	RETURN json_build_object('stored', v_stored);
END
$fn$`;

const COMMIT_FUNCTIONS: readonly string[] = [COMMIT_BATCH_LOCKED_FUNCTION, COMMIT_FUNCTION, COMMIT_BATCHES_FUNCTION];

/** Immutable, ordered schema history. Append new migrations after the initial schema ships. */
export const POSTGRES_MIGRATIONS: readonly PostgresMigration[] = [
	{ version: 1, statements: INITIAL_SCHEMA },
	{ version: 2, statements: [COMMIT_BATCH_LOCKED_FUNCTION, COMMIT_FUNCTION] },
	// Version 3 adds the `sleeping` task status and the grouped commit function.
	{
		version: 3,
		statements: [
			"ALTER TABLE {schema}.tasks DROP CONSTRAINT tasks_status_check",
			`ALTER TABLE {schema}.tasks ADD CONSTRAINT tasks_status_check
				CHECK (status IN ('pending', 'running', 'waiting', 'sleeping', 'completing', 'terminal'))`,
			...COMMIT_FUNCTIONS,
		],
	},
];

export const CURRENT_POSTGRES_SCHEMA_VERSION = POSTGRES_MIGRATIONS.at(-1)?.version ?? 0;

export const DEFAULT_POSTGRES_SCHEMA = "pi_durable";

/** Quote one identifier for interpolation into SQL text. */
export const quoteIdentifier = (name: string): string => `"${name.replaceAll('"', '""')}"`;

type SchemaRow = { readonly version: number };
type SchemaFastCheckRow = SchemaRow & { readonly has_opt: boolean };

const hasOptimizedCommitFunctionsSql = `EXISTS (
	SELECT 1 FROM pg_catalog.pg_proc p
	JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
	WHERE n.nspname = $1 AND p.proname = 'commit_batches'
		AND strpos(p.prosrc, $2) > 0
) AND EXISTS (
	SELECT 1 FROM pg_catalog.pg_proc p
	JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
	WHERE n.nspname = $1 AND p.proname = 'commit_batch_locked'
)`;

/**
 * Create the schema if needed and apply all pending migrations in one transaction. When the schema is already at
 * the current version, returns after a single lock-free read. Concurrent callers that need to migrate serialize
 * on a transaction-scoped advisory lock.
 */
export async function applyPostgresMigrations(
	pool: PostgresPool,
	schema: string = DEFAULT_POSTGRES_SCHEMA,
	migrations: readonly PostgresMigration[] = POSTGRES_MIGRATIONS,
): Promise<void> {
	for (let index = 0; index < migrations.length; index++) {
		if (migrations[index]?.version !== index + 1) {
			throw new Error("Durable Postgres migrations must have contiguous versions starting at 1");
		}
	}
	const quoted = quoteIdentifier(schema);
	const currentVersion = migrations.at(-1)?.version ?? 0;
	const refreshCommitFunctions = migrations === POSTGRES_MIGRATIONS;
	if (await isSchemaCurrent(pool, schema, quoted, currentVersion, refreshCommitFunctions)) return;
	await inTransaction(pool, "BEGIN", (client) => migrate(client, schema, quoted, migrations, refreshCommitFunctions));
}

async function isSchemaCurrent(
	pool: PostgresPool,
	schema: string,
	quoted: string,
	currentVersion: number,
	checkCommitFunctions: boolean,
): Promise<boolean> {
	try {
		if (checkCommitFunctions) {
			const row = (
				await pool.query<SchemaFastCheckRow>(
					`SELECT d.version, (${hasOptimizedCommitFunctionsSql}) AS has_opt
						FROM ${quoted}.durable_schema d WHERE d.singleton = 1`,
					[schema, COMMIT_FUNCTION_MARKER],
				)
			).rows[0];
			if (row === undefined) return false;
			if (row.version > currentVersion) {
				throw new Error(
					`Durable Postgres schema version ${row.version} is newer than supported version ${currentVersion}`,
				);
			}
			return row.version === currentVersion && row.has_opt;
		}
		const row = (await pool.query<SchemaRow>(`SELECT version FROM ${quoted}.durable_schema WHERE singleton = 1`))
			.rows[0];
		if (row === undefined) return false;
		if (row.version > currentVersion) {
			throw new Error(
				`Durable Postgres schema version ${row.version} is newer than supported version ${currentVersion}`,
			);
		}
		return row.version === currentVersion;
	} catch (error) {
		const code = (error as { readonly code?: unknown }).code;
		if (code === "42P01" || code === "3F000") return false;
		throw error;
	}
}

async function migrate(
	client: PostgresQueryable,
	schema: string,
	quoted: string,
	migrations: readonly PostgresMigration[],
	refreshCommitFunctions: boolean,
): Promise<void> {
	await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [`pi-durable:migrate:${schema}`]);
	await client.query(`CREATE SCHEMA IF NOT EXISTS ${quoted}`);
	await client.query(`CREATE TABLE IF NOT EXISTS ${quoted}.durable_schema (
		singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
		version INTEGER NOT NULL CHECK (version >= 0)
	)`);
	await client.query(
		`INSERT INTO ${quoted}.durable_schema (singleton, version) VALUES (1, 0) ON CONFLICT (singleton) DO NOTHING`,
	);
	const row = (await client.query<SchemaRow>(`SELECT version FROM ${quoted}.durable_schema WHERE singleton = 1`))
		.rows[0];
	if (row === undefined) throw new Error("Durable Postgres schema metadata is missing");
	const currentVersion = migrations.at(-1)?.version ?? 0;
	if (row.version > currentVersion) {
		throw new Error(
			`Durable Postgres schema version ${row.version} is newer than supported version ${currentVersion}`,
		);
	}
	let installedCommitFunctions = false;
	for (const migration of migrations) {
		if (migration.version <= row.version) continue;
		for (const statement of migration.statements) await client.query(statement.replaceAll("{schema}", quoted));
		await client.query(`UPDATE ${quoted}.durable_schema SET version = $1 WHERE singleton = 1`, [migration.version]);
		if (refreshCommitFunctions && migration.version === 3) installedCommitFunctions = true;
	}
	if (refreshCommitFunctions && !installedCommitFunctions && currentVersion >= 3) {
		const check = (
			await client.query<{ readonly has_opt: boolean }>(`SELECT (${hasOptimizedCommitFunctionsSql}) AS has_opt`, [
				schema,
				COMMIT_FUNCTION_MARKER,
			])
		).rows[0];
		if (!check?.has_opt) {
			for (const statement of COMMIT_FUNCTIONS) await client.query(statement.replaceAll("{schema}", quoted));
		}
	}
}
