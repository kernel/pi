import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import {
	type JsonRpcRequest,
	LATEST_PROTOCOL_VERSION,
	MCP_SKILLS_EXTENSION,
	McpClient,
	McpError,
	SKILL_LIMITS,
	type Skill,
	type SkillResource,
	STATELESS_PROTOCOL_VERSION,
	skillCapabilitiesOf,
	validateSkillManifest,
	verifySkillContent,
} from "../src/index.ts";
import { createInMemoryTransportPair, type InMemoryTransport } from "../src/testing/index.ts";

interface TestServer {
	transport: InMemoryTransport;
	setHandler(method: string, handler: (request: JsonRpcRequest) => unknown | Promise<unknown>): void;
}

function digestOf(bytes: Uint8Array | string): string {
	const buf = typeof bytes === "string" ? new TextEncoder().encode(bytes) : bytes;
	return `sha256:${createHash("sha256").update(buf).digest("hex")}`;
}

async function createServer(): Promise<{ clientTransport: InMemoryTransport; server: TestServer }> {
	const pair = createInMemoryTransportPair();
	const handlers = new Map<string, (request: JsonRpcRequest) => unknown | Promise<unknown>>();
	pair.server.onMessage((message) => {
		if (!("id" in message) || !("method" in message)) return;
		const request = message as JsonRpcRequest;
		const handler = handlers.get(request.method);
		queueMicrotask(async () => {
			try {
				if (!handler) throw new McpError(-32601, `Method not found: ${request.method}`);
				await pair.server.send({ jsonrpc: "2.0", id: request.id, result: await handler(request) });
			} catch (error) {
				const mcpError = error instanceof McpError ? error : new McpError(-32603, String(error));
				await pair.server.send({
					jsonrpc: "2.0",
					id: request.id,
					error: { code: mcpError.code, message: mcpError.message, data: mcpError.data },
				});
			}
		});
	});
	await pair.server.start();
	return {
		clientTransport: pair.client,
		server: {
			transport: pair.server,
			setHandler(method, handler) {
				handlers.set(method, handler);
			},
		},
	};
}

const SKILL_MD = "---\nname: demo\ndescription: Demo skill\n---\n# Demo\n";
const REF_MD = "Reference notes.\n";

function sampleSkill(): Skill {
	return {
		uri: "skill://demo/SKILL.md",
		frontmatter: { name: "demo", description: "Demo skill", license: "MIT" },
		resources: [
			{
				uri: "skill://demo/SKILL.md",
				digest: digestOf(SKILL_MD),
				size: new TextEncoder().encode(SKILL_MD).byteLength,
			},
			{
				uri: "skill://demo/references/notes.md",
				digest: digestOf(REF_MD),
				size: new TextEncoder().encode(REF_MD).byteLength,
			},
		],
	};
}

describe("skillCapabilitiesOf", () => {
	it("requires both resources and the skills extension", () => {
		expect(skillCapabilitiesOf(undefined)).toBeUndefined();
		expect(skillCapabilitiesOf({ resources: {} })).toBeUndefined();
		expect(skillCapabilitiesOf({ extensions: { [MCP_SKILLS_EXTENSION]: {} } })).toBeUndefined();
		expect(
			skillCapabilitiesOf({
				resources: {},
				extensions: { [MCP_SKILLS_EXTENSION]: {} },
			}),
		).toEqual({ directoryRead: false });
		expect(
			skillCapabilitiesOf({
				resources: {},
				extensions: { [MCP_SKILLS_EXTENSION]: { directoryRead: true } },
			}),
		).toEqual({ directoryRead: true });
	});
});

describe("McpClient skills methods", () => {
	it("paginates skills/list, reads skills/get, and preserves cache hints on initialize connections", async () => {
		const { clientTransport, server } = await createServer();
		const first = sampleSkill();
		const second: Skill = {
			uri: "skill://generated/SKILL.md",
			frontmatter: { name: "generated", description: "Dynamic skill" },
			resources: "dynamic",
		};
		server.setHandler("initialize", () => ({
			protocolVersion: LATEST_PROTOCOL_VERSION,
			capabilities: { resources: {}, extensions: { [MCP_SKILLS_EXTENSION]: {} } },
			serverInfo: { name: "skills-server", version: "1.0.0" },
		}));
		server.setHandler("skills/list", (request) => {
			const cursor = (request.params as { cursor?: string } | undefined)?.cursor;
			return cursor === undefined
				? { skills: [first], nextCursor: "p2", ttlMs: 3_600_000, cacheScope: "public" }
				: { skills: [second], ttlMs: 3_600_000, cacheScope: "public" };
		});
		server.setHandler("skills/get", (request) => {
			const uri = (request.params as { uri?: string } | undefined)?.uri;
			if (uri !== first.uri) throw new McpError(-32602, `unknown skill: ${uri}`);
			return { skill: first, ttlMs: 60_000, cacheScope: "private" };
		});

		const client = new McpClient({ name: "test-client", version: "1.0.0" });
		await client.connect(clientTransport);
		try {
			expect(skillCapabilitiesOf(client.serverCapabilities)).toEqual({ directoryRead: false });
			const page1 = await client.listSkillsPage();
			expect(page1).toEqual({
				skills: [first],
				nextCursor: "p2",
				ttlMs: 3_600_000,
				cacheScope: "public",
			});
			expect(await client.listSkills()).toEqual([first, second]);
			expect(await client.getSkill(first.uri)).toEqual({
				skill: first,
				ttlMs: 60_000,
				cacheScope: "private",
			});
			await expect(client.getSkill("skill://missing/SKILL.md")).rejects.toMatchObject({ code: -32602 });
		} finally {
			await client.close();
		}
	});

	it("works on MCP 2026-07-28 stateless connections and paginates resources/directory/read", async () => {
		const { clientTransport, server } = await createServer();
		const skill = sampleSkill();
		server.setHandler("server/discover", () => ({
			supportedVersions: [STATELESS_PROTOCOL_VERSION],
			capabilities: {
				resources: {},
				extensions: { [MCP_SKILLS_EXTENSION]: { directoryRead: true } },
			},
			_meta: { "io.modelcontextprotocol/serverInfo": { name: "stateless-skills", version: "2.0.0" } },
		}));
		server.setHandler("skills/list", () => ({
			resultType: "complete",
			skills: [skill],
			ttlMs: 120_000,
			cacheScope: "public",
		}));
		server.setHandler("resources/directory/read", (request) => {
			const params = request.params as { uri?: string; cursor?: string };
			expect(params.uri).toBe("skill://demo");
			return params.cursor === undefined
				? {
						resultType: "complete",
						resources: [{ uri: "skill://demo/SKILL.md", name: "SKILL.md", mimeType: "text/markdown" }],
						nextCursor: "next",
						ttlMs: 60_000,
						cacheScope: "public",
					}
				: {
						resultType: "complete",
						resources: [{ uri: "skill://demo/references", name: "references" }],
						ttlMs: 60_000,
						cacheScope: "public",
					};
		});

		const client = new McpClient({
			name: "test-client",
			version: "1.0.0",
			protocol: STATELESS_PROTOCOL_VERSION,
		});
		await client.connect(clientTransport);
		try {
			expect(skillCapabilitiesOf(client.serverCapabilities)).toEqual({ directoryRead: true });
			expect(await client.listSkills()).toEqual([skill]);
			expect(await client.readResourceDirectory("skill://demo")).toEqual([
				{ uri: "skill://demo/SKILL.md", name: "SKILL.md", mimeType: "text/markdown" },
				{ uri: "skill://demo/references", name: "references" },
			]);
		} finally {
			await client.close();
		}
	});

	it("rejects malformed skills/list and skills/get results", async () => {
		const { clientTransport, server } = await createServer();
		server.setHandler("initialize", () => ({
			protocolVersion: LATEST_PROTOCOL_VERSION,
			capabilities: { resources: {}, extensions: { [MCP_SKILLS_EXTENSION]: {} } },
			serverInfo: { name: "bad-skills", version: "1.0.0" },
		}));
		server.setHandler("skills/list", () => ({
			skills: [{ uri: "skill://bad/SKILL.md", frontmatter: { name: "bad", description: "missing resources" } }],
		}));
		server.setHandler("skills/get", () => ({ skill: sampleSkill(), ttlMs: -5 }));

		const client = new McpClient({ name: "test-client", version: "1.0.0" });
		await client.connect(clientTransport);
		try {
			await expect(client.listSkills()).rejects.toThrow("Invalid entry in MCP skills/list result");
			await expect(client.getSkill("skill://demo/SKILL.md")).rejects.toThrow(
				"Invalid ttlMs in MCP skills/get result",
			);
		} finally {
			await client.close();
		}
	});
});

describe("validateSkillManifest", () => {
	it("accepts valid manifests and dynamic skills", () => {
		expect(validateSkillManifest(sampleSkill())).toEqual({ ok: true });
		expect(
			validateSkillManifest({
				uri: "skill://dyn/SKILL.md",
				frontmatter: { name: "dyn", description: "Dynamic" },
				resources: "dynamic",
			}),
		).toEqual({ ok: true });
	});

	it("rejects missing SKILL.md, duplicate URIs, bad digests, traversal, and limit violations", () => {
		const valid = sampleSkill();
		const validResources = valid.resources as SkillResource[];

		expect(validateSkillManifest({ ...valid, resources: [validResources[1]] }).ok).toBe(false);
		expect(validateSkillManifest({ ...valid, resources: [validResources[0], validResources[0]] }).ok).toBe(false);
		expect(
			validateSkillManifest({
				...valid,
				resources: [{ ...validResources[0], digest: "md5:abc" }],
			}).ok,
		).toBe(false);

		for (const badUri of [
			"skill://other/file.md",
			"skill://demo/../secret.md",
			"skill://demo/%2e%2e/secret.md",
			"skill://demo/sub\\file.md",
			"skill://demo/file.md?raw=1",
		]) {
			expect(
				validateSkillManifest({
					...valid,
					resources: [validResources[0], { uri: badUri, digest: digestOf("x"), size: 1 }],
				}).ok,
			).toBe(false);
		}

		const tooMany: SkillResource[] = [validResources[0]];
		for (let i = 0; i < SKILL_LIMITS.maxResources; i++) {
			tooMany.push({ uri: `skill://demo/f${i}.txt`, digest: digestOf("a"), size: 1 });
		}
		expect(validateSkillManifest({ ...valid, resources: tooMany }).ok).toBe(false);

		expect(
			validateSkillManifest({
				...valid,
				resources: [{ ...validResources[0], size: SKILL_LIMITS.maxTotalBytes + 1 }],
			}).ok,
		).toBe(false);
	});
});

describe("verifySkillContent", () => {
	it("verifies text and base64 blob resources and catches size or digest mismatches", () => {
		const skill = sampleSkill();
		const skillResource = (skill.resources as SkillResource[])[0];
		const okText = verifySkillContent(skillResource, { uri: skill.uri, text: SKILL_MD });
		expect(okText.ok).toBe(true);

		const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47]);
		const blobResource: SkillResource = {
			uri: "skill://demo/logo.png",
			digest: digestOf(png),
			size: png.byteLength,
		};
		const okBlob = verifySkillContent(blobResource, {
			uri: blobResource.uri,
			blob: Buffer.from(png).toString("base64"),
		});
		expect(okBlob.ok).toBe(true);

		expect(verifySkillContent(skillResource, { uri: skill.uri, text: "short" })).toMatchObject({
			ok: false,
			reason: "size_mismatch",
		});
		expect(
			verifySkillContent(skillResource, {
				uri: skill.uri,
				text: `${SKILL_MD.slice(0, -1)}!`,
			}),
		).toMatchObject({
			ok: false,
			reason: "digest_mismatch",
		});
	});
});
