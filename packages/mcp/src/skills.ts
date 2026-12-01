// MCP Skills extension (SEP-2640, io.modelcontextprotocol/skills): capability detection, wire types,
// manifest validation, and content verification for skill files fetched through resources/read.
import { createHash } from "node:crypto";
import type { BlobResourceContents, TextResourceContents } from "./protocol/content.ts";
import { isObject } from "./protocol/jsonrpc.ts";
import type { Resource, ServerCapabilities } from "./protocol/types.ts";

/** Official MCP Skills extension identifier (SEP-2640). */
export const MCP_SKILLS_EXTENSION = "io.modelcontextprotocol/skills";

/** Per-skill limits every conforming host must accept (SEP-2640). */
export const SKILL_LIMITS = {
	maxResources: 512,
	maxTotalBytes: 16 * 1024 * 1024,
} as const;

const SHA256_DIGEST_RE = /^sha256:[0-9a-f]{64}$/;

/** Parsed server capabilities for the MCP Skills extension. */
export interface SkillCapabilities {
	directoryRead: boolean;
}

/** A file belonging to a skill, with the digest and byte size of its raw content. */
export interface SkillResource {
	uri: string;
	digest: string;
	size: number;
}

/** YAML frontmatter of a skill's `SKILL.md`, preserved verbatim as a JSON object. */
export interface SkillFrontmatter {
	name: string;
	description: string;
	[key: string]: unknown;
}

/** One skill entry returned by `skills/list` or `skills/get`. */
export interface Skill {
	uri: string;
	frontmatter: SkillFrontmatter;
	resources: SkillResource[] | "dynamic";
	_meta?: Record<string, unknown>;
}

/** One page returned by `skills/list`. */
export interface ListSkillsResult {
	skills: Skill[];
	nextCursor?: string;
	ttlMs?: number;
	cacheScope?: string;
	_meta?: Record<string, unknown>;
}

/** Result returned by `skills/get`. */
export interface GetSkillResult {
	skill: Skill;
	ttlMs?: number;
	cacheScope?: string;
	_meta?: Record<string, unknown>;
}

/** One page returned by `resources/directory/read`. */
export interface ReadResourceDirectoryResult {
	resources: Resource[];
	nextCursor?: string;
	ttlMs?: number;
	cacheScope?: string;
	_meta?: Record<string, unknown>;
}

/** Result of checking a skill entry's manifest against SEP-2640 rules and limits. */
export type SkillManifestValidation = { ok: true } | { ok: false; reason: string };

/** Result of verifying bytes returned by `resources/read` against a manifest entry. */
export type SkillContentVerification =
	| { ok: true; bytes: Uint8Array }
	| { ok: false; reason: "size_mismatch" | "digest_mismatch"; actualSize: number; actualDigest?: string };

/**
 * Returns the server's Skills extension capabilities when the server declares both `resources` and
 * `extensions["io.modelcontextprotocol/skills"]`, or `undefined` otherwise.
 */
export function skillCapabilitiesOf(capabilities: ServerCapabilities | undefined): SkillCapabilities | undefined {
	if (!capabilities || !isObject(capabilities.resources)) return undefined;
	const extension = capabilities.extensions?.[MCP_SKILLS_EXTENSION];
	if (!isObject(extension)) return undefined;
	return { directoryRead: extension.directoryRead === true };
}

/** Wire-shape guard for a `SkillResource` entry. */
export function isSkillResource(value: unknown): value is SkillResource {
	return (
		isObject(value) &&
		typeof value.uri === "string" &&
		value.uri.length > 0 &&
		typeof value.digest === "string" &&
		typeof value.size === "number" &&
		Number.isInteger(value.size) &&
		value.size >= 0
	);
}

/** Wire-shape guard for a `Skill` entry returned by `skills/list` or `skills/get`. */
export function isSkill(value: unknown): value is Skill {
	if (!isObject(value) || typeof value.uri !== "string" || value.uri.length === 0) return false;
	if (
		!isObject(value.frontmatter) ||
		typeof value.frontmatter.name !== "string" ||
		value.frontmatter.name.length === 0 ||
		typeof value.frontmatter.description !== "string"
	) {
		return false;
	}
	if (value.resources === "dynamic") return true;
	return Array.isArray(value.resources) && value.resources.every(isSkillResource);
}

/**
 * Validates a skill entry's manifest against SEP-2640 rules: valid SHA-256 digests, unique URIs,
 * `SKILL.md` present once, every file URI contained within the skill's directory, and per-skill
 * count and byte limits. Dynamic skills have no manifest to check and pass.
 */
export function validateSkillManifest(skill: Skill): SkillManifestValidation {
	if (skill.resources === "dynamic") return { ok: true };
	const resources = skill.resources;
	if (resources.length > SKILL_LIMITS.maxResources) {
		return {
			ok: false,
			reason: `Skill "${skill.frontmatter.name}" has ${resources.length} resources, exceeding limit of ${SKILL_LIMITS.maxResources}`,
		};
	}

	const dirPrefix = skillDirectoryPrefix(skill.uri);
	if (!dirPrefix) {
		return { ok: false, reason: `Skill "${skill.frontmatter.name}" URI "${skill.uri}" has no directory prefix` };
	}

	const seen = new Set<string>();
	let hasSkillFile = false;
	let totalBytes = 0;

	for (const resource of resources) {
		if (!SHA256_DIGEST_RE.test(resource.digest)) {
			return { ok: false, reason: `Skill resource "${resource.uri}" has invalid SHA-256 digest` };
		}
		if (seen.has(resource.uri)) {
			return { ok: false, reason: `Skill "${skill.frontmatter.name}" lists duplicate resource "${resource.uri}"` };
		}
		seen.add(resource.uri);

		if (resource.uri === skill.uri) {
			hasSkillFile = true;
		} else if (!isContainedInDirectory(resource.uri, dirPrefix)) {
			return {
				ok: false,
				reason: `Skill resource "${resource.uri}" is outside skill directory "${dirPrefix}"`,
			};
		}

		totalBytes += resource.size;
		if (totalBytes > SKILL_LIMITS.maxTotalBytes) {
			return {
				ok: false,
				reason: `Skill "${skill.frontmatter.name}" total size exceeds limit of ${SKILL_LIMITS.maxTotalBytes} bytes`,
			};
		}
	}

	if (!hasSkillFile) {
		return { ok: false, reason: `Skill "${skill.frontmatter.name}" manifest is missing "${skill.uri}"` };
	}
	return { ok: true };
}

/**
 * Verifies raw bytes from a `resources/read` content block against a manifest entry's `size` and
 * `sha256:` `digest`.
 */
export function verifySkillContent(
	resource: SkillResource,
	content: TextResourceContents | BlobResourceContents,
): SkillContentVerification {
	const bytes = "text" in content ? new TextEncoder().encode(content.text) : Buffer.from(content.blob, "base64");
	if (bytes.byteLength !== resource.size) {
		return { ok: false, reason: "size_mismatch", actualSize: bytes.byteLength };
	}
	const actualDigest = `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
	if (actualDigest !== resource.digest) {
		return { ok: false, reason: "digest_mismatch", actualSize: bytes.byteLength, actualDigest };
	}
	return { ok: true, bytes };
}

function skillDirectoryPrefix(skillUri: string): string | undefined {
	if (skillUri.includes("?") || skillUri.includes("#")) return undefined;
	const slash = skillUri.lastIndexOf("/");
	if (slash < 0) return undefined;
	return skillUri.slice(0, slash + 1);
}

function isContainedInDirectory(uri: string, dirPrefix: string): boolean {
	if (!uri.startsWith(dirPrefix) || uri.length === dirPrefix.length) return false;
	if (uri.includes("?") || uri.includes("#") || uri.includes("\\")) return false;
	const relative = uri.slice(dirPrefix.length);
	for (const segment of relative.split("/")) {
		if (segment.length === 0 || segment === "." || segment === "..") return false;
		let decoded: string;
		try {
			decoded = decodeURIComponent(segment);
		} catch {
			return false;
		}
		if (decoded === "." || decoded === ".." || decoded.includes("/") || decoded.includes("\\")) {
			return false;
		}
	}
	return true;
}
