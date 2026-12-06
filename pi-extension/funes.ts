import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { ExtensionAPI, ExtensionContext, SessionEntry } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

interface FunesEvent {
	id: string;
	source: string;
	session_id: string;
	seq: number;
	ts: string;
	workspace: string | null;
	workspace_parent: string | null;
	role: string | null;
	kind: string;
	tool_name: string | null;
	tool_call_id: string | null;
	text: string;
	meta: Record<string, unknown>;
}

interface WorkspacePaths {
	workspace: string | null;
	workspaceParent: string | null;
}

const MAX_QUERY_OUTPUT_CHARS = 30_000;

let inboxFileCounter = 0;

function resolveDataDir(): string {
	const envDir = process.env.FUNES_DATA_DIR?.trim();
	return envDir && envDir.length > 0 ? envDir : path.join(os.homedir(), ".local", "share", "funes");
}

function funesBin(): string {
	return process.env.FUNES_BIN?.trim() || "funes";
}

function workspacePaths(cwd: string | undefined): WorkspacePaths {
	if (!cwd) return { workspace: null, workspaceParent: null };
	const resolved = path.resolve(cwd);
	const workspace = resolved.length > 1 ? resolved.replace(/\/+$/, "") : resolved;
	const parent = path.dirname(workspace);
	return {
		workspace,
		workspaceParent: parent !== workspace ? parent : null,
	};
}

function extractText(content: unknown): string {
	if (typeof content === "string") return content;
	if (!Array.isArray(content)) return "";
	return content
		.filter((block): block is { type: "text"; text: string } =>
			Boolean(block && typeof block === "object" && block.type === "text" && typeof block.text === "string"),
		)
		.map((block) => block.text)
		.join("\n");
}

function normalizeTs(ts: string | number | undefined): string {
	if (typeof ts === "string" && ts.length > 0) {
		const parsed = new Date(ts);
		if (!Number.isNaN(parsed.getTime())) return parsed.toISOString();
	}
	if (typeof ts === "number" && Number.isFinite(ts)) {
		return new Date(ts).toISOString();
	}
	return new Date().toISOString();
}

function makeEvent(
	base: {
		sessionId: string;
		entryId: string;
		entryIndex: number;
		blockIndex: number;
		ts: string;
		ws: WorkspacePaths;
	},
	fields: {
		role: string | null;
		kind: string;
		text: string;
		toolName?: string | null;
		toolCallId?: string | null;
		meta?: Record<string, unknown>;
	},
): FunesEvent {
	return {
		id: `${base.sessionId}:${base.entryId}:${base.blockIndex}`,
		source: "pi",
		session_id: base.sessionId,
		seq: base.entryIndex * 1000 + base.blockIndex,
		ts: base.ts,
		workspace: base.ws.workspace,
		workspace_parent: base.ws.workspaceParent,
		role: fields.role,
		kind: fields.kind,
		tool_name: fields.toolName ?? null,
		tool_call_id: fields.toolCallId ?? null,
		text: fields.text,
		meta: fields.meta ?? {},
	};
}

function entryToEvents(
	entry: SessionEntry,
	entryIndex: number,
	sessionId: string,
	ws: WorkspacePaths,
): FunesEvent[] {
	const ts = normalizeTs(entry.timestamp);
	const parentMeta = entry.parentId ? { parent_id: entry.parentId } : {};
	const baseFor = (blockIndex: number) => ({
		sessionId,
		entryId: entry.id,
		entryIndex,
		blockIndex,
		ts,
		ws,
	});

	if (entry.type === "compaction") {
		return [
			makeEvent(baseFor(0), {
				role: "system",
				kind: "compaction",
				text: entry.summary,
				meta: { ...parentMeta, tokens_before: entry.tokensBefore },
			}),
		];
	}

	if (entry.type === "branch_summary") {
		return [
			makeEvent(baseFor(0), {
				role: "system",
				kind: "compaction",
				text: entry.summary,
				meta: { ...parentMeta, from_id: entry.fromId, subtype: "branch_summary" },
			}),
		];
	}

	if (entry.type === "custom_message") {
		const text = extractText(entry.content);
		return text.length > 0
			? [
					makeEvent(baseFor(0), {
						role: "system",
						kind: "message",
						text,
						meta: { ...parentMeta, custom_type: entry.customType },
					}),
				]
			: [];
	}

	if (entry.type !== "message") return [];

	const msg = entry.message as Record<string, unknown>;
	const role = typeof msg.role === "string" ? msg.role : null;

	// System messages are replayed prompt/tool declarations; skip to keep events high-signal.
	if (role === "system") return [];

	if (role === "user") {
		const text = extractText(msg.content);
		return text.length > 0
			? [makeEvent(baseFor(0), { role: "user", kind: "message", text, meta: parentMeta })]
			: [];
	}

	if (role === "assistant") {
		const modelMeta: Record<string, unknown> = { ...parentMeta };
		if (typeof msg.model === "string") modelMeta.model = msg.model;
		if (typeof msg.provider === "string") modelMeta.provider = msg.provider;

		if (typeof msg.content === "string") {
			return msg.content.length > 0
				? [makeEvent(baseFor(0), { role: "assistant", kind: "message", text: msg.content, meta: modelMeta })]
				: [];
		}
		if (!Array.isArray(msg.content)) return [];

		return msg.content.flatMap((block, idx): FunesEvent[] => {
			if (!block || typeof block !== "object") return [];
			const b = block as Record<string, unknown>;
			if (b.type === "text" && typeof b.text === "string" && b.text.length > 0) {
				return [makeEvent(baseFor(idx), { role: "assistant", kind: "message", text: b.text, meta: modelMeta })];
			}
			if (b.type === "thinking" && typeof b.thinking === "string" && b.thinking.length > 0) {
				return [
					makeEvent(baseFor(idx), { role: "assistant", kind: "thinking", text: b.thinking, meta: modelMeta }),
				];
			}
			if (b.type === "toolCall" && typeof b.name === "string") {
				if (b.name === "funes_query" || b.name === "funes_note") return [];
				return [
					makeEvent(baseFor(idx), {
						role: "assistant",
						kind: "tool_call",
						toolName: b.name,
						toolCallId: typeof b.id === "string" ? b.id : null,
						text: JSON.stringify(b.arguments ?? {}),
						meta: modelMeta,
					}),
				];
			}
			return [];
		});
	}

	if (role === "toolResult") {
		const toolName = typeof msg.toolName === "string" ? msg.toolName : null;
		if (toolName === "funes_query" || toolName === "funes_note") return [];
		const meta: Record<string, unknown> = { ...parentMeta };
		if (typeof msg.isError === "boolean") meta.is_error = msg.isError;
		return [
			makeEvent(baseFor(0), {
				role: "tool",
				kind: "tool_result",
				toolName,
				toolCallId: typeof msg.toolCallId === "string" ? msg.toolCallId : null,
				text: extractText(msg.content),
				meta,
			}),
		];
	}

	if (role === "bashExecution") {
		const command = typeof msg.command === "string" ? msg.command : "";
		const output = typeof msg.output === "string" ? msg.output : "";
		const meta: Record<string, unknown> = { ...parentMeta };
		if (typeof msg.exitCode === "number") meta.exit_code = msg.exitCode;
		if (typeof msg.cancelled === "boolean") meta.cancelled = msg.cancelled;
		return [
			makeEvent(baseFor(0), {
				role: "user",
				kind: "tool_result",
				toolName: "user_bash",
				text: `$ ${command}\n${output}`,
				meta,
			}),
		];
	}

	if (role === "custom") {
		const text = extractText(msg.content);
		const meta: Record<string, unknown> = { ...parentMeta };
		if (typeof msg.customType === "string") meta.custom_type = msg.customType;
		return text.length > 0
			? [makeEvent(baseFor(0), { role: "system", kind: "message", text, meta })]
			: [];
	}

	return [];
}

function writeInboxEvents(dataDir: string, events: readonly FunesEvent[]): void {
	if (events.length === 0) return;

	const inboxDir = path.join(dataDir, "inbox");
	fs.mkdirSync(inboxDir, { recursive: true });

	const ts = Date.now().toString().padStart(16, "0");
	const seq = (inboxFileCounter++).toString().padStart(6, "0");
	const name = `pi-${ts}-${process.pid}-${seq}.ndjson`;
	const tmp = path.join(inboxDir, `.${name}.tmp`);
	const dest = path.join(inboxDir, name);

	const payload = `${events.map((ev) => JSON.stringify(ev)).join("\n")}\n`;
	const fd = fs.openSync(tmp, "w");
	try {
		fs.writeFileSync(fd, payload, "utf8");
		fs.fsyncSync(fd);
	} catch (err) {
		fs.closeSync(fd);
		try {
			fs.unlinkSync(tmp);
		} catch {
			// Best-effort cleanup.
		}
		throw err;
	}
	fs.closeSync(fd);
	fs.renameSync(tmp, dest);
}

function truncateOutput(text: string): { text: string; truncated: boolean } {
	if (text.length <= MAX_QUERY_OUTPUT_CHARS) {
		return { text, truncated: false };
	}
	return {
		text: `${text.slice(0, MAX_QUERY_OUTPUT_CHARS)}\n\n[output truncated at ${MAX_QUERY_OUTPUT_CHARS} chars; narrow your WHERE clause or add LIMIT]`,
		truncated: true,
	};
}

export default function (pi: ExtensionAPI) {
	let flushedEntryIds = new Set<string>();

	function flushSessionEntries(ctx: ExtensionContext) {
		try {
			const sessionId = ctx.sessionManager.getSessionId();
			const ws = workspacePaths(ctx.sessionManager.getCwd() || ctx.cwd);
			const entries = ctx.sessionManager.getEntries();

			const pending = entries
				.map((entry, idx) => ({ entry, idx }))
				.filter(({ entry }) => !flushedEntryIds.has(entry.id));

			if (pending.length === 0) return;

			const events = pending.flatMap(({ entry, idx }) => entryToEvents(entry, idx, sessionId, ws));
			writeInboxEvents(resolveDataDir(), events);
			for (const { entry } of pending) {
				flushedEntryIds.add(entry.id);
			}
		} catch {
			// Event capture must never interrupt an active session.
		}
	}

	pi.on("session_start", (_event, ctx) => {
		// Seed with already-persisted entries on reload so we only stream new activity,
		// while still capturing fresh entries on startup/new/resume/fork.
		flushedEntryIds = new Set<string>();
		flushSessionEntries(ctx);
	});

	pi.on("turn_end", (_event, ctx) => {
		flushSessionEntries(ctx);
	});

	pi.on("agent_settled", (_event, ctx) => {
		flushSessionEntries(ctx);
	});

	pi.on("session_compact", (_event, ctx) => {
		flushSessionEntries(ctx);
	});

	pi.on("session_tree", (_event, ctx) => {
		flushSessionEntries(ctx);
	});

	pi.on("session_shutdown", (_event, ctx) => {
		flushSessionEntries(ctx);
		flushedEntryIds.clear();
	});

	pi.registerTool({
		name: "funes_query",
		label: "Funes Query",
		description: [
			"Run read-only DuckDB SQL on funes (JSONL stdout).",
			"Tables/views: events(id,source,session_id,seq,ts,workspace,workspace_parent,role,kind,tool_name,tool_call_id,text,meta); sessions(source,session_id,workspace,workspace_parent,started_at,ended_at,event_count,message_count,title).",
			"Macros (use := for named args): grep(q, ws:=NULL, ws_parent:=NULL, src:=NULL, only_messages:=false, lim:=50); read_session(src, sid, from_seq:=NULL, to_seq:=NULL, max_chars:=500).",
			"Kinds: message, thinking, tool_call, tool_result, compaction, note. ts is UTC TIMESTAMP.",
		].join("\n"),
		promptSnippet: "Query past sessions, notes, and tool logs in funes via DuckDB SQL",
		promptGuidelines: [
			"Use funes_query to search past sessions, notes (`WHERE kind = 'note'`), or peer-repo work (`workspace_parent`).",
		],
		parameters: Type.Object({
			sql: Type.String({ description: "Read-only DuckDB SQL query" }),
		}),
		async execute(_toolCallId, params, signal) {
			const res = await pi.exec(funesBin(), ["query", params.sql], {
				signal,
				timeout: 15_000,
			});

			if (res.code !== 0) {
				const detail = (res.stderr || res.stdout).trim() || `exit code ${res.code}`;
				return {
					content: [{ type: "text", text: `funes query failed: ${detail}` }],
					isError: true,
					details: { code: res.code },
				};
			}

			const raw = res.stdout.trim();
			if (raw.length === 0) {
				return {
					content: [{ type: "text", text: "(no rows)" }],
					details: { rows: 0 },
				};
			}

			const { text, truncated } = truncateOutput(raw);
			return {
				content: [{ type: "text", text }],
				details: { truncated },
			};
		},
	});

	pi.registerTool({
		name: "funes_note",
		label: "Funes Note",
		description: "Save a persistent memory note (`kind = 'note'`) to funes for the current session and workspace.",
		promptSnippet: "Save a durable memory note to funes",
		promptGuidelines: [
			"Use funes_note to save non-obvious conventions, gotchas, or user-requested memories.",
		],
		parameters: Type.Object({
			text: Type.String({ description: "Note text" }),
			title: Type.Optional(Type.String({ description: "Optional short title" })),
			tags: Type.Optional(Type.Array(Type.String(), { description: "Optional tags" })),
		}),
		async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
			const now = new Date();
			const ws = workspacePaths(ctx.sessionManager.getCwd() || ctx.cwd);
			const sessionId = ctx.sessionManager.getSessionId();
			const id = `${sessionId}:note-${now.getTime()}-${process.pid}-${inboxFileCounter}`;

			const meta: Record<string, unknown> = {};
			if (params.title) meta.title = params.title;
			if (params.tags && params.tags.length > 0) meta.tags = params.tags;

			const ev: FunesEvent = {
				id,
				source: "pi",
				session_id: sessionId,
				seq: now.getTime(),
				ts: now.toISOString(),
				workspace: ws.workspace,
				workspace_parent: ws.workspaceParent,
				role: "assistant",
				kind: "note",
				tool_name: null,
				tool_call_id: null,
				text: params.text,
				meta,
			};

			writeInboxEvents(resolveDataDir(), [ev]);
			return {
				content: [{ type: "text", text: `Saved note ${id} (session: ${sessionId}).` }],
				details: { id, session_id: sessionId, workspace: ws.workspace, workspace_parent: ws.workspaceParent },
			};
		},
	});
}
