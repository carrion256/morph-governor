/**
 * morph-governor: a local, single-hop HTTP governor in front of api.morphllm.com.
 *
 * Why: Morph throttles per API key on calendar-minute windows of uncached input
 * tokens and output tokens, publishes the remaining budget in `x-morph-ultra-*`
 * response headers, and answers 429 with `Retry-After`. No client on this host
 * reads those headers, and every agent shares one key, so per-process retry
 * across omp / hermes / commander / redline stampedes the shared minute.
 *
 * Invariants:
 *  - one ledger per model family, keyed to the calendar minute, shared by all clients;
 *  - a request reserves estimated input + max_tokens at start and is corrected to
 *    actual usage at settle (Morph bills the same way: input + max_tokens, unused
 *    max_tokens returned when the request finishes inside that minute);
 *  - max_tokens is always present: absent, Morph reserves the model's full
 *    1,048,576-token context against the minute (only ~95 such requests fit);
 *  - server-reported remaining (x-morph-ultra-*) is authoritative over local
 *    arithmetic whenever no other request is in flight;
 *  - an upstream 429 sets a family hold and is retried internally;
 *  - response bytes are passed through unmodified, SSE included.
 */

import { appendFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";

// ---------------------------------------------------------------- config

const env = Bun.env;

const HOST = env.MORPH_GOVERNOR_HOST ?? "127.0.0.1";
const PORT = Number(env.MORPH_GOVERNOR_PORT ?? 8322);
const UPSTREAM = (env.MORPH_UPSTREAM ?? "https://api.morphllm.com").replace(/\/$/, "");
const DEFAULT_MAX_TOKENS = Number(env.MORPH_GOVERNOR_DEFAULT_MAX_TOKENS ?? 16384);
const MAX_WAIT_MS = Number(env.MORPH_GOVERNOR_MAX_WAIT_MS ?? 600_000);
const MAX_RETRIES = Number(env.MORPH_GOVERNOR_RETRIES ?? 4);
const MAX_HOLD_MS = Number(env.MORPH_GOVERNOR_MAX_HOLD_MS ?? 20_000);
// A capacity overload ("service_overloaded") is upstream weather, not budget:
// observed bounded (seconds to minutes) and it is not budget, so it retries briefly and
// then gives the caller its 429 fast: the client's own fallback chain is the right
// response to a sustained overload, and a long hold here only delays it.
const QUOTA_CODES = new Set(["rate_limit_exceeded", "insufficient_quota", "quota_exceeded", "minute_limit_exceeded"]);
const OVERLOAD_RETRIES = Number(env.MORPH_GOVERNOR_OVERLOAD_RETRIES ?? 3);
const OVERLOAD_DEADLINE_MS = Number(env.MORPH_GOVERNOR_OVERLOAD_DEADLINE_MS ?? 25_000);
const LOG_PATH =
	env.MORPH_GOVERNOR_LOG ??
	`${env.HOME ?? "."}/.local/state/morph-governor/requests.jsonl`;
// Injected stream_options.include_usage changes the response shape; off unless asked.
const INCLUDE_USAGE = (env.MORPH_GOVERNOR_INCLUDE_USAGE ?? "0") === "1";

type Family = "kimi" | "dsv4";

interface Limits {
	inPerMin: number;
	outPerMin: number;
	burstIn: number;
	burstOut: number;
	refillMs: number;
}

// Published Ultra ceilings (docs.morphllm.com/ultra-plan, read 2026-12-01).
// Burst reserves are 3x the per-minute limit and refill over 30 minutes.
const DEFAULT_LIMITS: Record<Family, Limits> = {
	kimi: { inPerMin: 24_290, outPerMin: 6_162, burstIn: 72_870, burstOut: 18_486, refillMs: 30 * 60_000 },
	dsv4: { inPerMin: 400_000, outPerMin: 70_000, burstIn: 1_200_000, burstOut: 210_000, refillMs: 30 * 60_000 },
};

const LIMITS: Record<Family, Limits> = (() => {
	if (!env.MORPH_GOVERNOR_LIMITS_JSON) return DEFAULT_LIMITS;
	const over = JSON.parse(env.MORPH_GOVERNOR_LIMITS_JSON) as Partial<Record<Family, Partial<Limits>>>;
	const merged = structuredClone(DEFAULT_LIMITS);
	for (const fam of Object.keys(over) as Family[]) Object.assign(merged[fam], over[fam]);
	return merged;
})();

const WINDOW_MS = Number(env.MORPH_GOVERNOR_WINDOW_MS ?? 60_000);

function familyOf(model: string): Family {
	// morph-kimik3 is an alias of morph-kimik31; all Kimi rows share one budget.
	return model.toLowerCase().includes("kimi") ? "kimi" : "dsv4";
}

// ---------------------------------------------------------------- ledger

interface Reservation {
	family: Family;
	inTok: number;
	outReserved: number;
	/** Split between the per-minute bucket and the burst reserve. */
	minuteIn: number;
	burstIn: number;
	minuteOut: number;
	burstOut: number;
	window: number;
	settled: boolean;
	fromBurst: boolean;
}

interface FamilyState {
	window: number;
	inUsed: number;
	outUsed: number;
	pending: number;
	burstIn: number;
	burstOut: number;
	burstLastMs: number;
	burstActive: boolean;
	holdUntil: number;
	serverSeen: { inRemaining?: number; outRemaining?: number; burstState?: string } | null;
}

function currentWindow(): number {
	return Math.floor(Date.now() / WINDOW_MS);
}

function msToNextWindow(): number {
	return (currentWindow() + 1) * WINDOW_MS - Date.now();
}

const state: Record<Family, FamilyState> = {
	kimi: { window: currentWindow(), inUsed: 0, outUsed: 0, pending: 0, burstIn: LIMITS.kimi.burstIn, burstOut: LIMITS.kimi.burstOut, burstLastMs: Date.now(), burstActive: false, holdUntil: 0, serverSeen: null },
	dsv4: { window: currentWindow(), inUsed: 0, outUsed: 0, pending: 0, burstIn: LIMITS.dsv4.burstIn, burstOut: LIMITS.dsv4.burstOut, burstLastMs: Date.now(), burstActive: false, holdUntil: 0, serverSeen: null },
};

function sleep(ms: number): Promise<void> {
	return new Promise(resolve => setTimeout(resolve, Math.max(0, ms)));
}

/** Roll the calendar minute and refill the burst reserve at its linear rate. */
function roll(fam: Family): FamilyState {
	const st = state[fam];
	const lim = LIMITS[fam];
	const win = currentWindow();
	if (st.window !== win) {
		st.window = win;
		st.inUsed = 0;
		st.outUsed = 0;
	}
	const now = Date.now();
	const elapsed = Math.max(0, now - st.burstLastMs);
	if (elapsed > 0) {
		st.burstIn = Math.min(lim.burstIn, st.burstIn + (lim.burstIn / lim.refillMs) * elapsed);
		st.burstOut = Math.min(lim.burstOut, st.burstOut + (lim.burstOut / lim.refillMs) * elapsed);
		st.burstLastMs = now;
	}
	if (st.burstIn >= lim.burstIn - EPS && st.burstOut >= lim.burstOut - EPS) st.burstActive = false;
	return st;
}

const EPS = 1e-6;

/**
 * A burst may start only while the reserve is full (Morph's rule); once
 * started it keeps drawing until spent, then refills linearly.
 */
function burstCapacity(st: FamilyState, lim: Limits): { in: number; out: number } {
	const reserveReady = st.burstActive || (st.burstIn >= lim.burstIn - EPS && st.burstOut >= lim.burstOut - EPS);
	if (!reserveReady) return { in: 0, out: 0 };
	return { in: st.burstIn, out: st.burstOut };
}

// ---------------------------------------------------------------- token estimate

/**
 * Rough uncached-input estimate, overcharged on purpose for prefixes Morph
 * serves from cache (cached input does not count against the limit). The ledger
 * is corrected from the server's own headers and from response usage.
 */
function estimateInputTokens(body: any): number {
	let chars = 0;
	const push = (v: unknown) => {
		if (typeof v === "string") chars += v.length;
		else if (Array.isArray(v)) for (const x of v) push(x);
		else if (v && typeof v === "object") chars += JSON.stringify(v).length;
	};
	push(body.messages);
	push(body.input);
	push(body.system);
	push(body.tools);
	push(body.instructions);
	return Math.max(1, Math.ceil(chars / 4));
}

// ---------------------------------------------------------------- gate

async function acquire(fam: Family, inTok: number, outRes: number): Promise<Reservation> {
	const lim = LIMITS[fam];
	const deadline = Date.now() + MAX_WAIT_MS;
	for (;;) {
		const st = roll(fam);
		const now = Date.now();
		if (st.holdUntil > now) {
			await sleep(Math.min(st.holdUntil - now, msToNextWindow() + 25));
			continue;
		}
		// A request may draw on the minute remainder and then the reserve,
		// exactly as Morph does; the minute part is charged first.
		const remIn = Math.max(0, lim.inPerMin - st.inUsed);
		const remOut = Math.max(0, lim.outPerMin - st.outUsed);
		const cap = burstCapacity(st, lim);
		if (inTok <= remIn + cap.in && outRes <= remOut + cap.out) {
			const minuteIn = Math.min(inTok, remIn);
			const burstInTok = inTok - minuteIn;
			const minuteOut = Math.min(outRes, remOut);
			const burstOutTok = outRes - minuteOut;
			st.inUsed += minuteIn;
			st.outUsed += minuteOut;
			if (burstInTok > 0 || burstOutTok > 0) {
				st.burstIn = Math.max(0, st.burstIn - burstInTok);
				st.burstOut = Math.max(0, st.burstOut - burstOutTok);
				st.burstActive = true;
			}
			st.pending++;
			return {
				family: fam,
				inTok,
				outReserved: outRes,
				minuteIn,
				burstIn: burstInTok,
				minuteOut,
				burstOut: burstOutTok,
				window: st.window,
				settled: false,
				fromBurst: burstInTok > 0 || burstOutTok > 0,
			};
		}
		if (now > deadline) throw Object.assign(new Error("governor wait deadline exceeded"), { status: 429 });
		await sleep(Math.min(msToNextWindow() + 25, Math.max(25, deadline - now)));
	}
}

/**
 * Replace the reservation with actual usage. Input actuals are attributed
 * proportionally across the two buckets; unused max_tokens comes back to the
 * bucket that reserved it. Nothing is adjusted in a window that has rolled,
 * because the charge belonged to the previous minute.
 */
function settle(res: Reservation, actualIn: number | null, actualOut: number | null): void {
	if (res.settled) return;
	res.settled = true;
	const st = state[res.family];
	const lim = LIMITS[res.family];
	st.pending = Math.max(0, st.pending - 1);

	const actualInTok = actualIn ?? res.inTok;
	const inRatio = res.inTok > 0 ? res.minuteIn / res.inTok : 0;
	const minuteInActual = Math.min(res.minuteIn, Math.ceil(actualInTok * inRatio));
	const burstInActual = Math.min(res.burstIn, Math.max(0, actualInTok - minuteInActual));

	const actualOutTok = actualOut ?? res.outReserved;
	const minuteOutActual = Math.min(res.minuteOut, actualOutTok);
	const burstOutActual = Math.min(res.burstOut, Math.max(0, actualOutTok - minuteOutActual));

	if (st.window === res.window) {
		st.inUsed = Math.max(0, st.inUsed - res.minuteIn + minuteInActual);
		st.outUsed = Math.max(0, st.outUsed - res.minuteOut + minuteOutActual);
	}
	st.burstIn = Math.min(lim.burstIn, st.burstIn + (res.burstIn - burstInActual));
	st.burstOut = Math.min(lim.burstOut, st.burstOut + (res.burstOut - burstOutActual));
	if (st.burstIn >= lim.burstIn - EPS && st.burstOut >= lim.burstOut - EPS) st.burstActive = false;
}

// ---------------------------------------------------------------- header resync

function numHeader(h: Headers, name: string): number | undefined {
	const raw = h.get(name);
	if (raw === null) return undefined;
	const n = Number(raw);
	return Number.isFinite(n) ? n : undefined;
}

function resyncFromHeaders(fam: Family, h: Headers): void {
	const st = roll(fam);
	const lim = LIMITS[fam];
	const inRemaining = numHeader(h, "x-morph-ultra-uncached-input-remaining");
	const outRemaining = numHeader(h, "x-morph-ultra-output-remaining");
	const burstInRemaining = numHeader(h, "x-morph-ultra-uncached-input-burst-remaining");
	const burstOutRemaining = numHeader(h, "x-morph-ultra-output-burst-remaining");
	const burstState = h.get("x-morph-ultra-uncached-input-burst") ?? undefined;
	st.serverSeen = { inRemaining, outRemaining, burstState };
	if (burstInRemaining !== undefined) st.burstIn = Math.min(lim.burstIn, Math.max(0, burstInRemaining));
	if (burstOutRemaining !== undefined) st.burstOut = Math.min(lim.burstOut, Math.max(0, burstOutRemaining));
	// Adopt the server's arithmetic only when nothing else is in flight;
	// otherwise our own pending reservations would be double-counted away.
	if (st.pending === 0) {
		if (inRemaining !== undefined) st.inUsed = Math.max(0, lim.inPerMin - inRemaining);
		if (outRemaining !== undefined) st.outUsed = Math.max(0, lim.outPerMin - outRemaining);
	}
}

function parseRetryAfter(h: Headers): number | undefined {
	const raw = h.get("retry-after");
	if (raw === null) return undefined;
	const secs = Number(raw);
	if (Number.isFinite(secs)) return Math.max(0, secs * 1000);
	const at = Date.parse(raw);
	return Number.isFinite(at) ? Math.max(0, at - Date.now()) : undefined;
}

// ---------------------------------------------------------------- logging

interface LogRow {
	t: string;
	model: string;
	family: Family;
	status: number;
	waitMs: number;
	attempts: number;
	inEst: number;
	inActual?: number;
	outRes?: number;
	outActual?: number;
	fromBurst: boolean;
	stream: boolean;
	ms: number;
	serverInRemaining?: number;
	serverOutRemaining?: number;
	burst?: string;
	holdMs?: number;
	upCode?: string;
	upMsg?: string;
	note?: string;
}

mkdirSync(dirname(LOG_PATH), { recursive: true });

const recent: LogRow[] = [];

function log(row: LogRow): void {
	try {
		appendFileSync(LOG_PATH, JSON.stringify(row) + "\n");
	} catch {
		/* logging must never break a request */
	}
	recent.push(row);
	if (recent.length > 200) recent.shift();
}

// ---------------------------------------------------------------- usage extraction

function usageFromJson(obj: any): { inTok?: number; outTok?: number } {
	const u = obj?.usage;
	if (!u) return {};
	const inTok = u.prompt_tokens ?? u.input_tokens;
	const outTok = u.completion_tokens ?? u.output_tokens;
	return {
		inTok: typeof inTok === "number" ? inTok : undefined,
		outTok: typeof outTok === "number" ? outTok : undefined,
	};
}

// ---------------------------------------------------------------- upstream call

interface Attempt {
	response: Response;
	waitMs: number;
	attempts: number;
	holdMs: number;
	upCode?: string;
	upMsg?: string;
	codes?: string[];
}

async function callUpstream(fam: Family, url: string, init: RequestInit): Promise<Attempt> {
	let waitMs = 0;
	let holdMs = 0;
	let holdCode: string | undefined;
	let holdMsg = "";
	const codes: string[] = [];
	let attemptsMade = 0;
	let last: Response | null = null;
	const startedAt = Date.now();
	for (let attempt = 1; attempt <= Math.max(MAX_RETRIES, OVERLOAD_RETRIES); attempt++) {
		const t0 = Date.now();
		const response = await fetch(url, init);
		attemptsMade = attempt;
		waitMs += Date.now() - t0;
		resyncFromHeaders(fam, response.headers);
		if (response.status !== 429) return { response, waitMs, attempts: attempt, holdMs, upCode: holdCode, upMsg: holdMsg };
		last = response;
		// Two different 429s wear the same status: a spent quota window (which
		// means the whole family must wait) and a transient capacity overload
		// ("service_overloaded"), which only this request should back off from.
		let code: string | undefined;
		let msgText = "";
		try {
			msgText = await response.clone().text();
			code = JSON.parse(msgText)?.error?.code;
		} catch {
			/* non-JSON 429 */
		}
		holdCode = code;
		holdMsg = msgText.slice(0, 200);
		codes.push(code ?? `http429:${msgText.slice(0, 40)}`);
		// Only a recognised quota signal is budget; anything else (a capacity
		// overload, or a 429 with no machine-readable code) is upstream state that
		// backs off briefly. Budget itself is tracked by the ledger and resynced
		// from headers, so an unrecognised 429 must not freeze the family.
		const overload = !QUOTA_CODES.has(code ?? "") && !/minute limit|quota/i.test(msgText);
		const retryAfter = parseRetryAfter(response.headers) ?? Math.max(1000, msToNextWindow());
		const hold = Math.min(Math.max(retryAfter, 250), MAX_HOLD_MS);
		if (!overload) state[fam].holdUntil = Date.now() + hold;
		holdMs += hold;
		if (overload ? attempt >= OVERLOAD_RETRIES || Date.now() - startedAt > OVERLOAD_DEADLINE_MS : attempt >= MAX_RETRIES) break;
		await response.body?.cancel();
		await sleep(hold);
	}
	return { response: last ?? new Response("upstream 429", { status: 429 }), waitMs, attempts: attemptsMade, holdMs, upCode: holdCode, upMsg: holdMsg, codes };
}

// ---------------------------------------------------------------- streaming passthrough

/**
 * Passes SSE bytes through untouched while sniffing `usage` from data frames.
 * onDone fires exactly once, on close or abort, so the ledger settles even if
 * the client disconnects mid-stream.
 */
function passThrough(
	stream: ReadableStream<Uint8Array>,
	onUsage: (u: { inTok?: number; outTok?: number }) => void,
	onDone: () => void,
): ReadableStream<Uint8Array> {
	const decoder = new TextDecoder();
	let buf = "";
	let done = false;
	const finish = () => {
		if (done) return;
		done = true;
		onDone();
	};
	return new ReadableStream<Uint8Array>({
		async start(controller) {
			const reader = stream.getReader();
			try {
				for (;;) {
					const { done: eof, value } = await reader.read();
					if (eof) break;
					controller.enqueue(value);
					buf += decoder.decode(value, { stream: true });
					let idx: number;
					while ((idx = buf.indexOf("\n")) >= 0) {
						const line = buf.slice(0, idx).trim();
						buf = buf.slice(idx + 1);
						if (!line.startsWith("data:")) continue;
						const payload = line.slice(5).trim();
						if (payload === "[DONE]" || !payload.startsWith("{")) continue;
						try {
							const u = usageFromJson(JSON.parse(payload));
							if (u.inTok !== undefined || u.outTok !== undefined) onUsage(u);
						} catch {
							/* partial frame, ignore */
						}
					}
					if (buf.length > 64_000) buf = buf.slice(-8_000);
				}
				controller.close();
			} catch (err) {
				try {
					controller.error(err);
				} catch {
					/* already closed */
				}
			} finally {
				finish();
			}
		},
		cancel() {
			finish();
		},
	});
}

// ---------------------------------------------------------------- server

const GOVERNED = new Set(["/v1/chat/completions", "/v1/messages", "/v1/responses"]);

/**
 * Clients name the output cap differently: OpenAI chat uses max_completion_tokens
 * (that is what omp sends), older clients max_tokens, the responses API
 * max_output_tokens. Any of them counts; the governor only fills one in when the
 * request carries none, because an absent cap makes Morph reserve the model's
 * whole context window against the minute.
 */
function capTokens(body: any): number | undefined {
	const raw = body.max_completion_tokens ?? body.max_tokens ?? body.max_output_tokens;
	const n = Number(raw);
	return Number.isFinite(n) && n > 0 ? n : undefined;
}

function ensureCap(path: string, body: any): { injected: boolean; cap: number } {
	const existing = capTokens(body);
	if (existing !== undefined) return { injected: false, cap: existing };
	const key = path === "/v1/responses" ? "max_output_tokens" : "max_tokens";
	body[key] = DEFAULT_MAX_TOKENS;
	return { injected: true, cap: DEFAULT_MAX_TOKENS };
}

function statusPayload() {
	const out: Record<string, unknown> = { now: new Date().toISOString(), upstream: UPSTREAM, defaultMaxTokens: DEFAULT_MAX_TOKENS };
	for (const fam of ["kimi", "dsv4"] as Family[]) {
		const st = roll(fam);
		const lim = LIMITS[fam];
		out[fam] = {
			window: st.window,
			windowResetsInMs: msToNextWindow(),
			inputUsed: Math.round(st.inUsed),
			inputLimit: lim.inPerMin,
			outputUsed: Math.round(st.outUsed),
			outputLimit: lim.outPerMin,
			burstInput: Math.round(st.burstIn),
			burstOutput: Math.round(st.burstOut),
			pending: st.pending,
			holdForMs: Math.max(0, st.holdUntil - Date.now()),
			serverSeen: st.serverSeen,
		};
	}
	out.recent = recent.slice(-20);
	return out;
}

const apiKey = env.MORPH_API_KEY ?? "";

const server = Bun.serve({
	hostname: HOST,
	port: PORT,
	idleTimeout: 255,
	async fetch(req) {
		const url = new URL(req.url);
		const path = url.pathname;

		if (path === "/__governor/health") return Response.json({ ok: true, pid: process.pid, upstream: UPSTREAM });
		if (path === "/__governor/status") return Response.json(statusPayload());

		const target = UPSTREAM + path + url.search;
		const headers = new Headers(req.headers);
		headers.delete("host");
		headers.delete("content-length");
		if (!headers.get("authorization") && apiKey) headers.set("authorization", `Bearer ${apiKey}`);

		if (!GOVERNED.has(path) || req.method !== "POST") {
			const upstreamRes = await fetch(target, {
				method: req.method,
				headers,
				body: req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer(),
			});
			const h = new Headers(upstreamRes.headers);
			h.delete("content-encoding");
			h.delete("content-length");
			return new Response(upstreamRes.body, { status: upstreamRes.status, headers: h });
		}

		const raw = await req.text();
		let body: any;
		try {
			body = JSON.parse(raw);
		} catch {
			const passthrough = await fetch(target, { method: "POST", headers, body: raw });
			return new Response(passthrough.body, { status: passthrough.status, headers: passthrough.headers });
		}

		const model: string = body.model ?? "unknown";
		const fam = familyOf(model);
		const injection = ensureCap(path, body);
		if (INCLUDE_USAGE && body.stream && path === "/v1/chat/completions") {
			body.stream_options = { include_usage: true, ...(body.stream_options ?? {}) };
		}

		const inEst = estimateInputTokens(body);
		const maxTok = injection.cap;
		const t0 = Date.now();

		let res: Reservation;
		try {
			res = await acquire(fam, inEst, maxTok);
		} catch {
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status: 429,
				waitMs: Date.now() - t0,
				attempts: 0,
				inEst,
				outRes: maxTok,
				fromBurst: false,
				stream: Boolean(body.stream),
				ms: Date.now() - t0,
				note: "local-gate-timeout",
			});
			return Response.json(
				{ error: { type: "rate_limit_error", message: "morph-governor: local budget wait exceeded" } },
				{ status: 429, headers: { "retry-after": String(Math.ceil(msToNextWindow() / 1000)) } },
			);
		}

		let usage: { inTok?: number; outTok?: number } = {};
		const finishRow = (status: number, attempt: Attempt, isStream: boolean, note?: string) => {
			settle(res, usage.inTok ?? null, usage.outTok ?? null);
			const seen = state[fam].serverSeen;
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status,
				waitMs: attempt.waitMs,
				attempts: attempt.attempts,
				inEst,
				inActual: usage.inTok,
				outRes: maxTok,
				outActual: usage.outTok,
				fromBurst: res.fromBurst,
				stream: isStream,
				ms: Date.now() - t0,
				serverInRemaining: seen?.inRemaining,
				serverOutRemaining: seen?.outRemaining,
				burst: seen?.burstState,
				holdMs: attempt.holdMs || undefined,
				upCode: attempt.upCode,
				upMsg: attempt.upMsg,
				codes: attempt.codes,
				note: note ?? (injection.injected ? "max_tokens-injected" : undefined),
			});
		};

		let attempt: Attempt;
		try {
			attempt = await callUpstream(fam, target, { method: "POST", headers, body: JSON.stringify(body) });
		} catch (err) {
			settle(res, null, null);
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status: 599,
				waitMs: Date.now() - t0,
				attempts: 1,
				inEst,
				outRes: maxTok,
				fromBurst: res.fromBurst,
				stream: Boolean(body.stream),
				ms: Date.now() - t0,
				note: String(err).slice(0, 200),
			});
			return Response.json({ error: { type: "upstream_error", message: String(err).slice(0, 300) } }, { status: 502 });
		}

		const upstreamHeaders = new Headers(attempt.response.headers);
		upstreamHeaders.delete("content-encoding");
		upstreamHeaders.delete("content-length");

		const isStream =
			Boolean(body.stream) || (attempt.response.headers.get("content-type") ?? "").includes("event-stream");

		if (!attempt.response.body) {
			finishRow(attempt.response.status, attempt, isStream, "empty-body");
			return new Response(null, { status: attempt.response.status, headers: upstreamHeaders });
		}

		if (isStream) {
			const streamBody = passThrough(
				attempt.response.body,
				u => {
					if (u.inTok !== undefined) usage.inTok = u.inTok;
					if (u.outTok !== undefined) usage.outTok = u.outTok;
				},
				() => finishRow(attempt.response.status, attempt, true),
			);
			// Drain our own wrapper into the response body while the ledger
			// settles from the wrapper's close handler.
			return new Response(streamBody, { status: attempt.response.status, headers: upstreamHeaders });
		}

		const text = await attempt.response.text();
		let parsed: any = null;
		try {
			parsed = JSON.parse(text);
		} catch {
			/* non-JSON body */
		}
		usage = usageFromJson(parsed);
		finishRow(attempt.response.status, attempt, false);
		return new Response(text, { status: attempt.response.status, headers: upstreamHeaders });
	},
});

console.log(`morph-governor listening on http://${HOST}:${server.port} -> ${UPSTREAM}`);
console.log(
	`limits: kimi ${LIMITS.kimi.inPerMin}/${LIMITS.kimi.outPerMin}, dsv4 ${LIMITS.dsv4.inPerMin}/${LIMITS.dsv4.outPerMin} tokens/min; default max_tokens ${DEFAULT_MAX_TOKENS}`,
);