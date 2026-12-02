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
 *  - an upstream 429 sets a family hold (quota) or backs off per-request (overload)
 *    and is retried internally;
 *  - response bytes are passed through unmodified, SSE included.
 */

import { appendFileSync, mkdirSync } from "node:fs";
import { dirname } from "node:path";

// ---------------------------------------------------------------- config

const env = Bun.env;

function envNum(name: string, fallback: number): number {
	const raw = env[name];
	if (raw === undefined || raw.trim() === "") return fallback;
	const n = Number(raw);
	return Number.isFinite(n) ? n : fallback;
}

const HOST = env.MORPH_GOVERNOR_HOST || "127.0.0.1";
const PORT = envNum("MORPH_GOVERNOR_PORT", 8322);
const UPSTREAM = (env.MORPH_UPSTREAM || "https://api.morphllm.com").replace(/\/$/, "");
const DEFAULT_MAX_TOKENS = Math.max(1, envNum("MORPH_GOVERNOR_DEFAULT_MAX_TOKENS", 16384));
const MAX_WAIT_MS = Math.max(0, envNum("MORPH_GOVERNOR_MAX_WAIT_MS", 600_000));
const MAX_RETRIES = Math.max(1, envNum("MORPH_GOVERNOR_RETRIES", 4));
const MAX_HOLD_MS = Math.max(250, envNum("MORPH_GOVERNOR_MAX_HOLD_MS", 20_000));
// A capacity overload ("service_overloaded") is upstream weather, not budget:
// observed bounded (seconds to minutes) and it is not budget, so it retries briefly and
// then gives the caller its 429 fast: the client's own fallback chain is the right
// response to a sustained overload, and a long hold here only delays it.
const QUOTA_CODES = new Set(["rate_limit_exceeded", "insufficient_quota", "quota_exceeded", "minute_limit_exceeded"]);
const OVERLOAD_CODES = new Set(["service_overloaded", "overloaded", "server_overloaded"]);
const OVERLOAD_RETRIES = Math.max(1, envNum("MORPH_GOVERNOR_OVERLOAD_RETRIES", 3));
const OVERLOAD_DEADLINE_MS = Math.max(0, envNum("MORPH_GOVERNOR_OVERLOAD_DEADLINE_MS", 25_000));
const DEFAULT_STATE_DIR =
	env.STATE_DIRECTORY?.split(":")[0] ||
	(env.XDG_STATE_HOME ? `${env.XDG_STATE_HOME}/morph-governor` : `${env.HOME ?? "."}/.local/state/morph-governor`);
const LOG_PATH = env.MORPH_GOVERNOR_LOG || `${DEFAULT_STATE_DIR}/requests.jsonl`;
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
	const over = JSON.parse(env.MORPH_GOVERNOR_LIMITS_JSON) as Record<string, Partial<Limits>>;
	const merged = structuredClone(DEFAULT_LIMITS);
	for (const fam of Object.keys(over)) {
		if (!(fam in merged)) throw new Error(`unknown family in MORPH_GOVERNOR_LIMITS_JSON: ${fam}`);
		const target = merged[fam as Family];
		Object.assign(target, over[fam]);
		target.refillMs = Math.max(1, target.refillMs);
	}
	return merged;
})();

const WINDOW_MS = Math.max(1, envNum("MORPH_GOVERNOR_WINDOW_MS", 60_000));

function familyOf(model: string): Family | null {
	const m = model.toLowerCase();
	// morph-kimik3 is an alias of morph-kimik31; all Kimi rows share one budget.
	if (m.includes("kimi")) return "kimi";
	if (m.includes("dsv4") || m.includes("deepseek")) return "dsv4";
	return null;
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

interface ServerSnapshot {
	window: number;
	atMs: number;
	inRemaining?: number;
	outRemaining?: number;
	burstInRemaining?: number;
	burstOutRemaining?: number;
	burstInState?: string;
	burstOutState?: string;
}

interface FamilyState {
	window: number;
	inUsed: number;
	outUsed: number;
	pending: number;
	burstIn: number;
	burstOut: number;
	burstLastMs: number;
	burstInActive: boolean;
	burstOutActive: boolean;
	holdUntil: number;
	serverSeen: { inRemaining?: number; outRemaining?: number; burstState?: string; burstOutState?: string } | null;
}

function currentWindow(now = Date.now()): number {
	return Math.floor(now / WINDOW_MS);
}

function msToNextWindow(now = Date.now()): number {
	return WINDOW_MS - (now % WINDOW_MS);
}

const initNow = Date.now();
const state: Record<Family, FamilyState> = {
	kimi: {
		window: currentWindow(initNow),
		inUsed: 0,
		outUsed: 0,
		pending: 0,
		burstIn: LIMITS.kimi.burstIn,
		burstOut: LIMITS.kimi.burstOut,
		burstLastMs: initNow,
		burstInActive: false,
		burstOutActive: false,
		holdUntil: 0,
		serverSeen: null,
	},
	dsv4: {
		window: currentWindow(initNow),
		inUsed: 0,
		outUsed: 0,
		pending: 0,
		burstIn: LIMITS.dsv4.burstIn,
		burstOut: LIMITS.dsv4.burstOut,
		burstLastMs: initNow,
		burstInActive: false,
		burstOutActive: false,
		holdUntil: 0,
		serverSeen: null,
	},
};

const waiters: Record<Family, Set<() => void>> = {
	kimi: new Set(),
	dsv4: new Set(),
};

function notifyWaiters(fam: Family): void {
	if (waiters[fam].size === 0) return;
	const list = [...waiters[fam]];
	waiters[fam].clear();
	for (const wake of list) wake();
}

function abortError(signal?: AbortSignal): Error {
	const reason = signal?.reason;
	if (reason instanceof Error) return reason;
	return new DOMException(typeof reason === "string" ? reason : "Aborted", "AbortError");
}

function sleep(ms: number, signal?: AbortSignal, wakeSet?: Set<() => void>): Promise<void> {
	const delay = Math.max(0, ms);
	if (signal?.aborted) return Promise.reject(abortError(signal));
	return new Promise((resolve, reject) => {
		const cleanup = () => {
			clearTimeout(timer);
			wakeSet?.delete(onWake);
			signal?.removeEventListener("abort", onAbort);
		};
		const onWake = () => {
			cleanup();
			resolve();
		};
		const onAbort = () => {
			cleanup();
			reject(abortError(signal));
		};
		const timer = setTimeout(onWake, delay);
		wakeSet?.add(onWake);
		signal?.addEventListener("abort", onAbort, { once: true });
	});
}

const EPS = 1e-6;

/** Roll the calendar minute and refill the burst reserve at its linear rate. */
function roll(fam: Family, now = Date.now()): FamilyState {
	const st = state[fam];
	const lim = LIMITS[fam];
	const win = currentWindow(now);
	if (st.window !== win) {
		st.window = win;
		st.inUsed = 0;
		st.outUsed = 0;
	}
	const elapsed = Math.max(0, now - st.burstLastMs);
	if (elapsed > 0) {
		st.burstIn = Math.min(lim.burstIn, st.burstIn + (lim.burstIn / lim.refillMs) * elapsed);
		st.burstOut = Math.min(lim.burstOut, st.burstOut + (lim.burstOut / lim.refillMs) * elapsed);
		st.burstLastMs = now;
	}
	if (st.burstIn >= lim.burstIn - EPS || st.burstIn <= EPS) st.burstInActive = false;
	if (st.burstOut >= lim.burstOut - EPS || st.burstOut <= EPS) st.burstOutActive = false;
	return st;
}

/**
 * A burst may start only while the reserve is full (Morph's rule); once
 * started it keeps drawing until spent, then refills linearly without
 * admitting new burst draws until full again.
 */
function burstCapacity(st: FamilyState, lim: Limits): { in: number; out: number } {
	const inReady = st.burstInActive || (lim.burstIn > 0 && st.burstIn >= lim.burstIn - EPS);
	const outReady = st.burstOutActive || (lim.burstOut > 0 && st.burstOut >= lim.burstOut - EPS);
	return {
		in: inReady ? st.burstIn : 0,
		out: outReady ? st.burstOut : 0,
	};
}

// ---------------------------------------------------------------- token estimate

const BASE64_IMAGE_CHARS = 6400; // ~1600 tokens per inline image instead of counting raw base64 bytes

/**
 * Rough uncached-input estimate, overcharged on purpose for prefixes Morph
 * serves from cache (cached input does not count against the limit). The ledger
 * is corrected from the server's own headers and from response usage.
 */
function estimateInputTokens(body: any): number {
	let chars = 0;
	const replacer = function (this: any, key: string, val: unknown): unknown {
		if (typeof val === "string") {
			if (val.startsWith("data:") && val.includes(";base64,")) {
				chars += BASE64_IMAGE_CHARS;
				return "";
			}
			if (key === "data" && this?.type === "base64" && val.length > BASE64_IMAGE_CHARS) {
				chars += BASE64_IMAGE_CHARS;
				return "";
			}
		}
		return val;
	};
	const push = (v: unknown) => {
		if (typeof v === "string") {
			chars += v.startsWith("data:") && v.includes(";base64,") ? BASE64_IMAGE_CHARS : v.length;
		} else if (Array.isArray(v)) {
			for (const x of v) push(x);
		} else if (v && typeof v === "object") {
			chars += JSON.stringify(v, replacer).length;
		}
	};
	push(body.messages);
	push(body.input);
	push(body.system);
	push(body.tools);
	push(body.instructions);
	return Math.max(1, Math.ceil(chars / 4));
}

// ---------------------------------------------------------------- gate

async function acquire(fam: Family, inTok: number, outRes: number, signal?: AbortSignal): Promise<Reservation> {
	const lim = LIMITS[fam];
	if (signal?.aborted) throw abortError(signal);
	// A request exceeding a full minute plus full burst reserve can never fit.
	if (inTok > lim.inPerMin + lim.burstIn || outRes > lim.outPerMin + lim.burstOut) {
		throw Object.assign(new Error("governor wait deadline exceeded"), { status: 429 });
	}
	const deadline = Date.now() + MAX_WAIT_MS;
	for (;;) {
		if (signal?.aborted) throw abortError(signal);
		const now = Date.now();
		const st = roll(fam, now);
		if (st.holdUntil > now) {
			if (now >= deadline) throw Object.assign(new Error("governor wait deadline exceeded"), { status: 429 });
			await sleep(Math.min(st.holdUntil - now, msToNextWindow(now) + 25, deadline - now), signal);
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
			if (burstInTok > 0) {
				st.burstIn = Math.max(0, st.burstIn - burstInTok);
				st.burstInActive = st.burstIn > EPS;
			}
			if (burstOutTok > 0) {
				st.burstOut = Math.max(0, st.burstOut - burstOutTok);
				st.burstOutActive = st.burstOut > EPS;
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
		if (now >= deadline) throw Object.assign(new Error("governor wait deadline exceeded"), { status: 429 });
		await sleep(Math.min(msToNextWindow(now) + 25, deadline - now), signal, waiters[fam]);
	}
}

function chargeAxis(
	actual: number,
	limitPerMin: number,
	burstLimit: number,
	reservedMinute: number,
	sameBilledWindow: boolean,
	used: number,
	burst: number,
	burstActive: boolean,
): { used: number; burst: number; burstActive: boolean } {
	if (actual <= 0) return { used, burst, burstActive };
	if (sameBilledWindow) {
		const rem = Math.max(0, limitPerMin - used);
		const fromMin = Math.min(actual, rem);
		used += fromMin;
		const over = actual - fromMin;
		if (over > 0) {
			const canBurst = burstActive || (burstLimit > 0 && burst >= burstLimit - EPS);
			if (canBurst && burst > 0) {
				const fromBurst = Math.min(over, burst);
				burst = Math.max(0, burst - fromBurst);
				burstActive = burst > EPS && burst < burstLimit - EPS;
				used += over - fromBurst;
			} else {
				used += over;
			}
		}
		return { used, burst, burstActive };
	}
	// Billed window already rolled away: only retain burst tokens actually drawn.
	const burstActual = Math.max(0, actual - reservedMinute);
	if (burstActual > 0 && burst > 0) {
		const fromBurst = Math.min(burstActual, burst);
		burst = Math.max(0, burst - fromBurst);
		burstActive = burst > EPS && burst < burstLimit - EPS;
	}
	return { used, burst, burstActive };
}

/**
 * Replace the reservation with actual usage. Reverses the original reservation
 * first, then charges actuals minute-first and burst-second (accounting for
 * both over- and under-estimates and cross-window retries).
 */
function settle(
	res: Reservation,
	actualIn: number | null,
	actualOut: number | null,
	billedWindow = res.window,
): void {
	if (res.settled) return;
	res.settled = true;
	const st = roll(res.family);
	const lim = LIMITS[res.family];
	st.pending = Math.max(0, st.pending - 1);

	// Step 1: reverse original reservation (keep burst unclamped until Step 2 so
	// linear refill accrued while this request was in flight is not clipped).
	if (st.window === res.window) {
		st.inUsed = Math.max(0, st.inUsed - res.minuteIn);
		st.outUsed = Math.max(0, st.outUsed - res.minuteOut);
	}
	const restoredBurstIn = res.burstIn > 0 ? st.burstIn + res.burstIn : st.burstIn;
	const restoredBurstInActive =
		res.burstIn > 0 ? restoredBurstIn > EPS && restoredBurstIn < lim.burstIn - EPS : st.burstInActive;
	const restoredBurstOut = res.burstOut > 0 ? st.burstOut + res.burstOut : st.burstOut;
	const restoredBurstOutActive =
		res.burstOut > 0 ? restoredBurstOut > EPS && restoredBurstOut < lim.burstOut - EPS : st.burstOutActive;

	// Step 2: apply actual usage in the window where upstream billed it.
	const actualInTok = Math.max(0, actualIn ?? res.inTok);
	const actualOutTok = Math.max(0, actualOut ?? res.outReserved);
	const sameBilledWindow = st.window === billedWindow;

	const inRes = chargeAxis(
		actualInTok,
		lim.inPerMin,
		lim.burstIn,
		res.minuteIn,
		sameBilledWindow,
		st.inUsed,
		restoredBurstIn,
		restoredBurstInActive,
	);
	st.inUsed = inRes.used;
	st.burstIn = Math.min(lim.burstIn, Math.max(0, inRes.burst));
	st.burstInActive = st.burstIn > EPS && st.burstIn < lim.burstIn - EPS ? inRes.burstActive : false;

	const outRes = chargeAxis(
		actualOutTok,
		lim.outPerMin,
		lim.burstOut,
		res.minuteOut,
		sameBilledWindow,
		st.outUsed,
		restoredBurstOut,
		restoredBurstOutActive,
	);
	st.outUsed = outRes.used;
	st.burstOut = Math.min(lim.burstOut, Math.max(0, outRes.burst));
	st.burstOutActive = st.burstOut > EPS && st.burstOut < lim.burstOut - EPS ? outRes.burstActive : false;

	notifyWaiters(res.family);
}

// ---------------------------------------------------------------- header resync

function numHeader(h: Headers, name: string): number | undefined {
	const raw = h.get(name);
	if (raw === null || raw.trim() === "") return undefined;
	const n = Number(raw);
	return Number.isFinite(n) ? n : undefined;
}

function parseServerHeaders(h: Headers, now = Date.now()): ServerSnapshot | null {
	const inRemaining = numHeader(h, "x-morph-ultra-uncached-input-remaining");
	const outRemaining = numHeader(h, "x-morph-ultra-output-remaining");
	const burstInRemaining = numHeader(h, "x-morph-ultra-uncached-input-burst-remaining");
	const burstOutRemaining = numHeader(h, "x-morph-ultra-output-burst-remaining");
	const burstInState = h.get("x-morph-ultra-uncached-input-burst")?.trim() || undefined;
	const burstOutState = h.get("x-morph-ultra-output-burst")?.trim() || undefined;
	if (
		inRemaining === undefined &&
		outRemaining === undefined &&
		burstInRemaining === undefined &&
		burstOutRemaining === undefined &&
		burstInState === undefined &&
		burstOutState === undefined
	) {
		return null;
	}
	return {
		window: currentWindow(now),
		atMs: now,
		inRemaining,
		outRemaining,
		burstInRemaining,
		burstOutRemaining,
		burstInState,
		burstOutState,
	};
}

function recordServerSeen(fam: Family, snap: ServerSnapshot | null): void {
	if (!snap) return;
	state[fam].serverSeen = {
		inRemaining: snap.inRemaining,
		outRemaining: snap.outRemaining,
		burstState: snap.burstInState,
		...(snap.burstOutState ? { burstOutState: snap.burstOutState } : {}),
	};
}

function syncBurstActive(stateName: string | undefined, value: number, limit: number, current: boolean): boolean {
	if (stateName === "active") return value > EPS && value < limit - EPS;
	if (stateName === "ready" || stateName === "refilling") return false;
	if (value <= EPS || value >= limit - EPS) return false;
	return current;
}

/**
 * Reconcile local counters with the server's authoritative x-morph-ultra-*
 * headers. Must be called AFTER settle() so st.pending reflects only OTHER
 * in-flight requests; when st.pending === 0, server arithmetic wins.
 */
function applyServerSync(
	fam: Family,
	snap: ServerSnapshot | null,
	streamUnusedOut = 0,
): void {
	if (!snap) return;
	const now = Date.now();
	const st = roll(fam, now);
	if (st.pending !== 0) return;

	const lim = LIMITS[fam];
	const serverBurstOutUsed =
		snap.burstOutRemaining !== undefined ? Math.max(0, lim.burstOut - snap.burstOutRemaining) : 0;
	const burstRefund = Math.min(streamUnusedOut, serverBurstOutUsed);
	const minRefund = Math.max(0, streamUnusedOut - burstRefund);

	if (snap.window === st.window) {
		if (snap.inRemaining !== undefined) st.inUsed = Math.max(0, lim.inPerMin - snap.inRemaining);
		if (snap.outRemaining !== undefined) st.outUsed = Math.max(0, lim.outPerMin - snap.outRemaining - minRefund);
	}

	const elapsed = Math.max(0, now - snap.atMs);
	if (snap.burstInRemaining !== undefined) {
		const refilled = (lim.burstIn / lim.refillMs) * elapsed;
		st.burstIn = Math.min(lim.burstIn, Math.max(0, snap.burstInRemaining + refilled));
		st.burstLastMs = now;
	}
	if (snap.burstOutRemaining !== undefined) {
		const refilled = (lim.burstOut / lim.refillMs) * elapsed;
		st.burstOut = Math.min(lim.burstOut, Math.max(0, snap.burstOutRemaining + burstRefund + refilled));
		st.burstLastMs = now;
	}
	if (snap.burstInState !== undefined || snap.burstInRemaining !== undefined) {
		st.burstInActive = syncBurstActive(snap.burstInState, st.burstIn, lim.burstIn, st.burstInActive);
	}
	if (snap.burstOutState !== undefined || snap.burstOutRemaining !== undefined) {
		st.burstOutActive = syncBurstActive(snap.burstOutState, st.burstOut, lim.burstOut, st.burstOutActive);
	}

	notifyWaiters(fam);
}

function parseRetryAfter(h: Headers): number | undefined {
	const raw = h.get("retry-after");
	if (raw === null || raw.trim() === "") return undefined;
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
	upstreamMs?: number;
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
	codes?: string[];
	note?: string;
}

try {
	mkdirSync(dirname(LOG_PATH), { recursive: true });
} catch {
	/* logging must never prevent startup */
}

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

function finiteNonNeg(v: unknown): number | undefined {
	return typeof v === "number" && Number.isFinite(v) ? Math.max(0, v) : undefined;
}

function usageFromJson(obj: any): { inTok?: number; outTok?: number } {
	const u = obj?.usage ?? obj?.message?.usage ?? obj?.response?.usage;
	if (!u || typeof u !== "object") return {};

	let inTok: number | undefined;
	const explicitUncached = finiteNonNeg(u.uncached_input_tokens);
	if (explicitUncached !== undefined) {
		inTok = explicitUncached;
	} else {
		const prompt = finiteNonNeg(u.prompt_tokens);
		if (prompt !== undefined) {
			const cached = finiteNonNeg(u.prompt_tokens_details?.cached_tokens) ?? 0;
			inTok = Math.max(0, prompt - cached);
		} else {
			const input = finiteNonNeg(u.input_tokens);
			if (input !== undefined) {
				const cached = finiteNonNeg(u.input_tokens_details?.cached_tokens) ?? 0;
				const cacheCreate = finiteNonNeg(u.cache_creation_input_tokens) ?? 0;
				inTok = Math.max(0, input - cached + cacheCreate);
			}
		}
	}

	const outTok = finiteNonNeg(u.completion_tokens ?? u.output_tokens);
	return { inTok, outTok };
}

// ---------------------------------------------------------------- upstream call

interface Attempt {
	response: Response;
	upstreamMs: number;
	attempts: number;
	holdMs: number;
	upCode?: string;
	upMsg?: string;
	codes?: string[];
	serverSnap: ServerSnapshot | null;
	billedWindow: number;
}

function isOverload429(code: string | undefined, errMsg: string, snap: ServerSnapshot | null): boolean {
	if (OVERLOAD_CODES.has(code ?? "")) return true;
	if (QUOTA_CODES.has(code ?? "")) return false;
	if (/minute limit|quota|rate.?limit/i.test(errMsg)) return false;
	if (snap) {
		const inExhausted =
			snap.inRemaining === 0 && (snap.burstInState === "refilling" || snap.burstInRemaining === 0);
		const outExhausted =
			snap.outRemaining === 0 && (snap.burstOutState === "refilling" || snap.burstOutRemaining === 0);
		if (inExhausted || outExhausted) return false;
	}
	return true;
}

async function callUpstream(fam: Family, url: string, init: RequestInit, signal?: AbortSignal): Promise<Attempt> {
	let upstreamMs = 0;
	let holdMs = 0;
	let holdCode: string | undefined;
	let holdMsg: string | undefined;
	const codes: string[] = [];
	let attemptsMade = 0;
	let last: Response | null = null;
	let lastSnap: ServerSnapshot | null = null;
	let billedWindow = currentWindow();
	const startedAt = Date.now();

	for (let attempt = 1; attempt <= Math.max(MAX_RETRIES, OVERLOAD_RETRIES); attempt++) {
		const t0 = Date.now();
		const response = await fetch(url, { ...init, signal });
		const respNow = Date.now();
		attemptsMade = attempt;
		upstreamMs += respNow - t0;
		billedWindow = currentWindow(respNow);
		const snap = parseServerHeaders(response.headers, respNow);
		if (snap) {
			lastSnap = snap;
			recordServerSeen(fam, snap);
		}
		if (response.status !== 429) {
			return {
				response,
				upstreamMs,
				attempts: attempt,
				holdMs,
				upCode: holdCode,
				upMsg: holdMsg,
				codes: codes.length ? codes : undefined,
				serverSnap: lastSnap,
				billedWindow,
			};
		}
		last = response;
		// Two different 429s wear the same status: a spent quota window (which
		// means the whole family must wait) and a transient capacity overload
		// ("service_overloaded"), which only this request should back off from.
		let code: string | undefined;
		let errMsg = "";
		let msgText = "";
		try {
			msgText = await response.clone().text();
			const parsed = JSON.parse(msgText);
			if (typeof parsed?.error?.code === "string") code = parsed.error.code;
			errMsg = typeof parsed?.error?.message === "string" ? parsed.error.message : msgText;
		} catch {
			errMsg = msgText;
		}
		holdCode = code;
		holdMsg = msgText.slice(0, 200);
		codes.push(code ?? `http429:${msgText.slice(0, 40)}`);

		const overload = isOverload429(code, errMsg, snap);
		const retryAfter = parseRetryAfter(response.headers) ?? Math.max(1000, msToNextWindow(respNow));
		let hold = Math.min(Math.max(retryAfter, 250), MAX_HOLD_MS);
		if (!overload) {
			const nowAfter = Date.now();
			state[fam].holdUntil = Math.max(state[fam].holdUntil, nowAfter + hold);
			hold = Math.min(Math.max(hold, state[fam].holdUntil - nowAfter), MAX_HOLD_MS);
		}

		const exhausted = overload
			? attempt >= OVERLOAD_RETRIES || Date.now() - startedAt + hold > OVERLOAD_DEADLINE_MS
			: attempt >= MAX_RETRIES;
		if (exhausted) break;

		holdMs += hold;
		await response.body?.cancel();
		await sleep(hold, signal);
	}
	return {
		response: last ?? new Response("upstream 429", { status: 429 }),
		upstreamMs,
		attempts: attemptsMade,
		holdMs,
		upCode: holdCode,
		upMsg: holdMsg,
		codes: codes.length ? codes : undefined,
		serverSnap: lastSnap,
		billedWindow,
	};
}

// ---------------------------------------------------------------- streaming passthrough

const MAX_SSE_LINE_CHARS = 16 * 1024 * 1024; // ponytail: 16 MiB cap prevents OOM on un-newlined streams while preserving large SSE frames (e.g. response.completed); switch to streaming JSON parser if larger frames appear

/**
 * Passes SSE bytes through untouched with backpressure while sniffing `usage`
 * from data frames. Cancels the upstream reader on client disconnect and fires
 * onDone exactly once.
 */
function passThrough(
	stream: ReadableStream<Uint8Array>,
	onUsage: (u: { inTok?: number; outTok?: number }) => void,
	onDone: () => void,
	signal?: AbortSignal,
): ReadableStream<Uint8Array> {
	const decoder = new TextDecoder();
	const reader = stream.getReader();
	let buf = "";
	let dropLine = false;
	let done = false;

	const parseLine = (rawLine: string) => {
		const line = rawLine.trim();
		if (!line.startsWith("data:")) return;
		const payload = line.slice(5).trim();
		if (payload === "[DONE]" || !payload.startsWith("{")) return;
		if (!payload.includes("usage")) return;
		try {
			const u = usageFromJson(JSON.parse(payload));
			if (u.inTok !== undefined || u.outTok !== undefined) onUsage(u);
		} catch {
			/* partial frame, ignore */
		}
	};

	const feed = (text: string, flush = false) => {
		if (!text && !flush) return;
		let start = 0;
		for (;;) {
			const nl = text.indexOf("\n", start);
			if (nl < 0) break;
			if (dropLine) {
				dropLine = false;
			} else {
				const segment = text.slice(start, nl);
				parseLine(buf ? buf + segment : segment);
				buf = "";
			}
			start = nl + 1;
		}
		if (start < text.length && !dropLine) {
			const tail = text.slice(start);
			if (buf.length + tail.length > MAX_SSE_LINE_CHARS) {
				buf = "";
				dropLine = true;
			} else {
				buf += tail;
			}
		}
		if (flush) {
			if (!dropLine && buf.length > 0) parseLine(buf);
			buf = "";
			dropLine = false;
		}
	};

	const finish = () => {
		if (done) return;
		done = true;
		signal?.removeEventListener("abort", onAbort);
		onDone();
	};

	const onAbort = () => {
		reader.cancel(signal?.reason).catch(() => {});
		finish();
	};
	if (signal?.aborted) {
		onAbort();
	} else {
		signal?.addEventListener("abort", onAbort, { once: true });
	}

	return new ReadableStream<Uint8Array>({
		async pull(controller) {
			try {
				const { done: eof, value } = await reader.read();
				if (eof) {
					feed(decoder.decode(), true);
					try {
						controller.close();
					} catch {
						/* already closed */
					}
					finish();
					return;
				}
				controller.enqueue(value);
				feed(decoder.decode(value, { stream: true }));
			} catch (err) {
				try {
					controller.error(err);
				} catch {
					/* already closed */
				}
				finish();
			}
		},
		async cancel(reason) {
			try {
				await reader.cancel(reason);
			} catch {
				/* upstream already closed */
			} finally {
				finish();
			}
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
	const now = Date.now();
	const out: Record<string, unknown> = { now: new Date(now).toISOString(), upstream: UPSTREAM, defaultMaxTokens: DEFAULT_MAX_TOKENS };
	for (const fam of ["kimi", "dsv4"] as Family[]) {
		const st = roll(fam, now);
		const lim = LIMITS[fam];
		out[fam] = {
			window: st.window,
			windowResetsInMs: msToNextWindow(now),
			inputUsed: Math.round(st.inUsed),
			inputLimit: lim.inPerMin,
			outputUsed: Math.round(st.outUsed),
			outputLimit: lim.outPerMin,
			burstInput: Math.round(st.burstIn),
			burstOutput: Math.round(st.burstOut),
			burstInputActive: st.burstInActive,
			burstOutputActive: st.burstOutActive,
			pending: st.pending,
			holdForMs: Math.max(0, st.holdUntil - now),
			serverSeen: st.serverSeen,
		};
	}
	out.recent = recent.slice(-20);
	return out;
}

async function passthroughFetch(target: string, init: RequestInit): Promise<Response> {
	try {
		const upstreamRes = await fetch(target, init);
		const h = new Headers(upstreamRes.headers);
		h.delete("content-encoding");
		h.delete("content-length");
		return new Response(upstreamRes.body, { status: upstreamRes.status, headers: h });
	} catch (err) {
		if (init.signal?.aborted) return new Response(null, { status: 499 });
		return Response.json({ error: { type: "upstream_error", message: String(err).slice(0, 300) } }, { status: 502 });
	}
}

const apiKey = env.MORPH_API_KEY ?? "";

const server = Bun.serve({
	hostname: HOST,
	port: PORT,
	idleTimeout: 255,
	async fetch(req, srv) {
		const url = new URL(req.url);
		const path = url.pathname;

		if (path === "/__governor/health") return Response.json({ ok: true, pid: process.pid, upstream: UPSTREAM });
		if (path === "/__governor/status") return Response.json(statusPayload());

		const target = UPSTREAM + path + url.search;
		const headers = new Headers(req.headers);
		headers.delete("host");
		headers.delete("content-length");
		if (!headers.get("authorization") && !headers.get("x-api-key") && apiKey) {
			headers.set("authorization", `Bearer ${apiKey}`);
		}

		if (!GOVERNED.has(path) || req.method !== "POST") {
			return passthroughFetch(target, {
				method: req.method,
				headers,
				body: req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer(),
				signal: req.signal,
			});
		}

		const raw = await req.text();
		let body: any;
		try {
			body = JSON.parse(raw);
		} catch {
			return passthroughFetch(target, { method: "POST", headers, body: raw, signal: req.signal });
		}
		if (!body || typeof body !== "object" || Array.isArray(body)) {
			return passthroughFetch(target, { method: "POST", headers, body: raw, signal: req.signal });
		}

		const model: string = typeof body.model === "string" && body.model.trim() !== "" ? body.model : "unknown";
		const fam = familyOf(model);
		if (fam === null) {
			return passthroughFetch(target, { method: "POST", headers, body: raw, signal: req.signal });
		}

		// Governed requests may wait up to MAX_WAIT_MS (default 600s) or stream slowly.
		srv.timeout(req, 0);

		const injection = ensureCap(path, body);
		if (INCLUDE_USAGE && body.stream && path === "/v1/chat/completions") {
			body.stream_options = { include_usage: true, ...(body.stream_options ?? {}) };
		}

		const inEst = estimateInputTokens(body);
		const maxTok = injection.cap;
		const t0 = Date.now();

		let res: Reservation;
		try {
			res = await acquire(fam, inEst, maxTok, req.signal);
		} catch {
			const elapsed = Date.now() - t0;
			if (req.signal.aborted) {
				log({
					t: new Date().toISOString(),
					model,
					family: fam,
					status: 499,
					waitMs: elapsed,
					attempts: 0,
					inEst,
					outRes: maxTok,
					fromBurst: false,
					stream: Boolean(body.stream),
					ms: elapsed,
					note: "client-aborted",
				});
				return new Response(null, { status: 499 });
			}
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status: 429,
				waitMs: elapsed,
				attempts: 0,
				inEst,
				outRes: maxTok,
				fromBurst: false,
				stream: Boolean(body.stream),
				ms: elapsed,
				note: "local-gate-timeout",
			});
			return Response.json(
				{ error: { type: "rate_limit_error", message: "morph-governor: local budget wait exceeded" } },
				{ status: 429, headers: { "retry-after": String(Math.max(1, Math.ceil(msToNextWindow() / 1000))) } },
			);
		}

		const queueWaitMs = Date.now() - t0;
		let usage: { inTok?: number; outTok?: number } = {};
		const finishRow = (status: number, attempt: Attempt, isStream: boolean, note?: string) => {
			const is2xx = status >= 200 && status < 300;
			const defaultTok = is2xx ? null : 0;
			settle(res, usage.inTok ?? defaultTok, usage.outTok ?? defaultTok, attempt.billedWindow);
			const streamUnusedOut =
				isStream && is2xx && usage.outTok !== undefined ? Math.max(0, res.outReserved - usage.outTok) : 0;
			applyServerSync(fam, attempt.serverSnap, streamUnusedOut);
			const seen = state[fam].serverSeen;
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status,
				waitMs: queueWaitMs,
				upstreamMs: attempt.upstreamMs,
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
			attempt = await callUpstream(fam, target, { method: "POST", headers, body: JSON.stringify(body) }, req.signal);
		} catch (err) {
			settle(res, 0, 0);
			const aborted = req.signal.aborted;
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status: aborted ? 499 : 599,
				waitMs: queueWaitMs,
				attempts: 1,
				inEst,
				outRes: maxTok,
				fromBurst: res.fromBurst,
				stream: Boolean(body.stream),
				ms: Date.now() - t0,
				note: aborted ? "client-aborted" : String(err).slice(0, 200),
			});
			if (aborted) return new Response(null, { status: 499 });
			return Response.json({ error: { type: "upstream_error", message: String(err).slice(0, 300) } }, { status: 502 });
		}

		const upstreamHeaders = new Headers(attempt.response.headers);
		upstreamHeaders.delete("content-encoding");
		upstreamHeaders.delete("content-length");

		const contentType = (attempt.response.headers.get("content-type") ?? "").toLowerCase();
		const isStream =
			contentType.includes("event-stream") ||
			(Boolean(body.stream) && attempt.response.ok && !contentType.includes("json"));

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
				req.signal,
			);
			return new Response(streamBody, { status: attempt.response.status, headers: upstreamHeaders });
		}

		let text: string;
		try {
			text = await attempt.response.text();
		} catch (err) {
			settle(res, 0, 0, attempt.billedWindow);
			applyServerSync(fam, attempt.serverSnap);
			const aborted = req.signal.aborted;
			log({
				t: new Date().toISOString(),
				model,
				family: fam,
				status: aborted ? 499 : 599,
				waitMs: queueWaitMs,
				upstreamMs: attempt.upstreamMs,
				attempts: attempt.attempts,
				inEst,
				outRes: maxTok,
				fromBurst: res.fromBurst,
				stream: false,
				ms: Date.now() - t0,
				note: aborted ? "client-aborted" : String(err).slice(0, 200),
			});
			if (aborted) return new Response(null, { status: 499 });
			return Response.json({ error: { type: "upstream_error", message: String(err).slice(0, 300) } }, { status: 502 });
		}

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
