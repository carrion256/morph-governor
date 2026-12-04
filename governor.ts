/**
 * morph-governor: a local, single-hop HTTP governor in front of api.morphllm.com.
 *
 * Why: Morph throttles per API key on continuous token buckets of uncached input
 * tokens and actual output tokens (plus 3x burst reserves refilling over 30m),
 * publishes the remaining budget in `x-morph-ultra-*` response headers, and
 * answers 429 with `Retry-After`. No client on this host reads those headers,
 * and every agent shares one key, so per-process retry across omp / hermes /
 * commander / redline stampedes the shared budget.
 *
 * Invariants:
 *  - one ledger per model family, continuously refilling at limit / WINDOW_MS,
 *    shared by all clients;
 *  - in-flight reservations are capped to a fraction of the per-minute bucket so
 *    large cached prompts (whose raw chars/4 exceeds the minute+burst ceiling)
 *    and large max_tokens caps (which Morph's outer 10M TPM gateway checks, not
 *    the Ultra output bucket) are never rejected or deadlocked locally;
 *  - max_tokens is always present: absent, Morph's outer gateway reserves the
 *    model's full 1,048,576-token context;
 *  - server-reported remaining (x-morph-ultra-*) is authoritative over local
 *    arithmetic whenever no other request is in flight (with actual output
 *    applied after headers, since Morph deducts completion_tokens post-header);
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
// Cap per-request in-flight reservation to a fraction of the base per-minute bucket.
// Morph Ultra bills only *uncached* input and *actual* completion tokens (not raw
// prompt chars/4 or max_tokens), and admits single requests whenever remaining > 0.
// Capping reservations prevents large cached agent prompts (e.g. 120k total / 1.5k
// uncached) and 16k max_tokens caps from deadlocking Kimi's 24,290/6,162 buckets.
const RESERVE_FRAC = Math.min(1, Math.max(0.01, envNum("MORPH_GOVERNOR_RESERVE_FRAC", 0.25)));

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
	inReserved: number;
	outReserved: number;
	settled: boolean;
	fromBurst: boolean;
}

interface ServerSnapshot {
	atMs: number;
	inRemaining?: number;
	outRemaining?: number;
	burstInRemaining?: number;
	burstOutRemaining?: number;
	burstInState?: string;
	burstOutState?: string;
}

interface FamilyState {
	inUsed: number;
	outUsed: number;
	inReserved: number;
	outReserved: number;
	pending: number;
	lastMs: number;
	burstIn: number;
	burstOut: number;
	burstInActive: boolean;
	burstOutActive: boolean;
	holdUntil: number;
	serverSeen: { inRemaining?: number; outRemaining?: number; burstState?: string; burstOutState?: string } | null;
}

const initNow = Date.now();
const state: Record<Family, FamilyState> = {
	kimi: {
		inUsed: 0,
		outUsed: 0,
		inReserved: 0,
		outReserved: 0,
		pending: 0,
		lastMs: initNow,
		burstIn: LIMITS.kimi.burstIn,
		burstOut: LIMITS.kimi.burstOut,
		burstInActive: false,
		burstOutActive: false,
		holdUntil: 0,
		serverSeen: null,
	},
	dsv4: {
		inUsed: 0,
		outUsed: 0,
		inReserved: 0,
		outReserved: 0,
		pending: 0,
		lastMs: initNow,
		burstIn: LIMITS.dsv4.burstIn,
		burstOut: LIMITS.dsv4.burstOut,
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

/** Refill the base token buckets (limit / WINDOW_MS) and burst reserves (burst / refillMs). */
function roll(fam: Family, now = Date.now()): FamilyState {
	const st = state[fam];
	const lim = LIMITS[fam];
	const elapsed = Math.max(0, now - st.lastMs);
	if (elapsed > 0) {
		st.inUsed = Math.max(0, st.inUsed - (lim.inPerMin / WINDOW_MS) * elapsed);
		st.outUsed = Math.max(0, st.outUsed - (lim.outPerMin / WINDOW_MS) * elapsed);
		st.burstIn = Math.min(lim.burstIn, st.burstIn + (lim.burstIn / lim.refillMs) * elapsed);
		st.burstOut = Math.min(lim.burstOut, st.burstOut + (lim.burstOut / lim.refillMs) * elapsed);
		st.lastMs = now;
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

function reserveAmount(est: number, limitPerMin: number): number {
	const cap = Math.max(1, Math.floor(limitPerMin * RESERVE_FRAC));
	return Math.max(1, Math.min(est, cap));
}

function msUntilBudget(st: FamilyState, lim: Limits, inNeed: number, outNeed: number): number {
	const cap = burstCapacity(st, lim);
	const availIn = Math.max(0, lim.inPerMin - st.inUsed) + cap.in - st.inReserved;
	const availOut = Math.max(0, lim.outPerMin - st.outUsed) + cap.out - st.outReserved;
	let waitIn = 0;
	if (inNeed > availIn) {
		const deficit = inNeed - availIn;
		const rateIn = lim.inPerMin / WINDOW_MS;
		waitIn = rateIn > 0 ? Math.ceil(deficit / rateIn) : WINDOW_MS;
		if (cap.in === 0 && lim.burstIn > 0) {
			const msToBurst = Math.ceil(Math.max(0, lim.burstIn - st.burstIn) / (lim.burstIn / lim.refillMs));
			if (msToBurst < waitIn) waitIn = msToBurst;
		}
	}
	let waitOut = 0;
	if (outNeed > availOut) {
		const deficit = outNeed - availOut;
		const rateOut = lim.outPerMin / WINDOW_MS;
		waitOut = rateOut > 0 ? Math.ceil(deficit / rateOut) : WINDOW_MS;
		if (cap.out === 0 && lim.burstOut > 0) {
			const msToBurst = Math.ceil(Math.max(0, lim.burstOut - st.burstOut) / (lim.burstOut / lim.refillMs));
			if (msToBurst < waitOut) waitOut = msToBurst;
		}
	}
	return Math.max(25, Math.min(WINDOW_MS, Math.max(waitIn, waitOut) + 25));
}

async function acquire(fam: Family, inEst: number, maxTok: number, signal?: AbortSignal): Promise<Reservation> {
	const lim = LIMITS[fam];
	if (signal?.aborted) throw abortError(signal);
	const inNeed = reserveAmount(inEst, lim.inPerMin);
	const outNeed = reserveAmount(maxTok, lim.outPerMin);
	const deadline = Date.now() + MAX_WAIT_MS;
	for (;;) {
		if (signal?.aborted) throw abortError(signal);
		const now = Date.now();
		const st = roll(fam, now);
		if (st.holdUntil > now) {
			if (now >= deadline) {
				throw Object.assign(new Error("governor wait deadline exceeded"), {
					status: 429,
					retryAfterMs: Math.max(1000, st.holdUntil - now),
				});
			}
			await sleep(Math.min(st.holdUntil - now, WINDOW_MS, deadline - now), signal);
			continue;
		}
		const baseRemIn = Math.max(0, lim.inPerMin - st.inUsed);
		const baseRemOut = Math.max(0, lim.outPerMin - st.outUsed);
		const cap = burstCapacity(st, lim);
		const availIn = baseRemIn + cap.in - st.inReserved;
		const availOut = baseRemOut + cap.out - st.outReserved;
		if (inNeed <= availIn && outNeed <= availOut) {
			const fromBurst =
				inNeed > Math.max(0, baseRemIn - st.inReserved) ||
				outNeed > Math.max(0, baseRemOut - st.outReserved);
			st.inReserved += inNeed;
			st.outReserved += outNeed;
			st.pending++;
			return {
				family: fam,
				inReserved: inNeed,
				outReserved: outNeed,
				settled: false,
				fromBurst,
			};
		}
		const waitMs = msUntilBudget(st, lim, inNeed, outNeed);
		if (now >= deadline) {
			throw Object.assign(new Error("governor wait deadline exceeded"), {
				status: 429,
				retryAfterMs: Math.max(1000, waitMs),
			});
		}
		await sleep(Math.min(waitMs, deadline - now), signal, waiters[fam]);
	}
}

function chargeAxis(
	actual: number,
	limitPerMin: number,
	burstLimit: number,
	used: number,
	burst: number,
	burstActive: boolean,
): { used: number; burst: number; burstActive: boolean; usedBurst: boolean } {
	if (actual <= 0) return { used, burst, burstActive, usedBurst: false };
	const rem = Math.max(0, limitPerMin - used);
	const fromBase = Math.min(actual, rem);
	used += fromBase;
	const over = actual - fromBase;
	let usedBurst = false;
	if (over > 0) {
		const canBurst = burstActive || (burstLimit > 0 && burst >= burstLimit - EPS);
		if (canBurst && burst > 0) {
			const fromBurst = Math.min(over, burst);
			burst = Math.max(0, burst - fromBurst);
			burstActive = burst > EPS && burst < burstLimit - EPS;
			usedBurst = fromBurst > 0;
		}
	}
	return { used: Math.min(limitPerMin, used), burst, burstActive, usedBurst };
}

/**
 * Release the in-flight reservation and charge actual usage to the base bucket
 * first and the burst reserve second.
 */
function settle(
	res: Reservation,
	actualIn: number | null,
	actualOut: number | null,
): { fromBurst: boolean } {
	if (res.settled) return { fromBurst: res.fromBurst };
	res.settled = true;
	const st = roll(res.family);
	const lim = LIMITS[res.family];
	st.pending = Math.max(0, st.pending - 1);
	st.inReserved = Math.max(0, st.inReserved - res.inReserved);
	st.outReserved = Math.max(0, st.outReserved - res.outReserved);

	const actualInTok = Math.max(0, actualIn ?? res.inReserved);
	const actualOutTok = Math.max(0, actualOut ?? res.outReserved);

	const inRes = chargeAxis(actualInTok, lim.inPerMin, lim.burstIn, st.inUsed, st.burstIn, st.burstInActive);
	st.inUsed = inRes.used;
	st.burstIn = Math.min(lim.burstIn, Math.max(0, inRes.burst));
	st.burstInActive = st.burstIn > EPS && st.burstIn < lim.burstIn - EPS ? inRes.burstActive : false;

	const outRes = chargeAxis(actualOutTok, lim.outPerMin, lim.burstOut, st.outUsed, st.burstOut, st.burstOutActive);
	st.outUsed = outRes.used;
	st.burstOut = Math.min(lim.burstOut, Math.max(0, outRes.burst));
	st.burstOutActive = st.burstOut > EPS && st.burstOut < lim.burstOut - EPS ? outRes.burstActive : false;

	res.fromBurst = inRes.usedBurst || outRes.usedBurst;
	notifyWaiters(res.family);
	return { fromBurst: res.fromBurst };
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
 *
 * Morph publishes x-morph-ultra-uncached-input-remaining AFTER deducting input
 * prefill, but publishes x-morph-ultra-output-remaining BEFORE deducting this
 * response's completion_tokens (on both streaming and non-streaming responses),
 * so postHeaderOut is charged after projecting the header snapshot to now.
 */
function applyServerSync(
	fam: Family,
	snap: ServerSnapshot | null,
	postHeaderOut = 0,
): void {
	if (!snap) return;
	const now = Date.now();
	const st = roll(fam, now);
	if (st.pending !== 0) return;

	const lim = LIMITS[fam];
	const elapsed = Math.max(0, now - snap.atMs);

	if (snap.inRemaining !== undefined) {
		const refilledIn = (lim.inPerMin / WINDOW_MS) * elapsed;
		const remInNow = Math.min(lim.inPerMin, Math.max(0, snap.inRemaining + refilledIn));
		st.inUsed = Math.max(0, lim.inPerMin - remInNow);
	}
	if (snap.burstInRemaining !== undefined) {
		const refilled = (lim.burstIn / lim.refillMs) * elapsed;
		st.burstIn = Math.min(lim.burstIn, Math.max(0, snap.burstInRemaining + refilled));
	}
	if (snap.burstInState !== undefined || snap.burstInRemaining !== undefined) {
		st.burstInActive = syncBurstActive(snap.burstInState, st.burstIn, lim.burstIn, st.burstInActive);
	}

	if (snap.outRemaining !== undefined) {
		const refilledOut = (lim.outPerMin / WINDOW_MS) * elapsed;
		const remOutNow = Math.min(lim.outPerMin, Math.max(0, snap.outRemaining + refilledOut));
		st.outUsed = Math.max(0, lim.outPerMin - remOutNow);
	}
	if (snap.burstOutRemaining !== undefined) {
		const refilled = (lim.burstOut / lim.refillMs) * elapsed;
		st.burstOut = Math.min(lim.burstOut, Math.max(0, snap.burstOutRemaining + refilled));
	}
	if (snap.burstOutState !== undefined || snap.burstOutRemaining !== undefined) {
		st.burstOutActive = syncBurstActive(snap.burstOutState, st.burstOut, lim.burstOut, st.burstOutActive);
	}
	if (postHeaderOut > 0 && (snap.outRemaining !== undefined || snap.burstOutRemaining !== undefined)) {
		const outRes = chargeAxis(postHeaderOut, lim.outPerMin, lim.burstOut, st.outUsed, st.burstOut, st.burstOutActive);
		st.outUsed = outRes.used;
		st.burstOut = Math.min(lim.burstOut, Math.max(0, outRes.burst));
		st.burstOutActive = st.burstOut > EPS && st.burstOut < lim.burstOut - EPS ? outRes.burstActive : false;
	}

	st.lastMs = now;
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
	const startedAt = Date.now();

	for (let attempt = 1; attempt <= Math.max(MAX_RETRIES, OVERLOAD_RETRIES); attempt++) {
		const t0 = Date.now();
		const response = await fetch(url, { ...init, signal });
		const respNow = Date.now();
		attemptsMade = attempt;
		upstreamMs += respNow - t0;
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
		const retryAfter = parseRetryAfter(response.headers) ?? Math.max(1000, Math.ceil(WINDOW_MS * RESERVE_FRAC));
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
	const out: Record<string, unknown> = {
		now: new Date(now).toISOString(),
		upstream: UPSTREAM,
		defaultMaxTokens: DEFAULT_MAX_TOKENS,
		reserveFrac: RESERVE_FRAC,
	};
	for (const fam of ["kimi", "dsv4"] as Family[]) {
		const st = roll(fam, now);
		const lim = LIMITS[fam];
		out[fam] = {
			inputUsed: Math.round(st.inUsed),
			inputReserved: Math.round(st.inReserved),
			inputLimit: lim.inPerMin,
			outputUsed: Math.round(st.outUsed),
			outputReserved: Math.round(st.outReserved),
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
		} catch (err) {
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
			const retryAfterMs =
				typeof (err as any)?.retryAfterMs === "number" && Number.isFinite((err as any).retryAfterMs)
					? (err as any).retryAfterMs
					: Math.max(1000, Math.ceil(WINDOW_MS * RESERVE_FRAC));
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
				{ status: 429, headers: { "retry-after": String(Math.max(1, Math.ceil(retryAfterMs / 1000))) } },
			);
		}

		const queueWaitMs = Date.now() - t0;
		let usage: { inTok?: number; outTok?: number } = {};
		const finishRow = (status: number, attempt: Attempt, isStream: boolean, note?: string) => {
			const is2xx = status >= 200 && status < 300;
			const defaultTok = is2xx ? null : 0;
			const settled = settle(res, usage.inTok ?? defaultTok, usage.outTok ?? defaultTok);
			const postHeaderOut = is2xx ? (usage.outTok ?? res.outReserved) : 0;
			applyServerSync(fam, attempt.serverSnap, postHeaderOut);
			const snap = attempt.serverSnap;
			const serverUsedBurst =
				(snap?.inRemaining === 0 && snap.burstInState === "active") ||
				(snap?.outRemaining === 0 && snap.burstOutState === "active");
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
				fromBurst: settled.fromBurst || serverUsedBurst,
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
			settle(res, 0, 0);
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
