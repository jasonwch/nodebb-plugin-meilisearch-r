'use strict';

// Credential redaction for log/alert paths.
//
// Background: M5 + C1 fix. Meilisearch task error messages and settings diff logs may
// echo the configured apiKey (e.g. "Unauthorized: key sk-abc123" or nested in JSON).
// Without redaction, these flow to:
//   - winston transports (stdout, logs/output.log, /admin/developer/logs)
//   - log aggregators (Loki/ELK/Datadog) which sit OUTSIDE the admin trust boundary
//   - admin ACP toasts (15s transient — already mitigated by Issue 2 admin-room filter)
//
// Strategy: dual-layer redaction
//   1. Pattern-based regex: catches known API key shapes (OpenAI sk-*, Bearer tokens)
//      even when we can't read the configured value (e.g. message logged before init)
//   2. Value-based substitution: reads semanticSearchApiKey from settings and string-
//      replaces any literal occurrence — catches custom REST tokens, future OpenAI
//      key formats, and exotic auth schemes that don't match the regex.
//
// Value-based redaction requires a settings.getOne DB read on first call; cached for
// 5 min so throttled error paths (notifyAdmins throttles 60s/key) incur ≤1 DB read/min.
//
// Rotation grace guarantee (narrowed, deliberate): the outgoing key is retained in
// memory on workers that (a) hold it cached — primed at boot by routes.js init or
// from prior use — and (b) either receive the rotation broadcast or observe the
// change on their next TTL refresh / generation-guarded read. A worker that
// RESTARTS mid-grace loses old-key coverage BY DESIGN: persisting a rotated-out
// credential just to keep masking it would re-store a secret the admin
// deliberately removed. Pattern-based masking (layer 1) remains the fallback.

const settings = nodebb.require('./src/meta/settings');
const { EMBEDDER_TASK_BG_TIMEOUT_MS } = require('./constants');

// Fields whose VALUES must never appear in winston diff logs (lib/settings.js isBreaking).
// Listed by ACP field name. semanticSearchUrl is intentionally NOT included — it's an
// internal hostname, not a credential, and admins need it for debugging connectivity.
const SECRET_SETTINGS = new Set([
	'semanticSearchApiKey',
	'semanticSearchRestRequest',
	'semanticSearchRestResponse',
]);

const REDACTION_PLACEHOLDER = '<redacted>';

// Patterns to catch common API key formats in free-form error strings.
// OpenAI keys: sk-*, sk-proj-*, sk-org-*, sk-svcacct-* — all start with "sk-"
// and are at least 20 chars long (real keys are 40+ but we redact aggressively at 20).
const KEY_PATTERNS = [
	/\bsk-[a-zA-Z0-9_-]{20,}\b/g,
	/\bBearer\s+[a-zA-Z0-9_-]{8,}\b/gi,
];

// Min length for value-based redaction — avoids replacing short strings that might
// legitimately appear in error messages (e.g. an apiKey of "ab" would corrupt many
// error strings). 8 chars is safely above any plausible short substring.
const MIN_VALUE_REDACT_LENGTH = 8;

// Cached configured semanticSearchApiKey to avoid hitting DB on every redact call.
// TTL ensures we pick up rotations within 5 min. Cached as the raw string value
// (or '' when no key configured) so we can distinguish "cached empty" from "not cached".
let _cachedApiKey = null;
let _cachedAt = 0;
const CACHE_TTL_MS = 5 * 60 * 1000;

// Rotation generation: bumped by rotateApiKey so an in-flight DB read that
// started BEFORE a rotation cannot write its (pre-rotation) result back over
// the primed value when it resumes. Observed in the sandbox: a fire-and-forget
// error-path redaction suspended at its getOne while a save persisted and the
// broadcast invalidated the cache — its continuation then restored the stale
// value with a fresh TTL, undoing the invalidation.
let _cacheGeneration = 0;

// Rotation grace: values of PREVIOUSLY configured keys, retained maskable for a
// window after a rotation. A rotation always involves two live secrets — the
// outgoing key can still be echoed by late error responses (delayed Meilisearch
// task failures surfaced by the embedder poller, in-flight 401s against the old
// config) exactly like the incoming one — so both stay masked during the window.
const _graceKeys = new Map(); // trimmed value -> expiresAt (ms)
// The window spans the embedder background poller's full verification ceiling
// (EMBEDDER_TASK_BG_TIMEOUT_MS) plus slack: delayed Meilisearch task failures
// surfaced by the poller — the most likely echo source for an outgoing key — can
// arrive up to that long after the rotation, and reattachPollers can reconcile
// them even later within the same worker's lifetime. A shorter window (this was
// 10 min) left late task-failure echoes unmasked.
const GRACE_TTL_MS = EMBEDDER_TASK_BG_TIMEOUT_MS + 5 * 60 * 1000;

function _liveGraceKeys(now) {
	const keys = [];
	for (const [value, expiresAt] of _graceKeys) {
		if (expiresAt <= now) {
			_graceKeys.delete(value);
		} else {
			keys.push(value);
		}
	}
	return keys;
}

// Returns every value that must be value-masked right now: the cached configured
// key plus any live rotation-grace entries. Primary semantics are unchanged
// (TTL-bounded DB-backed cache, '' = no key configured, no _cachedAt on the
// failure path so the next call retries immediately).
async function getCachedApiKeys(plugin) {
	const now = Date.now();
	if (_cachedApiKey === null || now - _cachedAt >= CACHE_TTL_MS) {
		const generation = _cacheGeneration;
		try {
			// A1 fix: trim the cached value to match the on-wire key (embedder.js get() trims
			// before sending to Meilisearch, so any echo in errors is the trimmed form).
			// Without this, a padded stored key (" sk-abc ") would defeat value-based redaction
			// when Meilisearch echoes the trimmed key ("sk-abc") in a 401 error.
			const value = ((await settings.getOne(plugin.id, 'semanticSearchApiKey')) || '').trim();
			if (generation === _cacheGeneration) {
				// Implicit rotation: the stored value changed without this worker seeing
				// the broadcast (missed pubsub message, or a rotation that landed while a
				// caller was suspended) — retain the outgoing cached value in the grace
				// window exactly as an explicit rotation would.
				if (_cachedApiKey && _cachedApiKey !== value) {
					_graceKeys.set(_cachedApiKey, Date.now() + GRACE_TTL_MS);
				}
				_cachedApiKey = value;
				_cachedAt = Date.now();
			}
			// else: a rotation primed the cache while this read was in flight —
			// discard the stale result, the primed value is already newer.
		} catch (e) {
			// A2 fix: don't set _cachedAt on the failure path — let the next call retry immediately
			// instead of cycling through the full 5-min TTL with a stale empty cache. Pattern-based
			// redaction still runs, so sk-* and Bearer-shaped keys stay protected during the blip.
			if (generation === _cacheGeneration) {
				_cachedApiKey = '';
			}
		}
	}
	// Collect grace AFTER the (possible) await above: a rotation that landed while
	// a caller was suspended inside the DB read has already moved the outgoing
	// key into grace — a pre-await snapshot would have missed it, and the
	// in-flight message would expose the outgoing key.
	const keys = _liveGraceKeys(Date.now());
	if (_cachedApiKey) {
		keys.push(_cachedApiKey);
	}
	return keys;
}

// Test-only hooks (exported for the test sandbox; not consumed by production code paths).
function _resetCache() {
	_cachedApiKey = null;
	_cachedAt = 0;
	_graceKeys.clear();
}

function _setCachedApiKey(value) {
	_cachedApiKey = (value || '').trim();
	_cachedAt = Date.now();
}

// Test-only: drop all grace entries as if their window had elapsed.
function _expireGrace() {
	_graceKeys.clear();
}

// Test-only observability: the cached primary, the retained grace entries, and
// a clock-backdating helper to force the refresh path deterministically.
function _getPrimary() {
	return _cachedApiKey;
}

function _getGraceState() {
	const now = Date.now();
	return _liveGraceKeys(now).map((value) => ({ value, expiresAt: _graceKeys.get(value) }));
}

function _ageCache(ms) {
	_cachedAt -= ms;
}

// Production hook: a new semanticSearchApiKey is being applied — called at the
// START of saveSettings() on the saving worker (before any async work, so every
// error path in that save redacts against the incoming key) and from the
// settings broadcast listener on peers (the payload carries the value, so no DB
// read is needed). Retains the outgoing cached value in the grace window and
// primes the incoming value immediately, so error echoes of EITHER key stay
// masked during the rotation. A cleared/empty incoming value keeps the grace
// on the outgoing key and lets the primary re-read from storage on next use.
function rotateApiKey(newValue) {
	// Total on programmatic input: a non-string payload value must never throw
	// into the filter:settings.set hook (this runs before saveSettings' try).
	const trimmed = String(newValue ?? '').trim();
	const now = Date.now();
	// Prune expired entries here (read paths prune on use, but a worker that
	// receives a rotation and then never redacts again would otherwise retain
	// dead entries — the outgoing key's value — resident in memory for the
	// window).
	_liveGraceKeys(now);
	if (_cachedApiKey && _cachedApiKey !== trimmed) {
		_graceKeys.set(_cachedApiKey, now + GRACE_TTL_MS);
	}
	if (trimmed) {
		_cachedApiKey = trimmed;
		_cachedAt = now;
	} else {
		// Cleared key: drop the primary (value AND timestamp) so the broadcast
		// self-delivery finds no outgoing value to re-insert into grace (which
		// would extend its expiry) and no stale "current" key keeps being served
		// — the grace entry made above is the outgoing key's only coverage.
		_cachedApiKey = '';
		_cachedAt = now;
	}
	// Invalidate any in-flight DB read started before this rotation: its
	// continuation must not write the pre-rotation result back over the
	// primed value (see the _cacheGeneration comment above).
	_cacheGeneration += 1;
}

// Production hook: warm the value-cache at worker boot (routes.js init) so a
// worker that has never redacted still holds the current key — a later
// rotation broadcast then has an outgoing value to retain in its grace window.
// Without this, a never-redacting worker's cache is empty at rotation time and
// the outgoing key gets no grace coverage on that worker.
async function primeRedactionCache(plugin) {
	await getCachedApiKeys(plugin);
}

// Redact known secret patterns + the configured apiKey value from a free-form string.
// Used by winston log calls and notifyAdmins payloads so credentials don't leak
// when Meilisearch echoes them in error messages.
//
// Returns the redacted string. If `plugin` is omitted, only pattern-based redaction
// runs (used in early-init paths before plugin object is fully wired).
async function redactSecrets(message, plugin) {
	if (typeof message !== 'string' || !message) return message;
	let redacted = message;

	// Layer 1: pattern-based — catches known formats even without DB access
	for (const pattern of KEY_PATTERNS) {
		redacted = redacted.replace(pattern, REDACTION_PLACEHOLDER);
	}

	// Layer 2: value-based — catches the exact configured apiKey regardless of
	// format. Masks every retained key value: the current configuration plus
	// rotation-grace entries, so echoes of either side of a rotation are covered.
	if (plugin) {
		const configuredKeys = await getCachedApiKeys(plugin);
		// Dedupe, then replace LONGEST FIRST: an outgoing key that is a PREFIX of
		// the incoming one (same provider, longer key) must not be replaced first
		// — the shorter replacement would fragment the longer secret and leak its
		// suffix. (Arbitrary non-prefix overlaps between two retained keys remain
		// a residual: sequential replacement cannot mask those fully.)
		const unique = [...new Set(configuredKeys)]
			.filter((key) => key && key.length >= MIN_VALUE_REDACT_LENGTH)
			.sort((a, b) => b.length - a.length);
		for (const configuredKey of unique) {
			// Escape regex special chars in the key (keys can contain +, /, = for base64)
			const escapedKey = configuredKey.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
			redacted = redacted.replace(new RegExp(escapedKey, 'g'), REDACTION_PLACEHOLDER);
		}
	}

	return redacted;
}

// Fix-1 completion helper: redact an error message for a log/alert path, with a
// placeholder (never the raw message) if redaction itself fails — the
// no-raw-fallback rule for Meilisearch request/task errors. redactSecrets is
// internally guarded, so the fallback is unreachable in practice; this mostly
// removes per-site boilerplate and makes the policy structural.
async function redactErrorText(message, plugin) {
	try {
		return await redactSecrets(message, plugin);
	} catch {
		return '<redaction failed>';
	}
}

// Whole-value redaction for winston diff logs (lib/settings.js isBreaking).
// Returns '<redacted>' for credential-bearing fields, JSON.stringify for others.
// Preserves the "did it change?" audit signal without leaking the credential value.
function redactSettingForLog(setting, value) {
	if (SECRET_SETTINGS.has(setting)) return REDACTION_PLACEHOLDER;
	return JSON.stringify(value);
}

module.exports = {
	redactSecrets,
	redactErrorText,
	redactSettingForLog,
	rotateApiKey,
	primeRedactionCache,
	SECRET_SETTINGS,
	REDACTION_PLACEHOLDER,
	// Test-only exports (not consumed by production code paths):
	_resetCache,
	_setCachedApiKey,
	_expireGrace,
	_getPrimary,
	_getGraceState,
	_ageCache,
};
