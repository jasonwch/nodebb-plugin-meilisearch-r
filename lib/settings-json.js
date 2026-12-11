'use strict';

// Nested-object settings must survive NodeBB's Redis adapter, which stringifies
// every hash value: String({...}) => '[object Object]' (unparseable, and a strict-mode
// property write on that string throws), String(false) => 'false'. Mongo (BSON) and
// Postgres (JSONB) round-trip objects natively (F8). Normalizing to JSON strings on
// write + tolerant parsing on read gives identical, working behavior on every adapter.
//
// Migration tolerance: a Redis deployment upgraded from a pre-fix version has the
// unrecoverable '[object Object]' string stored — reads fall back to the provided
// default instead of throwing, and the next write re-persists usable JSON.
//
// ---------------------------------------------------------------------------
// State hash (4.17.0 wipe fix).
//
// Core 4.17.0's admin.settings.set socket now treats a settings-form save as the
// complete state of the hash: meta.settings.set(hash, values, false, clear=true)
// fires filter:settings.set, then DELETES `settings:<hash>` BEFORE writing the
// submitted form fields. Any key in that hash that is not an ACP form field is
// therefore erased on every Save. This plugin keeps three such bookkeeping keys:
//   indexed            — reindex completion flag (boot/host-change auto-reindex gate)
//   appliedEmbedders   — last embedder config pushed per index (blocks paid re-embedding)
//   lastReindexResult  — verification summary rendered in the ACP
//
// They now live in a separate hash, `settings:<id>:state`, which no ACP form ever
// targets, so the 4.17.0 wipe cannot touch them. This is equally valid on 4.16.x,
// where nothing wipes any hash — the keys just move house.
//
// Rollout/rollback safety:
//   - migrateLegacyState() (called once at init, before prepareSearch reads the
//     boot gate) copies any legacy values into the state hash; idempotent, and the
//     state hash always wins over a re-migration.
//   - Every read falls back to the legacy hash while the state hash lacks the key,
//     so first boot after upgrade works even without the migration copy, and a
//     plugin rollback to pre-fix code keeps working off the legacy copy until the
//     next migration (a rollback may cost one auto-reindex at worst — bounded and
//     self-healing, since the old code rewrites the legacy keys on its own).

const settings = nodebb.require('./src/meta/settings');

const STATE_HASH_SUFFIX = ':state';

// Bookkeeping keys owned by the state hash. Extend this list (and keep the ACP
// form free of them) if new non-form state is ever added.
const STATE_KEYS = ['indexed', 'appliedEmbedders', 'lastReindexResult'];

function stateHash(plugin) {
	return `${plugin.id}${STATE_HASH_SUFFIX}`;
}

// Raw (non-JSON) state read: state hash first, legacy main hash as fallback.
async function getStateSetting(plugin, key) {
	const value = await settings.getOne(stateHash(plugin), key);
	if (value !== null && value !== undefined) {
		return value;
	}
	return await settings.getOne(plugin.id, key);
}

// Raw state write. quiet=true keeps the ACP save handler (which only reacts to
// data.plugin === plugin.id && !data.quiet) out of the loop; the distinct hash
// name is a second guard.
async function setStateSetting(plugin, key, value) {
	await settings.set(stateHash(plugin), { [key]: String(value) }, true);
}

async function getJsonSetting(plugin, key, fallback) {
	const raw = await getStateSetting(plugin, key);
	if (raw === null || raw === undefined) {
		return fallback;
	}
	if (typeof raw === 'object') {
		return raw; // mongo/postgres native object
	}
	if (typeof raw === 'string') {
		try {
			const parsed = JSON.parse(raw);
			return (parsed && typeof parsed === 'object') ? parsed : fallback;
		} catch (err) {
			// legacy Redis '[object Object]' (or other unparsable legacy value)
			return fallback;
		}
	}
	return fallback;
}

async function setJsonSetting(plugin, key, value) {
	await settings.set(stateHash(plugin), { [key]: JSON.stringify(value) }, true);
}

// One-time (idempotent) copy of legacy state keys into the state hash. Call at
// init, BEFORE prepareSearch() reads the boot gate. Copies only keys the state
// hash lacks (state wins), normalizes objects to JSON strings (Redis-safe), and
// is a no-op on fresh installs and on every boot after the first post-upgrade one.
async function migrateLegacyState(plugin) {
	const copies = {};
	await Promise.all(STATE_KEYS.map(async (key) => {
		const [legacy, state] = await Promise.all([
			settings.getOne(plugin.id, key),
			settings.getOne(stateHash(plugin), key),
		]);
		if (legacy === null || legacy === undefined) {
			return; // nothing to copy
		}
		if (state !== null && state !== undefined) {
			return; // state hash wins over a stale legacy copy
		}
		copies[key] = typeof legacy === 'object' ? JSON.stringify(legacy) : String(legacy);
	}));
	if (Object.keys(copies).length) {
		await settings.set(stateHash(plugin), copies, true);
	}
}

module.exports = {
	getJsonSetting,
	setJsonSetting,
	getStateSetting,
	setStateSetting,
	migrateLegacyState,
};
