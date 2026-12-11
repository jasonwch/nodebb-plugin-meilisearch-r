'use strict';

const defaults = {
	host: 'http://localhost:7700',
	apiKey: undefined,
	maxDocuments: undefined,
	rankingRules: [
		{ rule: 'words' },
		{ rule: 'typo' },
		{ rule: 'proximity' },
		{ rule: 'attribute' },
		{ rule: 'sort' },
		{ rule: 'exactness' },
	],
	stopWords: [],
	typoTolerance: 'on',
	typoToleranceMinWordSizeOneTypo: 5,
	typoToleranceMinWordSizeTwoTypos: 9,
	typoToleranceDisableOnWords: [],
	synonyms: [],
	healthCheckInterval: 60,
	searchMinTermLength: 2,
	globalChatSearchEnabled: 'on',
	semanticSearchEnabled: 'off',
	semanticSearchProvider: 'openAi',
	semanticSearchApiKey: undefined,
	semanticSearchModel: undefined,
	semanticSearchUrl: undefined,
	semanticSearchDimensions: undefined,
	semanticSearchRatio: 0.5,
	semanticSearchScoreThreshold: 0.2,
	semanticSearchRestRequest: undefined,
	semanticSearchRestResponse: undefined,
	// Deliberately NO defaults for the internal bookkeeping keys (indexed,
	// appliedEmbedders, lastReindexResult): they are not ACP form fields, so
	// setOnEmpty-seeding them into the main settings hash only re-created the
	// exact keys core 4.17.0+ deletes on every ACP save — each post-save boot then
	// re-seeded them with a non-quiet write (recurring "restart required" banner)
	// and re-planted stale values for the legacy-hash fallback. They live
	// exclusively in the state hash (lib/settings-json.js); readers treat their
	// absence as falsy until the first real write.
};

const breakingSettings = [
	'maxDocuments',
	'rankingRules',
	'stopWords',
	'typoTolerance',
	'typoToleranceMinWordSizeOneTypo',
	'typoToleranceMinWordSizeTwoTypos',
	'typoToleranceDisableOnWords',
	'typoToleranceDisableOnAttributes',
	'synonyms',
	'semanticSearchEnabled',
	'semanticSearchProvider',
	'semanticSearchApiKey',
	'semanticSearchModel',
	'semanticSearchUrl',
	'semanticSearchDimensions',
	'semanticSearchRestRequest',
	'semanticSearchRestResponse',
];

module.exports = { defaults, breakingSettings };
