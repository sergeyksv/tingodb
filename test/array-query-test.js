var assert = require('assert');
var Db = require('../lib/main')({memStore: true}).Db;
var finder = new Db('array-query-test', {}).Finder;

function check(name, query, yes, no, modes) {
	(modes || ['native', 'native3']).forEach(function (mode) {
		it(name + ' (' + mode + ')', function () {
			var tree = finder.matcher(query);
			var match = new Function('obj', 'return ' + tree[mode]());
			yes.forEach(function (doc) { assert.strictEqual(match(doc), true); });
			no.forEach(function (doc) { assert.strictEqual(match(doc), false); });
		});
	});
}

describe('Array paths', function () {
	var first = { info: [{ ok: true }] };
	var later = { info: [{ ok: false }, { ok: true }] };
	check('selects a position', {'info.0.ok': true}, [first], [later, {info: []}]);
	check('compares a numeric position', {'dim.1': {$gt: 25}},
		[{dim: [14, 30]}], [{dim: [30, 14]}, {dim: [30]}]);
	check('continues past missing and false values', {'info.ok': true},
		[first, later, {info: [null, {}, {ok: true}]}], [{info: []}], ['native3']);
	check('retains zero', {'info.n': 0}, [{info: [{n: 0}]}], [{info: [{}]}], ['native3']);
	check('combines traversal and positions', {'groups.items.0': 'a'},
		[{groups: [{items: []}, {items: ['a']}]}], [{groups: [{items: ['b','a']}]}], ['native3']);
});

describe('$elemMatch', function () {
	check('requires one element to meet both bounds', {scores: {$elemMatch: {$gte: 80, $lt: 85}}},
		[{scores: [82, 90]}, {scores: [80]}],
		[{scores: [75, 88]}, {scores: [85]}, {scores: 82}, {scores: []}, {}]);
	check('keeps document conditions together', {rows: {$elemMatch: {x: 1, y: {$gt: 2}}}},
		[{rows: [null, {x: 1, y: 3}]}], [{rows: [{x: 1}, {y: 3}]}, {rows: {x: 1, y: 3}}]);
	check('handles nested fields', {'a.tags': {$elemMatch: {$eq: false}}},
		[{a: {tags: [false]}}], [{a: {tags: [true]}}, {}]);
	check('supports nested element predicates', {rows: {$elemMatch: {tags: {$elemMatch: {$eq: 0}}}}},
		[{rows: [{tags: [0]}]}], [{rows: [{tags: [1]}]}]);
});

describe('$in with regular expressions', function () {
	check('mixes literals and patterns', {name: {$in: [/^admin$/i, 'guest']}},
		[{name: 'Admin'}, {name: 'guest'}], [{name: 'administrator'}, {}, {name: 'Guest'}]);
	check('preserves escapes and flags', {name: {$in: [/^a\/b\.c$/gi]}},
		[{name: 'a/b.c'}, {name: 'A/B.C'}], [{name: 'a/bxc'}]);
	check('does not stringify non-strings', {name: {$in: [/^(42|null|undefined)$/]}},
		[{name: '42'}], [{name: 42}, {name: null}, {}]);
	check('matches array elements', {tags: {$in: [/^red/i, 'blue']}},
		[{tags: ['green', 'Red']}, {tags: ['blue']}], [{tags: ['green']}, {tags: []}], ['native3']);
	check('matches nothing for an empty list', {name: {$in: []}}, [], [{name: 'a'}, {}]);
	it('keeps exact lookups but skips the equality index for patterns', function () {
		assert.strictEqual(finder.matcher({name: {$in: ['guest']}})._ex('name'), 1);
		assert.strictEqual(finder.matcher({name: {$in: ['guest', /admin/]}})._ex('name'), 0);
	});
});
