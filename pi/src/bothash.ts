// A lossless lexer for the parts of a Markdown reply that can be repaired.
type TokenKind = "word" | "number" | "space" | "punctuation" | "literal";
type Token = { kind: TokenKind; text: string; offset: number };

const LITERALS = new RegExp([
	/^ {0,3}(?<fence>`{3,}|~{3,})[^\n]*(?:\n|$)[\s\S]*?(?:^ {0,3}\k<fence>[`~]*[ \t]*(?=\r?$)|(?![\s\S]))/,
	/^ {0,3}>[^\n]*|^(?: {4}|\t)[^\n]*/,
	/(?<backticks>`+)[^`\n]*\k<backticks>(?!`)|`[^\n]*/,
	/"[^"\n]+"|“[^”\n]+”/,
	/!?\[[^\[\]\n]*\]\([^\n)]*\)|<[^<>\n]+>|(?:\b[\w+.-]+:\/\/|\bwww\.)[^\s<>]+/,
].map(({ source }) => source).join("|"), "gmu");
const ATOMS = /\p{L}[\p{L}\p{M}]*(?:['’][\p{L}\p{M}]+)*|\p{Nd}+(?:[.,:/–-]\p{Nd}+)*%?|\s+|[^\s]/gu;

export function* tokenizeBothash(text: string): Generator<Token> {
	let offset = 0;
	for (const literal of text.matchAll(LITERALS)) {
		yield* tokenizeProse(text.slice(offset, literal.index), offset);
		yield { kind: "literal", text: literal[0], offset: literal.index };
		offset = literal.index + literal[0].length;
	}
	yield* tokenizeProse(text.slice(offset), offset);
}

function* tokenizeProse(text: string, offset: number): Generator<Token> {
	for (const { 0: atom, index } of text.matchAll(ATOMS)) {
		const kind = /^\p{L}/u.test(atom) ? "word" : /^\p{Nd}/u.test(atom) ? "number" :
			/^\s/.test(atom) ? "space" : "punctuation";
		yield { kind, text: atom, offset: offset + index };
	}
}

// A misplaced space is recoverable when the adjoining words look like prose.
// Use positive evidence for count/unit contexts and leave ambiguous spellings alone.
const COUNT_VERBS = new Set("added checked completed contains covers executed failed found generated has have includes inspected measured passed ran recorded removed retained returned reviewed tested used validated verified".split(" "));
const COUNT_MODIFIERS = new Set("actual all and another at before between both each every expected final focused from last next of only or other over prior remaining same separate than the these those to total under with".split(" "));
const NUMBER_LABELS = new Set("epic graph receipt year".split(" "));
const COUNT_WORDS = new Set("activations adapters artifact artifacts attempts benchmarks branches builds calls cases changes checks claims commits components divisions errors events failures files frames hashes hours incidents issues items jobs line lines measurements minutes models modules output outputs packets pages pass paths percent plans probes records references requests results revisions row rows rules runs samples seconds sessions steps suites targets tasks tests tickets times tokens tools turns updates users violations warnings workers".split(" "));
const COUNT_DESCRIPTORS = new Set("accepted committed dirty existing failed generated open protected recorded retained scoped verified".split(" "));
const AFTER_COUNT = new Set("are did failed had has have is on passed remain remains returned was were".split(" "));
const UNIT_SUFFIXES = new Set("Hz kHz MHz GHz ms ns MiB GiB KiB MB GB KB mm cm km".split(" "));

const OPENING = /^[([*]$/;
const CLOSING = /^[)\]*.,:;!?]$/;

function countParts(tokens: Token[]): Token[] {
	let start = 0;
	let end = tokens.length;
	while (start < end && OPENING.test(tokens[start].text)) start++;
	while (end > start && CLOSING.test(tokens[end - 1].text)) end--;
	return tokens.slice(start, end);
}

function findSpaces(tokens: Token[], following: Token[], spaces: number[]) {
	const parts = countParts(tokens);
	const index = parts.findIndex((token) => token.kind === "number");
	if (index < 0) return;
	const count = parts[index];
	if (!/^\d{1,6}(?:[.,:/–-]\d{1,9})*%?$/.test(count.text)) return;

	const before = parts.slice(0, index);
	const after = parts.slice(index + 1);
	const currency = before.at(-1)?.text === "$" ? before.pop() : undefined;
	const clause = before.length === 2 && before[0].kind === "word" && /^[,;]$/.test(before[1].text);
	const left = clause ? undefined : before[0]?.text;
	const head = left?.toLowerCase();
	if ((!clause && before.length > 1) || (left && !/^[A-Z]?[a-z]+$/.test(left))) return;

	const compound = after[0]?.text === "-";
	const right = after[compound ? 1 : 0]?.text;
	if (after.length !== (right ? (compound ? 2 : 1) : 0)) return;
	const suffix = right?.toLowerCase();
	const knownUnit = right !== undefined && UNIT_SUFFIXES.has(right);
	const timeZone = right === "UTC" && /^\d{1,2}:\d{2}(?::\d{2})?$/.test(count.text);
	if (right && !knownUnit && !timeZone && !/^[a-z]+$/.test(right)) return;
	const nextParts = countParts(following);
	const next = nextParts[0]?.kind === "word" && (nextParts.length === 1 || /^[,;]$/.test(nextParts[1].text))
		? nextParts[0].text.toLowerCase() : "";
	const countContext = COUNT_WORDS.has(suffix ?? next) || AFTER_COUNT.has(suffix ?? next) ||
		(suffix !== undefined && COUNT_DESCRIPTORS.has(suffix) && COUNT_WORDS.has(next));
	const sentenceContext = next !== "" || /[.!?]$/.test(tokens.at(-1)!.text);
	const headIsProse = head !== undefined && (
		COUNT_VERBS.has(head) && (right ? countContext || knownUnit : sentenceContext) ||
		COUNT_MODIFIERS.has(head) && (countContext || knownUnit) ||
		NUMBER_LABELS.has(head) && (right ? timeZone : sentenceContext) ||
		head === "spend" && currency !== undefined
	);
	if (headIsProse || clause && countContext && next) spaces.push((currency ?? count).offset);
	if (right && !compound && ((timeZone && (head === undefined || headIsProse)) ||
		countContext &&
			(headIsProse || head === undefined && next !== ""))) {
		spaces.push(after[0].offset);
	}
}

export type BothashResult =
	| { severity: "clean"; text: string }
	| { severity: "mild"; text: string; spaces: number[] }
	| { severity: "extreme"; reason: "script" | "repetition" | "garbled" | "punctuation" | "capitalization" };

const LATIN = /\p{Script=Latin}/u;
const OTHER_LETTER = /(?=\p{L})\P{Script=Latin}/gu;

const PUNCTUATION_CHARS = /^(?:[\p{P}\p{Sm}\p{Sc}\p{Sk}]|\s)+$/u;
const PUNCTUATION_RUN = /[\p{P}\p{Sm}\p{Sc}\p{Sk}][\p{P}\p{Sm}\p{Sc}\p{Sk} \t]*/gu;
const HORIZONTAL_RULE = /^([-*_=])(?:[ \t]*\1){2,}$/;
const TABLE_DIVIDER = /^\|?[ \t]*:?-{3,}:?(?:[ \t]*\|[ \t]*:?-{3,}:?)*[ \t]*\|?$/;
const ASCII_BORDER = /^\+(?:[-=]+\+)+$/;

function punctuationNoise(text: string): boolean {
	let standaloneMarks = 0;
	for (const raw of text.split(/\r?\n/)) {
		const line = raw.trim();
		if (!line) continue;
		if (HORIZONTAL_RULE.test(line) || TABLE_DIVIDER.test(line) || ASCII_BORDER.test(line)) {
			standaloneMarks = 0;
			continue;
		}
		if (PUNCTUATION_CHARS.test(line)) {
			standaloneMarks += line.replace(/\s/g, "").length;
			if (standaloneMarks >= 24) return true;
			continue;
		}
		standaloneMarks = 0;
		for (const [run] of line.matchAll(PUNCTUATION_RUN)) {
			if (run.length >= 48 && run.replace(/[ \t]/g, "").length >= 48) return true;
		}
	}
	return false;
}

function capitalizationNoise(text: string): boolean {
	let previous = "";
	let repeats = 0;
	const spellings = new Set<string>();
	let scrambled = 0;
	for (const [word] of text.matchAll(/\b[A-Za-z]+\b/g)) {
		const lower = word.toLowerCase();
		if (lower !== previous) {
			previous = lower;
			repeats = 0;
			spellings.clear();
		}
		spellings.add(word);
		if (++repeats >= 8 && spellings.size >= 2) return true;
		if (word !== lower && word.length >= 16 && /^([a-z]{1,4})\1{7,}$/.test(lower)) return true;

		// Multiple adjacent case-scrambled words need independent evidence of garbling.
		// Ordinary title case, acronyms and readable alternating case are common in logs.
		const caseJumps = word.match(/[a-z][A-Z]/g)?.length ?? 0;
		const mixedGibberish = caseJumps >= 3 && /[bcdfghjklmnpqrstvwxz]{4,}/.test(lower);
		const uppercaseGibberish = /^[BCDFGHJKLMNPQRSTVWXZ]{7,}$/.test(word);
		scrambled = mixedGibberish || uppercaseGibberish ? scrambled + 1 : 0;
		if (scrambled >= 3) return true;
	}
	return false;
}

function lineNoise(text: string): "punctuation" | "capitalization" | undefined {
	if (text.length < 15) return;
	if (punctuationNoise(text)) return "punctuation";
	if (capitalizationNoise(text)) return "capitalization";
}

// Bare pairs of quotes or angle brackets can be part of a punctuation loop. Keep them
// in the candidate span while respecting prose quotes and Markdown code and links.
function protectsFromLineNoise(literal: string): boolean {
	if (/^[“"<]/.test(literal) && PUNCTUATION_CHARS.test(literal)) return false;
	return !/^[`~]+$/.test(literal.trim());
}

export function classifyBothash(text: string): BothashResult {
	const spaces: number[] = [];
	let previous: Token[] = [];
	let tokens: Token[] = [];
	let letters = 0;
	let otherLetters = 0;
	let mixedWords = 0;
	let replacements = 0;
	let words = 0;
	let garbledWords = 0;
	let lastWord = "";
	let repeats = 0;
	let longestRepeat = 0;
	let proseOffset = 0;

	function finishChunk() {
		findSpaces(previous, tokens, spaces);
		previous = tokens;
		tokens = [];
	}

	for (const token of tokenizeBothash(text)) {
		if (token.kind === "literal" && protectsFromLineNoise(token.text)) {
			const reason = lineNoise(text.slice(proseOffset, token.offset));
			if (reason) return { severity: "extreme", reason };
			proseOffset = token.offset + token.text.length;
		}
		if (token.kind === "space" || token.kind === "literal") {
			// Finish the last chunk on a literal or paragraph break as well.
			if (tokens.length) finishChunk();
			if (token.kind === "literal" || /\n[ \t\r]*\n/.test(token.text)) {
				finishChunk();
				lastWord = "";
				repeats = 0;
			}
			continue;
		}
		tokens.push(token);
		if (token.text === "�") replacements++;
		if (token.kind !== "word") continue;
		const word = token.text;
		const nonLatin = word.match(OTHER_LETTER)?.length ?? 0;
		otherLetters += nonLatin;
		letters += word.match(/\p{L}/gu)?.length ?? 0;
		if (nonLatin && LATIN.test(word)) mixedWords++;
		words++;
		if (/^[a-z]{5,}$/.test(word) && !/[aeiouy]/.test(word)) garbledWords++;
		const lower = word.toLowerCase();
		repeats = word.length >= 2 && lower === lastWord ? repeats + 1 : 1;
		lastWord = lower;
		longestRepeat = Math.max(repeats, longestRepeat);
	}
	const noise = lineNoise(text.slice(proseOffset));
	if (noise) return { severity: "extreme", reason: noise };
	finishChunk();
	finishChunk();

	if (mixedWords >= 3 || otherLetters >= 16 && otherLetters >= 0.7 * letters) {
		return { severity: "extreme", reason: "script" };
	}
	if (longestRepeat >= 12) return { severity: "extreme", reason: "repetition" };
	if (replacements >= 4 || garbledWords >= 5 && garbledWords >= 0.6 * words) {
		return { severity: "extreme", reason: "garbled" };
	}
	if (!spaces.length) return { severity: "clean", text };
	const repaired = spaces.map((offset, index) => text.slice(spaces[index - 1] ?? 0, offset));
	repaired.push(text.slice(spaces.at(-1)));
	return { severity: "mild", text: repaired.join(" "), spaces };
}
