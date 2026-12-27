package protocol

import (
	"slices"
	"strings"
)

// agentNames supplies the handles Orchestra assigns to agent mailboxes that
// arrive without an operator-chosen name. Harness-derived handles such as
// "codex1234" identify the harness at a glance but are awkward to reference in
// conversation, so the pool trades that signal — still reported separately by
// AgentMailbox.Harness — for names an operator can recall and type. No two
// entries share a consonant skeleton, which keeps near-homophones such as
// "jon" and "joan" out of the same hub.
var agentNames = []string{
	"abel", "adam", "agnes", "ahmed", "aiden", "alba", "alice", "alma",
	"amara", "amos", "andre", "anita", "anna", "arjun", "arthur", "asha",
	"astrid", "aurora", "ayla", "bashir", "beatrix", "bella", "benji", "bernard",
	"bianca", "birgit", "bjorn", "blake", "bonnie", "boris", "brandt", "brenda",
	"bruno", "caleb", "camila", "carlos", "carmen", "cecil", "celia", "cesar",
	"chandra", "chiara", "clara", "claudio", "clive", "colette", "conrad", "cosmo",
	"cyrus", "dagny", "dalia", "damien", "daniela", "dario", "davina", "denis",
	"diego", "dimitri", "dinah", "dolores", "dorian", "dulce", "duncan", "dusan",
	"edgar", "edith", "eduardo", "efrain", "eileen", "elias", "elmer", "emeka",
	"emilio", "emma", "enzo", "ernesto", "esme", "esther", "etienne", "eugenia",
	"eva", "ewan", "ezra", "fabian", "faris", "farrah", "fatima", "felix",
	"fenella", "fergus", "fiona", "flora", "florian", "frances", "frida", "gabriel",
	"gael", "galina", "garcia", "gareth", "gemma", "geraldo", "gideon", "gilda",
	"giselle", "gloria", "godfrey", "gordon", "greta", "gudrun", "gustav", "hamish",
	"hanna", "harriet", "haruki", "hassan", "hazel", "heidi", "helena", "henrik",
	"hilda", "hiroshi", "holly", "horace", "hugo", "huxley", "ibrahim", "idris",
	"ignacio", "imani", "ines", "ingrid", "irene", "isaac", "isabel", "ismael",
	"ivan", "jabir", "jacinta", "jade", "jamal", "jarek", "jasmine", "javier",
	"jeremy", "jesper", "joaquin", "jonas", "josefa", "juana", "judith", "jules",
	"kadir", "kaija", "kamal", "karim", "kasper", "katya", "kenji", "khalid",
	"kiara", "kiran", "klara", "knut", "kofi", "konrad", "krishna", "kurt",
	"larissa", "laszlo", "laura", "lazar", "leah", "leandro", "leif", "lidia",
	"lorcan", "lorenzo", "ludwig", "lukas", "mabel", "madhav", "magnus", "maia",
	"malik", "manon", "marcel", "margot", "mariam", "marius", "marlon", "martha",
	"marvin", "mathis", "matias", "maud", "maurice", "mehdi", "melina", "mercedes",
	"micah", "mirko", "mitra", "mohan", "monica", "morgan", "moses", "mukesh",
	"murat", "nadia", "nahum", "najib", "nalini", "naomi", "nasir", "nathan",
	"nerys", "nestor", "niamh", "nikolai", "noor", "norbert", "oleg", "oliver",
	"ophelia", "orla", "oscar", "osman", "otto", "pablo", "padma", "paloma",
	"pascal", "patrice", "paula", "pedro", "penelope", "percy", "petra", "philip",
	"pia", "pilar", "priya", "quentin", "quinn", "rachel", "radha", "rafael",
	"rainer", "raisa", "ramon", "raquel", "rashid", "rebecca", "regina", "remi",
	"renata", "reuben", "rhona", "ricardo", "rita", "roland", "rudolf", "rufus",
	"rukmini", "ruth", "saba", "sabine", "sadie", "salim", "samira", "sanjay",
	"saoirse", "sarah", "saul", "serena", "sergei", "shakira", "shanti", "shirin",
	"sigrid", "silas", "siobhan", "sofia", "solomon", "sonia", "stefan", "stella",
	"svetlana", "sylvia", "tabitha", "tadeo", "talia", "tamas", "tariq", "tatiana",
	"teodor", "teresa", "thea", "thomas", "tobias", "torsten", "ulises", "ulrich",
	"ursula", "valentin", "valeria", "vera", "veronica", "vicente", "victor", "vidya",
	"vihaan", "viktor", "vincent", "violet", "virgil", "wanda", "wei", "wilhelm",
	"willem", "wren", "xavier", "yara", "zahra", "zainab", "zeynep", "zinaida",
	"zoltan",
}

// AgentNames returns the pool of assignable agent names in a stable order.
func AgentNames() []string {
	return slices.Clone(agentNames)
}

// IsAgentPoolName reports whether a handle was drawn from the agent name pool,
// including one that took a numeric suffix to resolve a collision. Callers use
// it to leave such handles alone when they would otherwise re-derive a handle
// from the harness.
func IsAgentPoolName(handle string) bool {
	normalized, ok := NormalizeMailHandle(handle)
	if !ok {
		return false
	}
	base := normalized
	if hyphenIndex := strings.LastIndexByte(normalized, '-'); hyphenIndex > 0 {
		suffix := normalized[hyphenIndex+1:]
		if suffix != "" && strings.IndexFunc(suffix, func(character rune) bool {
			return character < '0' || character > '9'
		}) < 0 {
			base = normalized[:hyphenIndex]
		}
	}
	return slices.Contains(agentNames, base)
}
