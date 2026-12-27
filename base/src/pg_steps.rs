//! A regular expression looked for step by step, where one way through it is all there is: `^https?://(?:www\.)?([^/]+)/.*$`,
//! a host out of an address, is a text, a letter or none, two more texts, all up to a slash, and the rest. Reading those from
//! the bytes takes a tenth of the regex machine's time, which keeps track of every way at once to give the groups.
//!
//! A pattern is read so (`Steps::of`) where it starts at the text's start and is made of texts, sets of characters, each
//! repeated as often as it can be, texts that may be missing, and groups of these. Where a step took more than it had to and
//! what is behind it could have started earlier, a text that then doesn't match is the machine's to look at again (`None`).
use regex::{CaptureLocations, Regex, RegexBuilder};
use regex_syntax::hir::{Class, Hir, HirKind, Look, Repetition};

/// A set of bytes: of each character past ASCII it has all of the bytes or none.
type Bytes = [bool; 256];

#[derive(Debug)]
enum Step {
    Text(Vec<u8>),
    /// This text, or nothing where it isn't there.
    Maybe(Vec<u8>),
    /// As many bytes of a set as follow, from `least` to `most`; `all`: any byte is one of it.
    Run { set: Box<Bytes>, least: usize, most: usize, all: bool },
    /// Group `g` starts, or ends.
    Opens(usize),
    Closes(usize),
    End,
}

/// A pattern's steps, each with whether what is behind it could also start inside of what it takes.
#[derive(Debug)]
struct Steps(Vec<(Step, bool)>);

impl Steps {
    /// Those of a pattern that has them. `hir` is what the regex machine is built of too.
    fn of(hir: &Hir) -> Option<Steps> {
        let mut steps = vec![];
        let parts = match hir.kind() {
            HirKind::Concat(parts) => &parts[..],
            _ => return None,
        };
        let [first, parts @ ..] = parts else { return None };
        if !matches!(first.kind(), HirKind::Look(Look::Start)) {
            return None;
        }
        parts.iter().try_for_each(|part| add(part, &mut steps))?;
        // (`(a){0}(b)`: the parser drops the first group and leaves the second its number)
        let groups = hir.properties().explicit_captures_len();
        if steps.iter().any(|step| matches!(step, Step::Opens(g) if *g > groups)) {
            return None;
        }
        // (from the last to the first: the bytes that what is behind a step may start with. Behind the last anything may be)
        let mut behind: Bytes = [true; 256];
        let mut out = vec![];
        for step in steps.into_iter().rev() {
            let turns = match &step {
                Step::Text(text) => {
                    behind = only(text);
                    false
                }
                Step::Maybe(text) => {
                    let turns = behind[usize::from(text[0])];
                    behind[usize::from(text[0])] = true;
                    turns
                }
                Step::Run { set, least, .. } => {
                    let turns = set.iter().zip(&behind).any(|(a, b)| *a && *b);
                    for (behind, set) in behind.iter_mut().zip(set.iter()) {
                        *behind = *set || *least == 0 && *behind;
                    }
                    turns
                }
                Step::Opens(_) | Step::Closes(_) => false,
                Step::End => {
                    behind = [false; 256];
                    false
                }
            };
            out.push((step, turns));
        }
        out.reverse();
        Some(Steps(out))
    }

    /// Where a match from the text's start ends, with its groups in `spans`, or that there is none. `None`: they don't say.
    fn read(&self, text: &[u8], spans: &mut [(usize, usize)]) -> Option<Option<usize>> {
        let (mut at, mut one_way) = (0, true);
        for (step, turns) in &self.0 {
            let left = &text[at..];
            let met = match step {
                Step::Text(text) => {
                    let met = left.starts_with(text);
                    at += if met { text.len() } else { 0 };
                    met
                }
                Step::Maybe(text) => {
                    if left.starts_with(text) {
                        at += text.len();
                        one_way &= !turns;
                    }
                    true
                }
                Step::Run { set, least, most, all } => {
                    let run = if *all { left.len() } else { left.iter().take(*most).take_while(|b| set[usize::from(**b)]).count() };
                    at += run;
                    one_way &= !turns || run <= *least;
                    run >= *least
                }
                Step::Opens(g) => {
                    spans[*g].0 = at;
                    true
                }
                Step::Closes(g) => {
                    spans[*g].1 = at;
                    true
                }
                Step::End => left.is_empty(),
            };
            if !met {
                return one_way.then_some(None);
            }
        }
        Some(Some(at))
    }
}

/// The set of a text's first byte.
fn only(text: &[u8]) -> Bytes {
    let mut set = [false; 256];
    set[usize::from(text[0])] = true;
    set
}

/// `part`'s steps, behind `steps`; `None` where it is something else.
fn add(part: &Hir, steps: &mut Vec<Step>) -> Option<()> {
    match part.kind() {
        HirKind::Empty => {}
        HirKind::Literal(text) => match steps.last_mut() {
            Some(Step::Text(before)) => before.extend(&*text.0),
            _ => steps.push(Step::Text(text.0.to_vec())),
        },
        HirKind::Class(class) => steps.push(run(class, 1, Some(1))?),
        HirKind::Look(Look::End) => steps.push(Step::End),
        HirKind::Repetition(Repetition { min, max, greedy: true, sub }) => steps.push(match (sub.kind(), min, max) {
            (HirKind::Literal(text), 0, Some(1)) => Step::Maybe(text.0.to_vec()),
            (HirKind::Class(class), min, max) => run(class, *min, *max)?,
            _ => return None,
        }),
        HirKind::Capture(group) => {
            steps.push(Step::Opens(group.index as usize));
            add(&group.sub, steps)?;
            steps.push(Step::Closes(group.index as usize));
        }
        HirKind::Concat(parts) => parts.iter().try_for_each(|part| add(part, steps))?,
        _ => return None,
    }
    Some(())
}

/// A set's run, where its bytes tell its characters: all of those past ASCII are in it, and one is as good as any number, or none.
fn run(class: &Class, least: u32, most: Option<u32>) -> Option<Step> {
    let Class::Unicode(class) = class else { return None };
    let mut set = Box::new([false; 256]);
    let mut past = 0;
    for range in class.ranges() {
        let (from, to) = (range.start() as u32, range.end() as u32);
        for byte in from..=to.min(127) {
            set[byte as usize] = true;
        }
        let surrogates = if from < 0xD800 && to > 0xDFFF { 0x800 } else { 0 }; // (they are no characters)
        past += (to + 1).saturating_sub(from.max(128) + surrogates);
    }
    let any = past == 0x11_0000 - 0x800 - 128;
    if past > 0 && !(any && least <= 1 && most.is_none()) {
        return None;
    }
    set[128..].fill(any);
    let all = any && set.iter().all(|b| *b);
    Some(Step::Run { set, least: least as usize, most: most.map_or(usize::MAX, |n| n as usize), all })
}

/// A pattern to look for: by its steps where it has them, and by the regex machine, which is made when it is first asked.
pub(crate) struct Pattern {
    builder: RegexBuilder,
    machine: Option<Regex>,
    steps: Option<Steps>,
    /// Of the last texts (up to `ROUND`): how many the steps were asked of, and how many they said nothing of.
    asked: (u32, u32),
    groups: Groups,
}

/// After this many texts the steps are looked at again.
const ROUND: u32 = 64;

/// What each group of the last match took: the match itself is group 0.
pub(crate) struct Groups {
    /// The steps', where they said them (`read`), and else the machine's.
    spans: Vec<(usize, usize)>,
    read: bool,
    locs: Option<CaptureLocations>,
}

impl Groups {
    /// How many there are, with the match itself.
    pub(crate) fn len(&self) -> usize { self.spans.len() }

    /// Group `g`'s bytes; None for one that took no part, and for one the pattern hasn't.
    pub(crate) fn get(&self, g: usize) -> Option<(usize, usize)> {
        let read = self.spans.get(g).copied()?;
        if self.read { Some(read) } else { self.locs.as_ref()?.get(g) }
    }
}

impl Pattern {
    /// The pattern that `builder` builds, which `hir` is the parsed form of (None: not known).
    pub(crate) fn new(builder: RegexBuilder, hir: Option<&Hir>) -> Result<Pattern, regex::Error> {
        let (steps, machine) = match hir.and_then(Steps::of) {
            Some(steps) => (Some(steps), None),
            None => (None, Some(builder.build()?)),
        };
        let groups = machine.as_ref().map(Regex::captures_len).or(hir.map(|hir| 1 + hir.properties().explicit_captures_len()));
        let groups = Groups { spans: vec![(0, 0); groups.unwrap_or(1)], read: false, locs: None };
        Ok(Pattern { builder, machine, steps, asked: (0, 0), groups })
    }

    /// The first match from byte `from`; where `groups` are asked for, `self.groups` has them until the next.
    #[inline] // (a text may have dozens of matches)
    pub(crate) fn find(&mut self, text: &str, from: usize, groups: bool) -> Result<Option<(usize, usize)>, regex::Error> {
        if self.steps.is_some() {
            if from > 0 {
                return Ok(None); // (it starts at the text's start)
            }
            if let Some(end) = self.read(text) {
                self.groups.spans[0] = (0, end.unwrap_or(0));
                return Ok(end.map(|end| (0, end)));
            }
        }
        self.groups.read = false;
        let re = made(&mut self.machine, &self.builder)?;
        let found = match groups {
            true => re.captures_read_at(self.groups.locs.get_or_insert_with(|| re.capture_locations()), text, from),
            false => re.find_at(text, from),
        };
        Ok(found.map(|m| (m.start(), m.end())))
    }

    /// Whether `text` has a match.
    pub(crate) fn is_in(&mut self, text: &str) -> Result<bool, regex::Error> {
        match self.read(text) {
            Some(end) => Ok(end.is_some()),
            None => Ok(made(&mut self.machine, &self.builder)?.is_match(text)), // (it needn't know where)
        }
    }

    /// What the steps say of `text`; `None`: nothing. Where they say nothing of one text in four, reading them first costs more
    /// than it saves, and the machine reads the rest alone.
    #[inline]
    fn read(&mut self, text: &str) -> Option<Option<usize>> {
        let end = self.steps.as_ref()?.read(text.as_bytes(), &mut self.groups.spans);
        self.groups.read = end.is_some();
        self.asked = (self.asked.0 + 1, self.asked.1 + u32::from(end.is_none()));
        if self.asked.0 == ROUND {
            let (_, unsaid) = std::mem::take(&mut self.asked);
            if unsaid > ROUND / 4 {
                self.steps = None;
            }
        }
        end
    }

    pub(crate) fn groups(&self) -> &Groups { &self.groups }
}

/// The regex machine, made where it isn't yet.
#[inline]
fn made<'a>(machine: &'a mut Option<Regex>, builder: &RegexBuilder) -> Result<&'a mut Regex, regex::Error> {
    match machine {
        Some(re) => Ok(re),
        none => Ok(none.insert(builder.build()?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern(src: &str) -> Pattern { Pattern::new(RegexBuilder::new(src), regex_syntax::parse(src).ok().as_ref()).unwrap() }

    /// Numbers below `n`, the same at each run.
    fn random() -> impl FnMut(usize) -> usize {
        let mut seed = 7u64;
        move |n| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as usize % n
        }
    }

    #[test]
    fn a_host_is_read_without_the_machine() {
        let hosts = pattern(r"^https?://(?:www\.)?([^/]+)/(?s:.)*$");
        let steps = hosts.steps.as_ref().expect("steps");
        let mut spans = [(0, 0); 2];
        for (text, want) in [
            ("http://a.example/b/c", Some(Some("a.example"))),
            ("https://www.example.com/", Some(Some("example.com"))),
            ("http://www.example.com", None), // (with `www.` read as a host's, no better: the machine finds that out)
            ("http://example.com", Some(None)),
            ("ftp://example.com/", Some(None)),
            ("http://www./", None),
            ("https://bücher.example/ü", Some(Some("bücher.example"))),
            ("", Some(None)),
        ] {
            let read = steps.read(text.as_bytes(), &mut spans);
            assert_eq!(read.map(|end| end.map(|_| &text[spans[1].0..spans[1].1])), want, "{text}");
        }
        for other in ["a", "a^b", "^a|b", "^(ab|b)c", "^a*?b", "^(?:ab)*c", "^(a)?b", r"^\w+$", "^é{2}[^a]{2}", "(?m)^a", "^a$(?m:$)", "^"] {
            assert!(pattern(other).steps.is_none(), "{other}");
        }
    }

    /// `.*` takes all there is, so where `the` is looked for behind it the machine is asked of every text, and soon alone.
    #[test]
    fn steps_that_say_nothing_are_left_out() {
        let (mut never, mut always) = (pattern("^.*the"), pattern("^([a-z]+) of"));
        for _ in 0..ROUND {
            assert!(never.is_in("all of the lot").unwrap() && always.is_in("all of the lot").unwrap());
        }
        assert!(never.steps.is_none() && always.steps.is_some());
        assert_eq!((never.find("of the lot", 0, true).unwrap(), never.groups().get(0)), (Some((0, 6)), Some((0, 6))));
        assert_eq!((always.find("one of", 0, true).unwrap(), always.groups().get(1)), (Some((0, 6)), Some((0, 3))));
    }

    /// 6,000 random patterns over 20 texts each: a match, its groups, and that there is none are the regex machine's.
    #[test]
    fn steps_and_the_machine_find_the_same() {
        let mut next = random();
        let parts = ["a", "b", "ab", "é", "a?", "(?:ab)?", "(?:é)?", "[ab]", "[ab]+", "[^b]+", "[^a]*", "[^é]*", "a*", "[a-c]{1,2}", "[ab]{2}", "(?s:.)*", "(?s:.)+", "$", "(?i:a)", "(?i:b)+", "", "x{0}", "(?:(a){0})", "(b){0}"];
        let letters = ["a", "b", "c", "é", "\n", "ab", "A", "ß"];
        let (mut read, mut left, mut met) = (0, 0, 0);
        for _ in 0..6_000 {
            let mut src = String::from("^");
            let mut open = 0;
            for _ in 0..1 + next(6) {
                match next(6) {
                    0 => {
                        src.push('(');
                        open += 1;
                    }
                    1 if open > 0 => {
                        src.push(')');
                        open -= 1;
                    }
                    _ => {}
                }
                src.push_str(parts[next(parts.len())]);
            }
            src.push_str(&")".repeat(open));
            let mut pattern = pattern(&src);
            let Some(steps) = &pattern.steps else { continue };
            let mut spans = vec![(0, 0); pattern.groups.len()];
            let texts: Vec<String> = (0..20).map(|_| (0..next(7)).map(|_| letters[next(letters.len())]).collect()).collect();
            for text in &texts {
                match steps.read(text.as_bytes(), &mut spans) {
                    Some(_) => read += 1,
                    None => left += 1,
                }
            }
            let re = Regex::new(&src).unwrap();
            for text in &texts {
                let want = re.captures(text).map(|c| c.iter().map(|g| g.map(|g| (g.start(), g.end()))).collect::<Vec<_>>());
                met += usize::from(want.is_some());
                let got = pattern.find(text, 0, true).unwrap().map(|_| (0..pattern.groups().len()).map(|g| pattern.groups().get(g)).collect::<Vec<_>>());
                assert_eq!(got, want, "{src} on {text:?}");
                assert_eq!(pattern.is_in(text).unwrap(), want.is_some(), "{src} on {text:?}");
                assert_eq!(pattern.find(text, 0, false).unwrap().is_some(), want.is_some(), "{src} on {text:?}");
                if let Some(at) = text.char_indices().nth(1).map(|(at, _)| at) {
                    assert_eq!(pattern.find(text, at, false).unwrap(), re.find_at(text, at).map(|m| (m.start(), m.end())), "{src} on {text:?} from {at}");
                }
            }
        }
        assert!(read > 50_000 && read > 5 * left && met > 15_000, "{read} read, {left} left to the machine, {met} matches");
    }
}
