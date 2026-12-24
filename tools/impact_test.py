"""tools/impact.py's pick, on a small repository made here: `python3 tools/impact_test.py`."""
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import impact  # noqa: E402

BASE = textwrap.dedent('''\
    use std::fmt;

    const LIMIT: usize = 4;
    pub const SHARED: &str = "x";

    pub struct Thing {
        pub a: u32,
    }

    impl Thing {
        pub fn first(&self) -> u32 {
            let s = "{ not a brace";
            let c = '{';
            self.a + 1
        }

        pub fn second<'a>(&'a self) -> &'a str {
            r#"also { not"#
        }
    }

    impl fmt::Display for Thing {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            write!(f, "{}", self.a)
        }
    }

    fn third() -> &'static str {
        include_str!("page.html")
    }

    #[cfg(test)]
    mod tests {
        #[test]
        fn a_test() {
            assert_eq!(1, 1);
        }
    }
''')

HARNESS = textwrap.dedent('''\
    import os

    def helper():
        return 1

    def upsert():
        return helper()

    def windows():
        return 2

    def round7():
        return 3

    SECS = {"upsert": 4, "windows": 7}

    def all_tests():
        sections = (upsert, windows)
        return sections

    def shard(sections, k, n):
        return sections

    if __name__ == "__main__":
        print(all_tests())
''')

# The map, on BASE's lines: first at 11, second at 17, fmt at 23, third at 28; LIMIT and Thing have no functions.
UNITS = ["harness.upsert", "harness.windows", "docs", "history"]
FILES = {"src/thing.rs": {"11": "1", "17": "2", "23": "4", "28": "8"}, "src/other.rs": {"1": "1"}}


class Repo:
    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="impact-test-")
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "t@example.com")
        self.git("config", "user.name", "t")
        self.git("config", "commit.gpgsign", "false")

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.dir, capture_output=True, text=True, check=True).stdout.strip()

    def commit(self, files, on=None):
        if on:
            self.git("checkout", "-q", "--detach", on)
        for path, text in files.items():
            p = os.path.join(self.dir, path)
            if text is None:
                os.remove(p)
                continue
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w") as f:
                f.write(text)
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "c", "--allow-empty")
        return self.git("rev-parse", "HEAD")


class Pick(unittest.TestCase):
    def setUp(self):
        self.r = Repo()
        self.base = self.r.commit({"src/thing.rs": BASE, "src/page.html": "<p>", "src/other.rs": "fn other() {}\n", "tools/harness.py": HARNESS})
        self.cwd = os.getcwd()
        os.chdir(self.r.dir)
        self.map = impact.Map({"units": [{"unit": u, "ok": True, "processes": 1, "functions": 1} for u in UNITS], "files": FILES})

    def tearDown(self):
        os.chdir(self.cwd)

    def pick(self, head_files, main_files=None):
        main = self.r.commit(main_files, on=self.base) if main_files else self.base
        head = self.r.commit(head_files, on=main)
        files = [x for x in impact.git("diff", "--name-only", "--no-renames", main, head).split() if x]
        picked, notes = impact.pick(self.map, self.base, main, head, files, ["upsert", "windows"])
        return picked

    def edit(self, old, new, text=BASE):
        assert text.count(old) == 1, old
        return text.replace(old, new)

    def test_a_change_in_a_function_runs_what_ran_it(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit("self.a + 1", "self.a + 2")}), {"harness.upsert"})

    def test_a_line_added_in_a_function_and_its_closures(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit("        r#\"also { not\"#\n", "        let _ = 1;\n        r#\"also { not\"#\n")}), {"harness.windows"})

    def test_a_comment_or_a_use_runs_nothing(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit("        self.a + 1\n", "        // why\n        self.a + 1 // still\n")}), set())
        self.assertEqual(self.pick({"src/thing.rs": self.edit("use std::fmt;", "use std::fmt;\nuse std::io;")}), set())

    def test_a_literal_changed_counts_and_a_layout_alone_does_not(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit('r#"also { not"#', 'r#"also {\n not, changed"#')}), {"harness.windows"})
        self.assertEqual(self.pick({"src/thing.rs": self.edit("        self.a + 1\n", "        self.a\n            + 1\n")}), set())

    def test_a_name_added_to_a_use_group_runs_nothing(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit("use std::fmt;", "use std::{\n    fmt,\n};")}), set())
        grouped = self.edit("use std::fmt;", "use std::{\n    fmt,\n};")
        self.assertEqual(self.pick({"src/thing.rs": grouped.replace("    fmt,\n", "    fmt,\n    io,\n")}, {"src/thing.rs": grouped}), set())

    def test_a_new_function_runs_nothing_by_itself(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit("#[cfg(test)]", "fn fourth() -> u32 {\n    7\n}\n\n#[cfg(test)]")}), set())

    def test_the_unit_tests_run_nothing(self):
        self.assertEqual(self.pick({"src/thing.rs": self.edit("assert_eq!(1, 1);", "assert_eq!(2, 2);")}), set())

    def test_a_private_const_takes_the_file(self):
        every_in_file = {"harness.upsert", "harness.windows", "docs", "history"}
        self.assertEqual(self.pick({"src/thing.rs": self.edit("LIMIT: usize = 4", "LIMIT: usize = 5")}), every_in_file)

    def test_a_field_reaches_the_code_naming_its_type(self):
        # (Thing's impls: first, second and fmt; third names no Thing; other.rs's `other` makes one)
        self.base = self.r.commit({"src/other.rs": "fn other() -> Thing {\n    Thing { a: 1 }\n}\n"}, on=self.base)
        added = self.edit("    pub a: u32,\n", "    pub a: u32,\n    pub b: u32,\n")
        self.assertEqual(self.pick({"src/thing.rs": added}), {"harness.upsert", "harness.windows", "docs"})
        self.assertEqual(self.pick({"src/thing.rs": self.edit("pub a: u32", "pub a: u64")}), {"harness.upsert", "harness.windows", "docs"})

    def test_a_trait_impl_added_takes_the_file_and_drop_every_unit(self):
        self.assertEqual(self.pick({"src/thing.rs": BASE + "\nimpl Clone for Thing {\n    fn clone(&self) -> Self { Thing { a: self.a } }\n}\n"}),
                         {"harness.upsert", "harness.windows", "docs", "history"})
        with self.assertRaises(impact.Every):
            self.pick({"src/thing.rs": BASE + "\nimpl Drop for Thing {\n    fn drop(&mut self) {}\n}\n"})

    def test_a_public_const_runs_every_unit(self):
        with self.assertRaises(impact.Every):
            self.pick({"src/thing.rs": self.edit('SHARED: &str = "x"', 'SHARED: &str = "y"')})

    def test_lines_main_moved_since_the_map_still_find_their_function(self):
        moved = self.edit("use std::fmt;\n", "use std::fmt;\n\nfn added_on_main() -> u32 {\n    1\n}\n")
        self.assertEqual(self.pick({"src/thing.rs": moved.replace("self.a + 1", "self.a + 3")}, {"src/thing.rs": moved}), {"harness.upsert"})

    def test_a_function_main_changed_since_the_map_is_found_by_its_name(self):
        changed = self.edit("pub fn first(&self) -> u32 {", "pub fn first(&self, _n: u8) -> u32 {")
        self.assertEqual(self.pick({"src/thing.rs": changed.replace("let c = '{';", "let c = '}';")}, {"src/thing.rs": changed}),
                         {"harness.upsert"})
        renamed = self.edit("pub fn first(&self) -> u32 {", "pub fn first_one(&self) -> u32 {")  # (not there by its name: the file)
        self.assertEqual(self.pick({"src/thing.rs": renamed.replace("let c = '{';", "let c = '}';")}, {"src/thing.rs": renamed}),
                         {"harness.upsert", "harness.windows", "docs", "history"})

    def test_new_files(self):
        self.assertEqual(self.pick({"src/brand_new.rs": "pub fn x() {}\n"}), set())
        with self.assertRaises(impact.Every):
            self.pick({"src/new_on_main.rs": "pub fn y() { 2; }\n"}, {"src/new_on_main.rs": "pub fn y() {}\n"})

    def test_an_included_file_is_its_includes_function(self):
        self.assertEqual(self.pick({"src/page.html": "<p>changed"}), {"history"})

    def test_harness_sections_and_helpers(self):
        self.assertEqual(self.pick({"tools/harness.py": HARNESS.replace("return 2", "return 22")}), {"harness.windows"})
        self.assertEqual(self.pick({"tools/harness.py": HARNESS.replace("return 1\n", "return 11\n")}), {"harness.upsert", "harness.windows"})
        self.assertEqual(self.pick({"tools/harness.py": HARNESS.replace("return 3", "return 33")}), set())  # (a mode `all` doesn't run)
        self.assertEqual(self.pick({"tools/harness.py": HARNESS.replace('"windows": 7', '"windows": 9')}), set())
        added = HARNESS.replace("def round7", "def fresh():\n    return 5\n\ndef round7").replace("(upsert, windows)", "(upsert, windows, fresh)")
        picked = self.pick({"tools/harness.py": added})
        self.assertEqual(picked, {"harness.fresh"})

    def test_a_checks_script_runs_its_units_and_an_unknown_file_every_unit(self):
        self.assertEqual(self.pick({"tools/history_check.py": "print(1)\n"}), {"history"})
        self.assertEqual(self.pick({"tools/something_new.py": "print(1)\n"}), set())  # (no check imports or runs it)
        with self.assertRaises(impact.Every):
            self.pick({"js/index.js": "x\n"})
        self.assertEqual(self.pick({"README.md": "x\n", "tests/a.rs": "fn t() {}\n"}), set())

    def test_a_module_a_section_imports_runs_that_section(self):
        h = HARNESS.replace("def windows():\n    return 2", "def windows():\n    import shapes\n    return 2")
        self.base = self.r.commit({"tools/harness.py": h, "tools/shapes.py": "import pondra\n", "python/pondra/__init__.py": "x = 1\n"}, on=self.base)
        self.assertEqual(self.pick({"tools/shapes.py": "import pondra\nY = 2\n"}), {"harness.windows"})
        self.assertEqual(self.pick({"python/pondra/__init__.py": "x = 2\n"}), {"harness.windows"})

    def test_a_unit_that_failed_on_the_map_runs_always(self):
        self.map = impact.Map({"units": [{"unit": "harness.upsert", "ok": False, "processes": 1, "functions": 1},
                                         {"unit": "harness.windows", "ok": True, "processes": 1, "functions": 1}], "files": {}})
        self.assertEqual(self.pick({"README.md": "y\n"}), {"harness.upsert"})


    def test_a_file_a_check_opens_as_text_runs_that_check(self):
        h = HARNESS.replace("def windows():\n    return 2",
                            "def windows():\n    return open(os.path.join(ROOT, \"tests/fixtures/ext\", \"words.wasm\")).read()")
        h = h.replace("def round7():\n    return 3", "def round7():\n    return os.listdir(\"../tests/fixtures/more\")")
        self.base = self.r.commit({"tools/harness.py": h, "tools/history_check.py": "PAGE = 'site/x/index.mdx'\n",
                                   "tests/fixtures/ext/words.wasm": "a", "tests/fixtures/more/b.wasm": "b", "site/x/index.mdx": "c"}, on=self.base)
        self.assertEqual(self.pick({"tests/fixtures/ext/words.wasm": "a2"}), {"harness.windows"})  # (its name)
        self.assertEqual(self.pick({"tests/fixtures/ext/other.wasm": "new"}), {"harness.windows"})  # (its folder)
        self.assertEqual(self.pick({"tests/fixtures/more/b.wasm": "b2"}), set())  # (a mode `all` doesn't run lists it)
        self.assertEqual(self.pick({"site/x/index.mdx": "c2"}), {"docs", "history"})  # (the site's page: docs, and the script that reads it)
        self.base = self.r.commit({"tools/history_check.py": "PAGE = 'site/x/index.mdx'\nDATA = 'cases.json'\n", "tools/cases.json": "[]"}, on=self.base)
        self.assertEqual(self.pick({"tools/cases.json": "[1]"}), {"history"})  # (a check's own data: that check, not every unit)
        with self.assertRaises(impact.Every):
            self.pick({"tools/unread.json": "[]"})

    def test_brand_runs_always(self):
        self.map = impact.Map({"units": [{"unit": u, "ok": True, "processes": 1, "functions": 1} for u in UNITS + ["brand"]], "files": FILES})
        self.assertEqual(self.pick({"README.md": "z\n"}), {"brand"})

    def test_the_agents_files_run_the_docs_part(self):
        for f in ["AGENTS.md", "src/AGENTS.md", "web/CLAUDE.md", "docs/agents/invariants/views.md"]:
            self.assertEqual(self.pick({f: "x\n"}), {"docs"})

class Tokens(unittest.TestCase):
    def test_items_and_their_lines(self):
        found = {(x.kind, x.name): x for x in impact.items(BASE)}
        self.assertEqual((found["fn", "first"].start, found["fn", "first"].end), (11, 15))
        self.assertEqual((found["fn", "second"].start, found["fn", "second"].end), (17, 19))
        self.assertEqual(found["impl", "fmt"].trait, "Display")
        self.assertTrue(found["const", "SHARED"].pub and not found["const", "LIMIT"].pub)
        self.assertTrue(found["fn", "a_test"].test and found["mod", "tests"].test)
        self.assertEqual(impact.items("impl<T> From<T> for X<T> {}\n")[0].trait, "From")
        self.assertFalse(impact.items("fn f() -> impl Fn(u32) -> u32 { |x| x }\n")[1:])  # (no `impl` item in a return type)


class MainsMap(unittest.TestCase):
    def test_only_mains_own_push_or_schedule(self):
        # (12-10 audit L10: a fork's pull request may name its branch main; its run's map is never main's)
        art = lambda i, branch="main", head=1: {"id": i, "expired": False, "workflow_run": {"id": 100 + i, "head_branch": branch, "repository_id": 1, "head_repository_id": head}}
        events = {101: "push", 102: "pull_request", 104: "schedule", 105: "push"}.get
        fork, own_pr, other, nightly = art(1, head=9), art(2), art(3, branch="dev"), art(4)
        self.assertIs(impact.main_map_artifact([fork, own_pr, other, nightly], events), nightly)
        self.assertIsNone(impact.main_map_artifact([fork, own_pr, other], events))
        self.assertIsNone(impact.main_map_artifact([{**art(5), "expired": True}], events))

    def test_line_map(self):
        at = impact.line_map([(3, 0, 4, 2), (10, 2, 12, 1)])  # (two lines inserted after 3; 10-11 became 12)
        self.assertEqual([at(x) for x in (1, 3, 4, 5, 6, 11, 12, 13)], [1, 3, None, None, 4, 9, None, 12])


class Counts(unittest.TestCase):
    def test_two_commands_of_a_unit_side_by_side_keep_both_counts(self):
        # (upgrade.yml's lanes: the first to end once took the folder both counted in, and the second's counts were lost)
        with tempfile.TemporaryDirectory() as d:
            bin = os.path.join(d, "lib", "rustlib", "here", "bin")
            os.makedirs(bin)
            for path, text in ((os.path.join(d, "rustc"), f"#!/bin/sh\necho {d}\n"), (os.path.join(bin, "llvm-profdata"), MERGE)):
                with open(path, "w") as f:
                    f.write(text)
                os.chmod(path, 0o755)
            env = {**os.environ, "PONDRA_COVER_DIR": os.path.join(d, "cover"), "PATH": d + os.pathsep + os.environ["PATH"]}
            cover = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cover.py")
            count = lambda what, wait: subprocess.Popen(
                [sys.executable, cover, "run", "a.unit", "--", "sh", "-c", f'sleep {wait}; echo {what} > "$(dirname "$LLVM_PROFILE_FILE")/{what}.profraw"'], env=env)
            ran = [count("one", 0), count("two", 0), count("three", 0.6)]
            self.assertEqual([p.wait() for p in ran], [0, 0, 0])
            with open(os.path.join(d, "cover", "a.unit.profdata")) as f:
                self.assertEqual(sorted(f.read().split()), ["one", "three", "two"])
            with open(os.path.join(d, "cover", "a.unit.json")) as f:
                said = json.load(f)
            self.assertEqual((said["unit"], said["ok"], said["processes"]), ("a.unit", True, 3))


# llvm-profdata's `merge … -o OUT`, as far as cover.py uses it, and slow enough that two would meet
MERGE = """#!/bin/sh
shift; in=""
while [ "$1" != -o ]; do case "$1" in -*) ;; *) in="$in $1" ;; esac; shift; done
cat $in > "$2.part"; sleep 0.3; mv "$2.part" "$2"
"""


if __name__ == "__main__":
    unittest.main()
