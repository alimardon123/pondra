"""tools/together.py: lanes at once, each lane in order, apart in folder and port, any failure told: `python3 tools/together_test.py`."""
import io, os, tempfile, time, unittest

import together


class Together(unittest.TestCase):
    def run_lines(self, text, **how):
        out = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            return together.run(together.parse(text), d, out, **how), out.getvalue()

    def test_lanes_run_at_once_and_a_lane_in_order(self):
        t0 = time.time()
        failed, out = self.run_lines("a: sleep 1; echo one\na: echo two\nb: sleep 1")
        self.assertEqual(failed, [])
        self.assertLess(time.time() - t0, 1.9)
        self.assertLess(out.index("\none"), out.index("\ntwo"))

    def test_a_failure_is_told_and_stops_nothing(self):
        failed, out = self.run_lines("a: false | cat\na: echo after\nb: echo beside")
        self.assertEqual(failed, ["a: false | cat"])  # (a pipe's first command failing is the command failing)
        self.assertIn("\nafter", out)
        self.assertIn("\nbeside", out)

    def test_a_hang_is_ended_and_says_what_it_wrote(self):
        t0 = time.time()
        failed, out = self.run_lines("a: echo got here; sleep 30 & sleep 30", most=1)
        self.assertLess(time.time() - t0, 10)
        self.assertEqual(len(failed), 1)
        self.assertIn("\ngot here", out)

    def test_a_lane_that_cannot_go_on_fails_the_run(self):
        class Full(io.StringIO):
            def write(self, text):
                raise OSError(28, "No space left on device")
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(len(together.run(together.parse("a: true\na: false"), d, Full())), 1)

    def test_each_lane_has_its_folder_and_port(self):
        _, out = self.run_lines("a: echo {port} $TMPDIR\nb: echo {port} $TMPDIR")
        said = [x.split() for x in out.splitlines() if x and x[0].isdigit()]
        self.assertEqual(sorted(int(p) for p, _ in said), [8000, 11000])
        self.assertEqual({os.path.basename(d) for _, d in said}, {"a", "b"})

    def test_what_it_cannot_run_is_refused(self):
        for text in ("", "no lane here", "a b: echo", "\n".join(f"l{i}: true" for i in range(9))):
            with self.assertRaises(SystemExit):
                together.parse(text)


if __name__ == "__main__":
    unittest.main()
