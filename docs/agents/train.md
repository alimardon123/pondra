# A pull request, its labels and the merge train

Use this to take a pull request from its branch to main.

1. Branch, push and open the pull request. Label it `ci` only. Do not add `train` yet. If `train` is on when the pull request starts, the train takes it and cancels its own CI run, so a break shows only as failed train runs.
2. Wait until the pull request's own CI run is green and its review is done. Read the run with `gh`, or with the run's log.
3. Add the `train` label. The conductor, `tools/train.py` (its docstring says how it works), merges the queued pull requests onto main together, with one CI run. Main moves only to a tree that CI tested. The merge train workflow is `.github/workflows/train.yml`. Add the label the minute the run is green: a train or a car whose builds still wait for runners takes you in, and one that builds doesn't.
   - For a fix that no run passes without (a check that fails whatever a pull request holds), add `first` as well: the train is cut again at once with it in front. For nothing else: each cut starts a run of 40 minutes again.
4. `riding` marks the pull requests in the train now. Only `tools/train.py` adds or removes it. Do not add it by hand.
5. To take a riding pull request out of the train, remove its `train` label.
6. A pull request that changes a workflow in `.github/workflows/` can't ride the train. Merge it on its own, by hand, at the head CI tested, and only with the owner's yes.
7. A pull request with a merge conflict gets no CI run on a push. Merge main into its branch first. Never force-push a shared branch. Merge, don't rebase.
8. A pull request's own run that is red only in the suites that run nodes gets one rerun of its failed jobs from the conductor, by itself. Wait for it before you push. When a run is still red, find the cause in `gh` or the run's log.
   - A check that fails on main too is main's. Its owner fixes it.
   - Never skip or disable a test to get green.
   - Never push an empty commit to start CI again.
