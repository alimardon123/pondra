# docs/ and site/: the ADRs, the reports and the website

```
docs/     ADRs and reports; lake-format.md is the on-disk layout
site/     the documentation website (Starlight; ADR-030): site/STYLE.md says how pages are written,
          site/PAGES.md what each covers; every example runs (tools/docs_check.py);
          .github/workflows/pages.yml publishes it to GitHub Pages
```

## Rules here

- A design change is a new ADR, not an edit to an old one; an ADR's "new invariants" go in
  `docs/agents/invariants/` with their numbers (judgment).
- What 1.0 keeps is `docs/surface.json`, checked by `tools/surface.py` in the build (invariant 371).
- A new kind or part (a `pondra.kinds` row): run `python3 tools/docs_check.py --write-glossary` with the branch's binary
  and commit `docs/glossary.md` and the site's `sql/glossary.mdx` (the docs suite fails "out of date" otherwise;
  `--write-tables` doesn't cover it).
- Every example on the website runs (`tools/docs_check.py`), and every link between its pages lands on a page and a
  heading (`docs_check.py --links`). How pages are written: `site/STYLE.md`.
