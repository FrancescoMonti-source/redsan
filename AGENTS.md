# Working in redsan

## Scope

`redsan` is an R package for retrieving, normalizing, and processing hospital electronic health record payloads from the EDSAN data warehouse (CHU de Rouen). It manages patient stay event bundles (`edsan_event_bundle`), document text processing (`DOCEDS`), PMSI stays/diagnoses, and laboratory/microbiology data.

## Coding Standards & Conventions

### R File Naming (`kebab-case`)
Source files in `R/` follow `<module>-<subsystem>.R`:
- `doceds-trim-onnx.R`, `doceds-structure.R`
- `event-bundle.R`, `event-bundle-render.R`
- `cora-diet.R`, `cora-explore.R`
- `edsan-ct.R`, `edsan-patient-reidentify.R`
*(Base single-word modules: `biol.R`, `cora.R`, `doceds.R`, `pmsi.R`, `sources.R`, `get_edsan.R`).*

### Collation Order Overrides (`zzz-*.R`)
R collates and loads source files alphabetically. Files prefixed with `zzz-`, `zzzz-`, or `zzzzz-` are deliberate **collation overrides** that monkey-patch or extend earlier function definitions (e.g. `zzzz-edsan-desktop-direct.R`). Do not rename them to earlier alphabetical names.

### R Function Naming (`snake_case`)
- **Canonical domain-level exports** are domain-first. The remaining terms name
  the concrete operation and, when needed, its object (e.g. `edsan_get()`,
  `edsan_source_catalog()`, `edsan_get_event_bundle()`,
  `edsan_render_event_bundle()`, `cora_query()`). Constructors may use the
  object name directly when the return type is the operation
  (`edsan_event_bundle()`). Established specialized exports may retain
  action-first names until they are explicitly migrated.
- **Internal helpers**: Dot-prefixed `.<module>_<helper>()` (e.g. `.edsan_get_trimmer_dir()`, `.doceds_onnx_validate_artifact()`).

### Test Conventions
Unit tests live in `tests/testthat/test-<kebab-case>.R`, matching their source module (e.g. `test-doceds-trim-onnx.R`). Package-wide public API contract tests may use a cross-module file such as `test-api-compatibility.R`.

---

## Versioning before handing off a patch

- In the final summary or PR description, recommend a release impact and give
  one sentence explaining it: `none` for internal-only changes, `patch` for a
  backward-compatible fix, `minor` for a backward-compatible addition, or
  `major` for an incompatible change. Consider documented outputs, schemas,
  defaults, and behavior as well as function signatures.
- For a user-visible change, update `NEWS.md` under `# redsan (development)`
  in the same patch. Note any action callers need to take. Skip the changelog
  for internal-only changes.
- For ordinary patches, leave `Version` in `DESCRIPTION` unchanged and do not
  create tags or publish a release. The recommendation is not a version bump;
  a release is a separate, explicitly requested action. Choose its bump from
  all changes since the last release, not just the final patch.

---

## Document Trimming

`trim_doceds_onnx()` is the sole document trimmer. It delegates inference to a
versioned `edsan-doc-trimmer` artifact and accepts character vectors, tables,
event bundles, and lists of bundles. Tables retain original text and receive
`RECTXT_TRIMMED`, `TRIM_REDUCTION_PCT`, `TRIM_PRESERVED_INTERVALS`, and
`TRIM_EXECUTION_PROVIDER`.
Preserved intervals refer to exact source coordinates and are stored as JSON.

`doceds_onnx_spec()` identifies the runtime artifact by hashing `model.onnx`,
`tokenizer.json`, `trim_batch_service.py`, and `artifact.json`, and reports the
artifact's `path`.
The regex trimmer and its audit workflows have been retired; do not restore
parallel heuristic trimming or its provenance API.

**Versioned trimmer cache.** Installs live in `<cache root>/<artifact_version>`
(`edsan_trimmer_cache_dir()` is the root, no `v1`), and versions coexist. A
folder counts only if its name is a dotted numeric version, it validates, and
its manifest version equals its name. Discovery order: `EDSAN_TRIMMER_PATH`
(legacy `REDSAN_TRIMMER_PATH`) -> `EDSAN_TRIMMER_VERSION` pin -> highest valid
installed version -> legacy `<root>/v1` (with a reinstall message) -> error.
There is no development-checkout fallback; do not reintroduce one. The
installer is `edsan_install_trimmer(zip_path, overwrite = FALSE)`: same digest
is a no-op, same version with another digest needs `overwrite = TRUE`.
`edsan_trimmer_versions()` lists installs, and each top-level
`trim_doceds_onnx()` call prints `edsan-doc-trimmer <version> (<path>)` once.
The layout is a contract shared with `edsan-doc-trimmer`'s Python resolver; see
[`docs/adr/0002-versioned-trimmer-cache.md`](docs/adr/0002-versioned-trimmer-cache.md).

**Why the ONNX digest is cached.** `model.onnx` is 442 MB, and a caller that
builds one catalog per stay would hash it once per stay - about 13 minutes over
a 544-stay cohort. `doceds_onnx_spec()` therefore stores each result in a
package-local environment, under a key built from the artifact's path and from
the size and modification time of each of the four files. A repeated call finds
the key and returns the stored digest: 1.5 s cold, 40 ms afterwards.

The key is what makes the cache safe to trust. It is not the artifact path
alone. Installing a different archive writes different files, which changes
their sizes or their modification times, which builds a different key, which
finds nothing stored and hashes again. The cache can only return a digest for
an artifact whose four files are still exactly as they were when that digest
was computed.

### Boundary with `edsan-doc-trimmer`
`edsan-doc-trimmer` (Python repo) owns model training, active learning, DrBERT tokenization, dataset curation, the batch worker, hardware selection, and model-specific inference rules. `redsan` owns the R integration: data structures (`data.frame`, `edsan_event_bundle`), warehouse table contracts (no list-columns), environment discovery (`REDSAN_PYTHON_PATH`), artifact validation, and identity-safe cohort mapping. Do not duplicate training or model-specific documentation inside `redsan`. See [`docs/adr/0001-decouple-drbert-trimmer-from-redsan.md`](docs/adr/0001-decouple-drbert-trimmer-from-redsan.md) and, for the installed-artifact layout, [`docs/adr/0002-versioned-trimmer-cache.md`](docs/adr/0002-versioned-trimmer-cache.md).

---

## Key Reference Documentation

- **Trimmer artifact validation**: See [`tools/README.md`](tools/README.md).
- **Hospital database connection & driver setup**: See [`docs/source-access/`](docs/source-access).

---

## Agent skills

### Issue tracker
GitHub Issues (`gh` CLI) with PR triage disabled. See `docs/agents/issue-tracker.md`.

### Triage labels
Five canonical roles (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs
Single-context (`CONTEXT.md` at root, ADRs in `docs/adr/`). See `docs/agents/domain.md`.
