# redsan (development)

- `icca_relations()` accepts `"depends_on"` and `"used_by"` as aliases for
  `"out"` and `"in"`. The new `from_type` and `to_type` columns identify
  tables and views in both `icca_relations()` and `icca_describe()$relations`.
  Callers selecting columns by position should switch to column names because
  each type now follows the corresponding object name.

- `pmsi_normalize()`, and so `edsan_get(module = "pmsi")`, now applies the
  default `C`-over-`DW` source policy to `diag` as well as `main`: a `DW` row
  dropped from `main` contributes no diagnosis. Before, units carried by both
  sources had their diagnoses counted twice. `actes` is unchanged and keeps
  every source row. `source_policy = "all"` keeps every source row. Callers
  that counted diagnoses will see fewer rows.

- Add `cora_ghs_fallback()`: for CORA stays, the GHS and tariff each RSS would
  fall to if some diagnosis codes were removed, next to the current GHS amount.
  The severity level is recomputed from the GHM manual tables of the grouping
  version in force on the RSS end date (V2025 from 1 March 2025 and V2026,
  shipped in `inst/extdata/ghm-cma/`), and `CALCUL_OK` says whether the rules
  find CORA's actual level. `cora_ghs_tariff()` prices any GHM on a date.
  `tools/build_ghm_cma_tables.py` builds the tables of a new year from the
  manual.
- Add `db_connect("softalmo")` for persistent DBI access using the Softalmo
  entries in the d2imr keystore.
- Accept `id_type = "PATID"` or `"IPP"` in `cora_get_observations()` and
  `cora_get_diet()` to retrieve observations across a patient's CORA stays.
- Include `ID_RSS` after `IEP` in CORA observation results.
- Retrieve normalized `bactibs` date ranges without IDs using one request per
  day by default in both `edsan_get()` and `get_edsan()`. Split longer periods
  into requests with at most seven dates joined by `OR`. Discard rows outside
  the requested dates, including for a single date passed in `query`.
- Use `DATEPRELEV` by default for `bact`. Send one-day data batches as a
  single date and continue to accept explicit `DATPRELEV` filters. Apply explicit
  date bounds before the first request even when `batch_on_error_only = TRUE`.
- `icca_get()` sends long stay lists in batches of 900 values. One request held
  every value before, and SQL Server refuses more than 2,100 parameters.
- `icca_catalog(search = )` ignores case, as its help page says.
- `edsan_get(module = "pmsi")` stops before the first request when `fields` asks
  for `SRC` without `PATID`, `EVTID`, `SEJUM`, and `SEJUF`. It failed with the
  same demand after the whole download.
- **Changes labels.** `edsan_reference()` keeps a label that contains a `;` in one
  piece. The CCAM label of `YYYY010` and the CDAM label of `U712` were cut, and
  the rest of their text appeared as four rows whose code was not a code.
- **Changes labels.** Repair the accents of 82 `csarr` labels, such as
  `PSYCHOLOGIQUE À VISÉE`. Code that compares these labels as text must expect
  the repaired spelling.
- **Can change results.** Rows without an `EVTID` no longer add empty rows to
  every bundle built by `edsan_event_bundles()`. Counts of bundle rows can fall.
- **Can change results.** `edsan_get()` requests a repeated identifier once.
  Before, an identifier present in two ID chunks (more than `max_in_ids` values)
  gave duplicate PMSI diagnoses, pancarte, and movement rows, and stopped `biol`.
- **Changes results.** In the `actes` table of `pmsi_normalize()`, an act that
  lacks a ward, date, or nomenclature keeps that field missing. Before, the
  following values of the same column moved up by one act, sometimes into
  another stay. `UFPRO`, `UFDEM`, `DATEACTE`, and `NOMENCLATURE` can change, and
  so can `CODEACTE_LABEL`. Normalize saved raw payloads again to correct them.
- **Can change results.** `pmsi_normalize()` keeps a field with several values in
  one cell, as documented: two `SEJUM` values give `"U1;U2"`. Before, the cell
  was empty in `main`. An array in `DALL` now gives its diagnoses; it gave none.

# redsan 2.2.1

- Parse `bact` collection dates returned in `DATEPRELEV`, while retaining
  support for `DATPRELEV` and preserving the source time field.

# redsan 2.2.0

- Add the experimental `bactibs` bacteriology module, with the same text
  normalization as `bact`. Request it explicitly in event bundles.

# redsan 2.1.0

- Add `bact` retrieval and normalization, including whitespace trimming for
  selected text fields. Date filtering requires confirmation; request the
  module explicitly in event bundles.

# redsan 2.0.0

- Add provisional `mouvement` retrieval and normalization; backend module name,
  response shape, and date filters still require confirmation. Request it explicitly
  in event bundles; the default `modules = "all"` excludes it until confirmed.

- Add `include_observations` to `edsan_get_event_bundle()` and
  `edsan_get_event_bundles()`. Pass active CORA observation codes or
  `"all"` to add CORA rows to `sources$doceds`. The default skips CORA retrieval.
- Add `cora_observation_catalog()`, `cora_get_observations()`,
  `cora_get_diet()`, and `cora_add_observations()`. The deprecated
  `get_cora_diet()` keeps its historical 11-column result.

- Add `db_connect()` for persistent DBI connections to CORA and ICCA,
  including adult/pediatric ICCA instance selection. Connection options are
  forwarded to the existing source factories. The caller owns the connection
  and must close it with `DBI::dbDisconnect()`.

- Infer pancarte time-batching bounds from `query$DATEMES` ranges, including
  when separate `start_date` and `end_date` arguments are absent. Backend limit
  errors can then reduce the remaining time windows through adaptive batching.

- Add the `pancarte` module to `edsan_get()` and event bundles. The normalizer
  retains each measurement, keeps `DATEMES` with its time, exposes `RES` as
  `STRRES`, and omits the redundant date-only `JOURMES`. Source `ELTID` comes
  from the record fields rather than the suffixed outer record names.
- Add `label_pancarte()` and the `pancarte` reference with 232 distinct `TYPE`
  codes. Trim reference whitespace and consolidate duplicate `ACTIVITE` and
  `TOTAL` entries under the labels `Activité` and `Total`.

- Pass the requested EDSaN environment and keystore through identity enrichment.
  With `force = TRUE`, retain all IPP candidates when CORA maps one IEP to
  multiple IPPs, allowing downstream PATID candidates to be returned.
  Capability checks and CORA connections use that same requested environment
  and keystore.

- Keep the desktop direct-connection override limited to interactive EDSaN CT
  calls. Keystore-backed patient reidentification requests now use d2imr's proxy
  configuration in Podman.

- Prefer the CORA/EDSaN CT route for EVTID-to-PATID identity enrichment when it
  is configured. PMSI is now used only when the CORA route is not configured.

- `edsan_ct(identity = TRUE)` stops on EVTIDs mapped to multiple PATIDs by
  default. Set `force = TRUE` to keep all candidate PATID mappings and continue
  enrichment; the function does not select a candidate arbitrarily.

- Version the trimmer cache. `edsan_install_trimmer()` now installs each
  artifact in `<cache root>/<artifact_version>`, so versions coexist, and
  `edsan_trimmer_cache_dir()` returns the cache root instead of the `v1` slot.
  Reinstalling an archive with the same digest is a no-op; the same version with
  a different digest is an error unless `overwrite = TRUE`.
  **Breaking:** `dest_dir` is removed, and the cache root path changes. A valid
  legacy `<root>/v1` install is still used, with a message asking you to
  reinstall.

- Make trimmer discovery explicit: `EDSAN_TRIMMER_PATH` (legacy
  `REDSAN_TRIMMER_PATH`), then an `EDSAN_TRIMMER_VERSION` pin, then the highest
  valid installed version, then the legacy `v1` slot. The implicit
  development-checkout fallback is removed; name a checkout with
  `EDSAN_TRIMMER_PATH`.
  **Breaking:** an `EDSAN_TRIMMER_PATH` (or `REDSAN_TRIMMER_PATH`) that does
  not contain `model.onnx` is now an error instead of a warning followed by the
  cache, because falling through silently ran a different artifact. Remove a
  stale value from `~/.Renviron`. `edsan_install_trimmer()` reports the cause
  when discovery fails.

- `tools/check_doceds_trimmer_artifact.R` accepts any artifact the package
  validator accepts; pass the expected `artifact_version` as a third argument
  to gate a specific release.

- Add `edsan_trimmer_versions()`, which lists installed versions, their paths,
  and the selected one.

- Report the artifact that ran. Each top-level `trim_doceds_onnx()` call prints
  `edsan-doc-trimmer <version> (<path>)`, and `doceds_onnx_spec()` gains a
  `path` field. See ADR 0002 for the cache contract.

- `trim_doceds_onnx()` now processes documents in chunks (`chunk_size`,
  default 500; one worker run per chunk, worker protocol unchanged), prints one
  progress line per chunk (`progress`, default `interactive()`), and can save
  each chunk's validated results to `checkpoint_dir`. Rerunning the identical
  call after an interruption reloads finished chunks instead of recomputing
  them. Checkpoints are keyed on the artifact digest, `EDSAN_TRIMMER_DEVICE`,
  and the chunk's identifiers and texts, so a different model, device or input
  never reuses stale results. Checkpoints hold patient text; delete them when
  the cohort is done. A failing chunk no longer costs the whole cohort: invalid
  output is reported after the first bad chunk, naming the document as
  `<stay>/<ELTID>` for a list of bundles, and every chunk must report the same
  execution provider as the first. Repeated worker notices are shown once per
  call.

# redsan 1.0.0

- Normalize the public API around a consistent vocabulary: `edsan_*()` for
  discovery, retrieval, identifier correspondence, and event bundles;
  `*_normalize()` for source normalization; and `cora_*()` / `icca_*()` for
  source-specific access. Existing public names remain as deprecated wrappers.

- Add `edsan_ct()` as the explicit identifier-correspondence entry point for
  IPP, IEP, PATID, and EVTID values. It reports direct match status and can add
  patient identity fields without replacing the direct correspondence result.

- Retire the regex trimmer (`trim_doceds_text()`), its provenance API
  (`doceds_trim_spec()`), family summaries (`doceds_family_chars()`), and
  regex-specific audit tools. Use `trim_doceds_onnx()` and `doceds_onnx_spec()`.
  This is a breaking removal: callers must adopt the model runtime and its
  output contract; there is no automatic fallback or API alias.

# redsan 0.4.1

- Add `trim_doceds_onnx()`, which orchestrates a compatible versioned
  `edsan-doc-trimmer` runtime and maps its grounded results back to DOCEDS data.

- Support multiple invocation shapes: character vectors, data frames / tibbles,
  single `edsan_event_bundle` objects, and cohort lists of bundles (e.g. `denut`).

- Cohort batching extracts texts across stays, loads the model once, and runs
  the forward pass in a single job, delegating directly to the data frame trimmer
  without mutating underlying table schemas, requiring `rbind()`, or creating
  list-columns in normalized tables.

- Worker results are matched by document identity and rejected when incomplete
  or malformed; preserved intervals are checked against the original `RECTXT`
  and stored as valid scalar JSON. Trimmed text must contain those ordered
  interval contents, apart from worker-selected whitespace. Model-specific
  inference policy remains owned by the runtime artifact.

- Empty DOCEDS tables in data frames, single bundles, and mixed cohorts receive
  the documented output columns without starting the worker. Add a release gate
  that exercises the exact versioned runtime through `trim_doceds_onnx()`;
  protocol-fixture unit tests do not claim production model coverage.

- Add `edsan_install_trimmer()` and `edsan_trimmer_cache_dir()` for air-gapped
  hospital data warehouse (HDW) environments without internet access. Installation
  validates a complete versioned artifact in staging before replacing an existing
  runtime.

# redsan 0.4.0

- Add `trim_doceds_text()`, which removes the administrative frame from one
  DOCEDS document — letterhead, correspondence block, RGPD notice, unfilled
  identity banner, page furniture, pasted laboratory table, and the placeholder
  and fill-run residue a Word template leaves behind — and reports every span it
  took in the coordinates of the original document. Add `doceds_family_chars()`
  to aggregate the per-family counts across documents.

  The rules were measured against a corpus of 64,871 documents and 205 M
  characters, where they remove 36.9 percent of it. They come from
  `redsancoding`, which had been carrying document normalization it should only
  have been consuming. Nothing about what they match changed in the move.

  Two properties are the reason this can be trusted, and both are load-bearing:
  every rule contributes spans rather than editing the string, so lines carrying
  a measured constant are subtracted before a single cut is applied; and every
  per-rule count is standalone and overlapping, so only `net_removed_chars` is a
  total. The families are site-specific to that corpus, and a family that fires
  on nothing there is wrong rather than inapplicable.

- Add `doceds_trim_spec()`, reporting the rule names, the thresholds and the
  family list the trimmer actually applies, together with the installed package
  version. A trimmed document is not self-describing: two runs a year apart can
  differ because the families changed, because a bound moved, or because neither
  did. Consumers that record provenance should read this rather than keeping
  their own copy of a rule name — a copy reports what the caller believes ran,
  which stops being true the moment the two drift apart.

  `digest` is the field to compare, because it is the one nobody maintains. It
  is derived from every pattern and threshold the trimmer holds, and the set it
  covers is derived too — read from the namespace rather than listed, so a
  pattern added tomorrow enters it without anybody remembering to say so. The
  rule names carry no version for the same reason: a version written into a
  string can only fail in one direction, by staying put while the rules move.
  `approved-boilerplate-families-v3` is now `approved-boilerplate-families`, and
  `rouen-bois-guillaume-v1` is `rouen-bois-guillaume`.

  The digest is taken over the rules' UTF-8 bytes rather than over the R objects,
  which matters more than it sounds: hashing the objects made it depend on each
  string's encoding flag, and R sets that from the locale. The patterns carry
  accented characters, so the same rules hashed differently depending on how they
  were loaded — in one session 16 strings were flagged `unknown` and 32 `UTF-8`.
  Two machines would have reported identical rules as different ones.

  What the digest does not cover is the code that applies the rules; `version`
  is what records that.

- Add `tools/`, the three instruments the trimming rules are priced and policed
  by: an exploration of what noise still reaches a reader, a per-family
  measurement, and a prose audit that reads every removed span looking for
  clinical narrative. `tools/README.md` records the measured baseline, the
  residue that was accepted with its number, and the reasoning behind each rule.

# redsan 0.3.0

- Add `label_doceds()`, applied by `process_doceds()` and guaranteed on every
  event bundle, joining `RECTYPE` against the packaged `rectypes` reference to
  add `RECTYPE_LABEL`. Documents now carry an authoritative type label the same
  way biology carries `TYPEANA_LABEL`. A payload without `RECTYPE` is left
  untouched.

- Add seven packaged references: `bact` (bacteriology analytes, kept separate
  from `bio` because shared `TYPEANA` codes carry module-specific labels),
  `csarr` and `ngap` (act nomenclatures now part of the derived `actes`
  reference, so `label_pmsi()` applies them through `NOMENCLATURE + CODEACTE`),
  and `ghm`, `modeent`, `modesort`, `rectypes` for columns `redsan` already
  normalizes but does not label automatically.

- Add `edsan_references()` and `edsan_reference()` for the code mappings
  distributed with the package.
- Add `label_pmsi()` to enrich normalized diagnoses with CIM-10 labels and acts
  with nomenclature-aware CCAM/CDAM labels. `process_pmsi()` reuses it for new
  normalized outputs, while older artifacts can call it directly.
- Add `label_biol()` to enrich normalized biology results with
  `TYPEANA_LABEL`. `process_biol()` reuses it for new outputs, while older
  artifacts can call it directly.
- Flatten `TYPEANA` to character when normalizing biology and virology results.
  Raw EDSAN payloads wrap each scalar in a one-element list, so `TYPEANA` reached
  the reference join as a list column and `process_biol()` failed with
  "Can't join `x$TYPEANA` with `y$TYPEANA` due to incompatible types".
  `label_biol()` applies the same flattening, so older artifacts can be labelled
  directly.
- Keep BIOL and VIRO batch results that the backend returns already in table
  form: `get_edsan()` bound them through `purrr::list_flatten()`, which exploded
  the table into a list of columns and silently dropped every row. Such batches
  are now row-bound and normalized as the result tables they are.
- Guarantee `TYPEANA_LABEL` in every event bundle: `build_event_bundles()`
  applies `label_biol()` to a `biol` source that carries `TYPEANA` without the
  label, so bundles built from older biology artifacts match those retrieved by
  `get_event_bundle()` and `get_event_bundles()`. `get_event_bundle()` and
  `build_event_bundle()` now delegate their whole body to the plural forms.
- Rename the module selector of `get_event_bundle()` and
  `get_event_bundles()` from `sources` to `modules`; `sources` continues to
  mean normalized payloads in bundle construction and rendering.

# redsan 0.2.0

- Normalize registered source identifiers as character without scientific
  notation, including event-bundle and identifier-query inputs.
- Make `C`-over-`DW` the default PMSI `main` source policy while deriving
  `actes` and `diag` event limits from the complete normalized `main` first.
- Add `source_policy = "all"` to `process_pmsi()` and `get_edsan()` for callers
  that need every normalized PMSI `main` source row.
- Rename the explicit helper to `prefer_pmsi_src_c_over_dw()` so its behavior
  is visible at the call site.
- Document the EDSAN identifier provenance `ELTID -> EVTID -> PATID` across
  source modules.

# redsan 0.1.2

- Add `prefer_pmsi_main_source()` for an explicit `C`-over-`DW` PMSI unit view.
- Derive PMSI detail-table event limits by `PATID + EVTID`, with an `EVTID`
  fallback for legacy payloads without `PATID`.
