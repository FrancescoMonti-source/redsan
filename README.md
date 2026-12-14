# redsan

`redsan` is a small R package for retrieving and normalizing EDSAN health data
warehouse sources. It is intended to be the executable source-access layer:
module query rules, batching, parsing, and normalized source tables live here.

Downstream projects should use `redsan` outputs for evidence selection and
measurement rather than reimplementing EDSAN batching or payload parsing.

## Public API grammar

The central API is domain-first. Function names identify the system or source
first and then the operation:

```r
# Discover available contracts and references.
edsan_source_catalog()
edsan_reference_catalog()

# Retrieve, then normalize an already available raw payload when needed.
raw <- edsan_get("pmsi", process = FALSE)
pmsi <- pmsi_normalize(raw)

# Translate identifiers through EDSaN CT.
ids <- edsan_ct(c("123456789"), from = "EVTID")

# Build locally, or retrieve and build.
sources <- list(pmsi = pmsi)
local_bundle <- edsan_event_bundle("123456789", sources)
retrieved_bundle <- edsan_get_event_bundle("123456789")
```

Operations ending in `_catalog()` discover available things. `_get()` retrieves
data, `_normalize()` transforms data already available to the caller, and
`_render()` serializes an existing object.

## Source model

Use `edsan_source_catalog()` to inspect the package's known source contracts:

```r
edsan_source_catalog()
edsan_source_catalog("pmsi")
edsan_source_catalog("pmsi", "diag")
```

The registry records each module's normalized table, row grain, identifiers,
query date keys, default batching key, and source time kind. `ELTID` is the
warehouse element ID exposed by normalized tables, but its values are not
guaranteed to be globally unique across modules or sufficient for normalized
row uniqueness. A provisional `PATID` can be superseded while records already
produced retain the old value, so an `EVTID` can appear under more than one
`PATID`. The stale `PATID` usually has very few records overall; treat that as
a diagnostic and consult the authoritative identity mapping when both IDs have
substantial records. `BIOL_ID` and `VIRO_ID` are accepted only when reading older
biology and virology artifacts and are converted to `ELTID` at normalization or
bundling.

Current modules:

- `doceds`: clinical documents, point time through `RECDATE`
- `pmsi`: movement-level main rows, acts, and diagnoses, with PMSI entry/exit
  bounds through `DATENT` and `DATSORT`
- `biol`: biology results, point time through `DATEXAM`
- `viro`: virology results, point time through `DATEPRELEV`
- `pancarte`: measurements, point time through `DATEMES`

## Basic workflow

Live retrieval through `edsan_get()` requires the EDSAN client package `d2imr`
to be installed in the calling environment.

```r
raw_pmsi <- edsan_get(
  module = "pmsi",
  what = "data",
  query = list(DATENT = c("2024-01-01", "2024-01-31")),
  fields = c(
    "PATID", "EVTID", "ELTID", "DATENT", "DATSORT", "SEJUM", "SEJUF",
    "SRC", "DALL"
  ),
  process = FALSE
)

pmsi <- pmsi_normalize(raw_pmsi)
pmsi$main
pmsi$actes
pmsi$diag

pmsi_all_sources <- pmsi_normalize(raw_pmsi, source_policy = "all")
```

`pmsi_normalize()` returns exactly `list(main, actes, diag)`. Its default
`source_policy = "c_over_dw"` applies the PMSI rule `C > DW` within each
`PATID + EVTID + SEJUM + SEJUF`: `DW` is removed where `C` exists and remains
the fallback otherwise. The rule applies to the source rows behind `main` and
`diag`, so a dropped `DW` row contributes no diagnosis. `actes` keeps every
source row: whether a `DW` row carries actes its `C` row lacks is not measured
yet. `source_policy = "all"` retains every source row. Event limits inherited by
`actes` and `diag` are always derived from the complete `main` before that
policy is applied. `pmsi_normalize()` reuses `label_pmsi()` to add the
matching CIM-10 `CODE_LABEL` to `diag` and CCAM/CDAM `CODEACTE_LABEL` to
`actes`. Original codes and rows are preserved; unknown codes receive a
missing label.

The same choice is available without breaking the retrieval flow:

```r
pmsi_all_sources <- edsan_get(
  module = "pmsi",
  what = "data",
  query = list(DATENT = c("2024-01-01", "2024-01-31")),
  source_policy = "all"
)
```

Passing `process = FALSE` to `edsan_get()` instead keeps the raw payload
available when retrieval and normalization need to be audited separately.

```r
raw_biol <- edsan_get(
  module = "biol",
  what = "data",
  query = list(DATEXAM = "{2024-01-01,2024-01-31}"),
  process = FALSE
)

biology <- biol_normalize(raw_biol)
```

`biol_normalize()` reuses `label_biol()` to add the matching
`TYPEANA_LABEL`. Original analyte codes and rows are preserved; unknown codes
receive a missing label.

## Pancarte measurements

Retrieve measurements for a stay:

```r
measurements <- edsan_get("pancarte", query = list(EVTID = "123456789"))
```

An interval supplied through `DATEMES` also supplies the time-batching bounds;
separate `start_date` and `end_date` arguments are not required:

```r
measurements <- edsan_get(
  "pancarte",
  query = list(DATEMES = "{2024-01-01,2024-12-31}"),
  periods_by = "6 months"
)
```

This starts with two six-month requests. If a request exceeds the backend
limit, retrieval retries the remaining period with smaller time windows.

The result contains one row per measurement through `pancarte_normalize()`.
Raw responses are lists of 15-field records. Their outer names are transport
keys; `ELTID` is read from each record, and several measurements may share it.
No measurement is removed on that basis.

`DATEMES` keeps the complete measurement timestamp, with `HEURE_DATEMES` for an
explicitly supplied time. Measurement and stay dates use the same
`Europe/Paris` datetime convention as PMSI. The date-only `JOURMES` is omitted
from normalized output. `RES` becomes `STRRES`; `NUMRES` and `PATAGE` are
numeric. Original `TYPE` codes are retained
and enriched with `TYPE_LABEL` from `edsan_reference("pancarte")`. Unknown types
keep their rows with a missing label. No unit is inferred from a type code.

Use `process = FALSE` to keep the raw records, including `JOURMES` and `RES`,
for inspection or later normalization. Pancarte is available in event bundles
as `bundle$sources$pancarte` and is included by `modules = "all"`.

```r
# Keep the source payload and normalize it separately.
raw <- edsan_get("pancarte", query = list(EVTID = "123456789"), process = FALSE)
measurements <- pancarte_normalize(raw)

# Inspect the complete type reference.
type_reference <- edsan_reference("pancarte")

# Include measurements with clinical documents in an event bundle.
bundle <- edsan_get_event_bundle("123456789", modules = c("doceds", "pancarte"))
bundle$sources$pancarte
```

## Reference mappings

`edsan_reference_catalog()` lists the mappings distributed with the package.
`edsan_reference()` returns one normalized mapping as a tibble.
`doceds_normalize()`, `pmsi_normalize()`, `biol_normalize()`, and
`pancarte_normalize()` apply their labelling helpers automatically. The same
helpers can enrich older normalized artifacts while preserving source codes.

`label_doceds()` uses the `rectypes` reference to add `RECTYPE_LABEL`.
Use `edsan_reference()` to join `ghm`, `modeent`, and `modesort` explicitly
to `pmsi$main`. The `bact` reference is also available for explicit joins
with bacteriology data. Unmatched codes keep their rows with an `NA` label.

```r
edsan_reference_catalog()

labelled_pmsi <- label_pmsi(pmsi)
labelled_pmsi$diag
labelled_pmsi$actes

biology_labelled <- label_biol(biology)
```

`label_biol()` uses `TYPEANA` for the biology reference. `label_pmsi()` uses
`diag = CODE` for CIM-10 and
`NOMENCLATURE + CODEACTE` for the combined acts reference, which covers CCAM,
CDAM, CSARR, and NGAP. Unmatched codes
are retained with an `NA` label. The underlying references remain available
for custom joins:

```r
actes_ref <- edsan_reference("actes")
actes_labelled <- dplyr::left_join(
  pmsi$actes,
  actes_ref,
  by = c("NOMENCLATURE", "CODEACTE")
)
```

## Identifier correspondence

`edsan_ct()` resolves one explicit identifier type at a time. Results use real
identifier names and can be joined directly:

```r
evtids <- edsan_ct(iep, from = "IEP")
patient_ids <- edsan_ct(evtid, from = "EVTID", identity = TRUE)

dplyr::left_join(stays, patient_ids, by = "EVTID")
```

The four direct directions are `IPP -> PATID`, `PATID -> IPP`, `IEP -> EVTID`,
and `EVTID -> IEP`. A valid response without a correspondence is retained as
`status = "not_found"`; network, authentication, HTTP, and malformed-response
failures remain errors.

For EVTID input, `identity = TRUE` adds patient identity and raises an
error if a stay maps to multiple PATIDs. Set `force = TRUE` to keep one
row per candidate PATID for those stays.

## Event bundles

`edsan_get_event_bundle()` retrieves the normalized output of several modules for one
`EVTID`. Each module follows its normal `edsan_get()` retrieval and field
defaults; the bundle layer adds no clinical or content filtering after
normalization. By default it uses every module in `edsan_source_catalog()`; callers
may instead request modules explicitly.

```r
bundle <- edsan_get_event_bundle("123456789")

bundle <- edsan_get_event_bundle(
  "123456789",
  modules = c("doceds", "pmsi", "biol")
)

bundle$sources$doceds
bundle$sources$pmsi$main
bundle$sources$pmsi$actes
bundle$sources$pmsi$diag
bundle$sources$biol
```

Both retrieval functions accept `include_observations`. The default
`NULL` skips CORA retrieval. Pass active codes from
`cora_observation_catalog()` or use `"all"` for every active type.

```r
bundles <- edsan_get_event_bundles(
  c("123456789", "987654321"),
  modules = c("pmsi", "doceds"),
  include_observations = "DIET"
)
```

This requires CORA and EDSaN CT access. CORA rows appear in each bundle's
`sources$doceds` with `SOURCE = "CORA"`. If `modules` omits
`"doceds"`, that table contains CORA rows only. For existing bundles, use
`cora_get_observations()` and `cora_add_observations()`.
See the [CORA observations guide](docs/source-access/cora-observations.md).

`edsan_get_event_bundle()` is a wrapper around `edsan_get_event_bundles()`: it retrieves
through the same code path and only unwraps the single bundle, so normalization
and reference labels are identical in both forms. `bundle$sources$biol`
therefore carries `TYPEANA_LABEL` and the PMSI tables carry their CIM-10 and
CCAM/CDAM labels. `edsan_event_bundles()` also labels a `biol` source that
carries `TYPEANA` without `TYPEANA_LABEL`, so bundles assembled from biology
artifacts normalized before labelling existed expose the same columns. It also
renames legacy `BIOL_ID` and `VIRO_ID` columns to canonical `ELTID`.

When normalized sources are already available, construct the bundle locally:

```r
sources <- list(pmsi = pmsi, biol = biology)
local_bundle <- edsan_event_bundle("123456789", sources)
```

Printing the bundle reports compact row counts while leaving the normalized
source objects unchanged. Retrieval is fail-fast: if one requested module
fails, `edsan_get_event_bundle()` does not return a silently partial bundle.

`edsan_render_event_bundle()` serializes the retrieved object to neutral JSON. By
default every source already present in the bundle is rendered; callers may
select whole retrieved sources without triggering new EDSAN calls.

```r
full_context <- edsan_render_event_bundle(bundle)

compact_context <- edsan_render_event_bundle(
  bundle,
  pretty = FALSE
)

documents_and_biology <- edsan_render_event_bundle(
  bundle,
  sources = c("doceds", "biol")
)
```

The renderer preserves all rows and columns of the selected sources. It does
not decide which information is clinically relevant and does not construct a
model-specific prompt.

## CORA and ICCA

Use `cora_query()` for read-only CORA SQL. Use `icca_get()` for EVTID-keyed
ICCA retrieval and `icca_query()` for unrestricted read-only ICCA queries.
Use `cora_get_diet()` for CORA diet observations by IEP or EVTID.
Use `cora_describe_table()` and `cora_dig()` to explore CORA, and
`icca_catalog()`, `icca_describe()`, and `icca_relations()` to explore ICCA.

```r
# Inspect a CORA table, then query its schema explicitly.
cora_describe_table("CORA_REC.MY_TABLE")
cora_rows <- cora_query(
  "SELECT * FROM CORA_REC.MY_TABLE WHERE ROWNUM <= 10"
)

# Retrieve a known ICCA source by EDSaN stay identifier.
ventilation <- icca_get(
  evtids = c("123456789"),
  source = "DAR.PatientVentilation"
)

# Use a direct read-only query when retrieval by EVTID is not the intended path.
icca_rows <- icca_query(
  "SELECT TOP 10 * FROM DAR.PatientVentilation"
)
```

For repeated queries or dbplyr exploration, `db_connect()` opens a persistent
DBI connection using the same source-specific credentials and driver setup.
It supports `"cora"`, `"icca"` (`instance = "adult"` or `"ped"`), and
`"softalmo"`. You own the returned connection and must close it with
`DBI::dbDisconnect()` when finished.

```r
con <- db_connect("cora")
tryCatch({
  # Requires the optional dbplyr package. Collect results before disconnecting.
  sejour <- dplyr::tbl(con, dbplyr::in_schema("CORA_REC", "TB_SEJOUR"))
  dplyr::collect(utils::head(sejour, 10))
}, finally = DBI::dbDisconnect(con))

con <- db_connect("icca", instance = "ped")
tryCatch(
  icca_query("SELECT TOP 10 * FROM dbo.D_Encounter", connection = con),
  finally = DBI::dbDisconnect(con)
)

con <- db_connect("softalmo")
tryCatch(
  DBI::dbGetQuery(con, "SELECT 1 AS ok"),
  finally = DBI::dbDisconnect(con)
)
```

Additional options are forwarded to the existing factories: CORA accepts
`ojdbc_jar` and `ks_path`. ICCA accepts `driver`, `database`, and `tds_version`.
Softalmo reads the `db.softalmo.*` entries from the active d2imr keystore and
opens the `Softalmo` database. It uses the `SQL Server` ODBC driver on Windows
and FreeTDS elsewhere. You can override `driver`, `database`, `tds_version`,
and `ks_path`.
Queries without a supplied connection still open and close their own transient
connection.

## Deprecated names

The former names remain temporarily available and emit deprecation warnings.
They delegate to the canonical implementations:

| Former name | Canonical name |
| --- | --- |
| `get_edsan()` | `edsan_get()` |
| `edsan_sources()` | `edsan_source_catalog()` |
| `edsan_references()` | `edsan_reference_catalog()` |
| `build_event_bundle()`, `build_event_bundles()` | `edsan_event_bundle()`, `edsan_event_bundles()` |
| `get_event_bundle()`, `get_event_bundles()` | `edsan_get_event_bundle()`, `edsan_get_event_bundles()` |
| `render_event_bundle()` | `edsan_render_event_bundle()` |
| `process_doceds()` | `doceds_normalize()` |
| `process_pmsi()` | `pmsi_normalize()` |
| `process_biol()` | `biol_normalize()` |
| `process_viro()` | `viro_normalize()` |
| `query_cora()` | `cora_query()` |
| `get_cora_diet()` | `cora_get_diet()` (adds observation metadata columns) |
| `get_icca()` | `icca_get()` |
| `query_icca()` | `icca_query()` |
| `edsan_pseudonymize()`, `edsan_reidentify()` | `edsan_ct()` |

## Trimming DOCEDS boilerplate

For contextual document trimming, `redsan` provides `trim_doceds_onnx()`, backed
by a compatible versioned runtime artifact from `edsan-doc-trimmer`.

It can be applied at any level of granularity:

```r
# 1. On a simple data frame or tibble (adds RECTXT_TRIMMED, TRIM_REDUCTION_PCT,
#    TRIM_PRESERVED_INTERVALS, and TRIM_EXECUTION_PROVIDER)
clean_table <- trim_doceds_onnx(bundle$sources$doceds)

# 2. Directly on a character vector of texts
clean_texts <- trim_doceds_onnx(bundle$sources$doceds$RECTXT)

# 3. On a single event bundle
clean_bundle <- trim_doceds_onnx(bundle)

# 4. Across a cohort, with checkpoints for resuming an interrupted run
clean_cohort <- trim_doceds_onnx(denut, checkpoint_dir = "trim-checkpoints")
```

The worker processes non-empty texts in chunks of 500 documents by default
and maps results back by document identity. Empty DOCEDS tables receive the
same four output columns without starting the worker. If you set
`checkpoint_dir`, rerunning the same call reuses validated chunks.
Checkpoints contain patient text and document identifiers.

Set `REDSAN_PYTHON_PATH` to select a Python executable with `onnxruntime`,
`tokenizers`, and `numpy` installed, or pass `python_exe` for a single call.

The versioned runtime artifact must contain the model, tokenizer, worker, and an
`artifact.json` manifest declaring the compatible worker contract. `redsan`
validates request/result identity and verifies that every reported preserved
interval matches the original text exactly. `trimmed_text` must contain those
ordered interval contents without introducing other text, while the worker owns
their whitespace assembly. Model choice and inference rules remain owned by the
runtime artifact.

Install a release archive once; each version gets its own folder in the user
cache, so versions coexist and the highest installed one runs:

```r
edsan_install_trimmer("path/to/edsan-doc-trimmer-1.3.0.zip")
edsan_trimmer_versions()                    # version, path, selected
Sys.setenv(EDSAN_TRIMMER_VERSION = "1.2.0") # pin an installed version
```

`EDSAN_TRIMMER_PATH` names an extracted artifact anywhere and takes precedence
over the cache. Every `trim_doceds_onnx()` call prints
`edsan-doc-trimmer <version> (<path>)` for the artifact it used. The cache
layout and discovery order are specified in
[ADR 0002](docs/adr/0002-versioned-trimmer-cache.md).

Before a release claims compatibility with a specific artifact, install the
package candidate and run the acceptance gate against that exact unpacked
artifact and Python environment:

```sh
Rscript tools/check_doceds_trimmer_artifact.R /path/to/python /path/to/versioned/artifact X.Y.Z
```

`X.Y.Z` is the `artifact_version` the release claims; the gate fails if the
manifest names another version.

This invokes the artifact through the public `trim_doceds_onnx()` interface and
fails unless the versioned protocol, output schema, identity mapping, and exact
source grounding are accepted. Protocol-fixture unit tests do not substitute for
this gate. Model development and behavior are documented in the
[`edsan-doc-trimmer`](https://github.com/FrancescoMonti-source/edsan-doc-trimmer) repository.

## Privacy

Request only the fields needed for the task. Keep patient-derived exports,
clinical text, and analysis artifacts outside version control. Prefer aggregate
counts in logs and examples.
