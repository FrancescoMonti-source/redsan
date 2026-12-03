# DOCEDS runtime validation

`check_doceds_trimmer_artifact.R` checks an installed, versioned
`edsan-doc-trimmer` artifact through the R integration. It accepts any version
the package validator accepts; pass an optional third argument to require an
exact `artifact_version`. See the script for arguments and required runtime
files.

Model training, annotation, review, and inference policy live in
`edsan-doc-trimmer`. The retired regex trimmer's exploration, family
measurement, prose audit, and manual reviewer workflows are no longer maintained.

# GHM severity tables

`build_ghm_cma_tables.py` reads volume 1 of a year's GHM manual (PDF from the
Bulletin officiel) and writes the tables `cora_ghs_fallback()` uses to
`inst/extdata/ghm-cma/<year>/`. Run it once per campaign:

    python tools/build_ghm_cma_tables.py manuel-ghm-vol1-2027.pdf 2027

It needs `pdftotext` and the Python package `pdfplumber`. Compare the printed
row counts with the previous year before committing the new folder, and add the
version's dates to `.GHM_CMA_VERSIONS` in `R/cora-ghs-fallback.R`.
