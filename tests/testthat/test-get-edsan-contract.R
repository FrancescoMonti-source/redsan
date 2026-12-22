test_that("module date keys prevent cross-source retrieval", {
  expect_error(
    edsan_get("pmsi", query = list(RECDATE = "{2024-01-01,2024-01-31}")),
    "pmsi module only supports DATENT and DATSORT"
  )
})

test_that("get_edsan forwards PMSI source_policy to normalization", {
  raw <- list(
    list(
      PATID = "P1", EVTID = "E1", ELTID = "L1",
      SEJUM = "U1", SEJUF = "F1", SRC = "DW"
    ),
    list(
      PATID = "P1", EVTID = "E1", ELTID = "L2",
      SEJUM = "U1", SEJUF = "F1", SRC = "C"
    )
  )
  testthat::local_mocked_bindings(
    .edsan_call = function(...) list(ok = TRUE, value = raw, error = NULL),
    .package = "redsan"
  )

  default <- edsan_get("pmsi")
  all_sources <- edsan_get("pmsi", source_policy = "all")

  expect_identical(
    list(default = default$main$ELTID, all = all_sources$main$ELTID),
    list(default = "L2", all = c("L1", "L2"))
  )
})

test_that("numeric identifier queries keep their non-scientific form", {
  observed_query <- NULL
  testthat::local_mocked_bindings(
    .edsan_call = function(module, query, what, fields = NULL, ...) {
      observed_query <<- query
      list(
        ok = TRUE,
        value = data.frame(
          PATID = numeric(),
          EVTID = numeric(),
          ELTID = numeric()
        ),
        error = NULL
      )
    },
    .package = "redsan"
  )

  edsan_get(
    "doceds",
    query = list(EVTID = c(100000, 200000))
  )

  expect_identical(observed_query$EVTID, "100000 OR 200000")
})

test_that("biology results returned in table form survive combination", {
  reference <- edsan_reference("bio")
  known_code <- reference$TYPEANA[[1L]]
  flat <- data.frame(
    PATID = "P1",
    EVTID = c("E1", "E1"),
    BIOL_ID = c("B1", "B2"),
    TYPEANA = c(known_code, "FAIT_MAISON"),
    NUMRES = c(4.2, 1),
    stringsAsFactors = FALSE
  )
  testthat::local_mocked_bindings(
    .edsan_call = function(...) list(ok = TRUE, value = flat, error = NULL),
    .package = "redsan"
  )

  out <- edsan_get("biol", query = list(EVTID = "E1"))

  expect_identical(nrow(out), 2L)
  expect_identical(out$ELTID, c("B1", "B2"))
  expect_false("BIOL_ID" %in% names(out))
  expect_identical(
    out$TYPEANA_LABEL,
    c(reference$TYPEANA_LABEL[[1L]], NA_character_)
  )
})

test_that("biology results returned as exam lists still flatten across batches", {
  raw <- list(
    L1 = list(
      PATID = "P1", EVTID = "E1", ELTID = "L1",
      RESULTATS = data.frame(TYPEANA = "FAIT_MAISON", NUMRES = 1)
    )
  )
  testthat::local_mocked_bindings(
    .edsan_call = function(...) list(ok = TRUE, value = raw, error = NULL),
    .package = "redsan"
  )

  out <- edsan_get("biol", query = list(EVTID = "E1"))

  expect_identical(nrow(out), 1L)
  expect_identical(out$EVTID, "E1")
  expect_true("TYPEANA_LABEL" %in% names(out))
})
test_that("get_edsan delegates to the canonical retrieval function", {
  fake_get <- function(...) list(...)
  testthat::local_mocked_bindings(edsan_get = fake_get, .package = "redsan")

  legacy <- NULL
  expect_warning(
    legacy <- get_edsan(module = "biol", query = list(EVTID = "E1")),
    "use `edsan_get\\(\\)`"
  )
  expect_identical(legacy$module, "biol")
  expect_identical(legacy$query, list(EVTID = "E1"))
})

test_that("requesting SRC without its unit columns fails before any request", {
  calls <- 0L
  testthat::local_mocked_bindings(
    .edsan_call = function(...) {
      calls <<- calls + 1L
      raw <- list(list(PATID = "P1", EVTID = "E1", SRC = "C"))
      list(ok = TRUE, value = raw, error = NULL)
    },
    .package = "redsan"
  )
  get_src <- function(...) {
    edsan_get("pmsi", query = list(EVTID = "E1"), fields = "PATID,EVTID,SRC", ...)
  }

  expect_error(get_src(), "SEJUM, SEJUF")
  expect_identical(calls, 0L)

  expect_length(get_src(process = FALSE), 1L)
  expect_identical(calls, 1L)
})

test_that("a repeated identifier is requested once", {
  requested <- character()
  testthat::local_mocked_bindings(
    .edsan_call = function(module, query, what, fields = NULL, ...) {
      ids <- strsplit(query$EVTID, " OR ", fixed = TRUE)[[1L]]
      requested <<- c(requested, query$EVTID)
      raw <- lapply(ids, function(id) {
        list(PATID = "P1", EVTID = id, ELTID = paste0("L", id),
             DATENT = "2024-01-01", DATSORT = "2024-01-02", DALL = "01:A41")
      })
      list(ok = TRUE, value = raw, error = NULL)
    },
    .package = "redsan"
  )

  out <- edsan_get("pmsi", query = list(EVTID = c("1", "2", "1", "3")), max_in_ids = 2)
  edsan_get("pmsi", query = list(EVTID = "1 OR 2 OR 1"), max_in_ids = 2)

  expect_identical(requested, c("1 OR 2", "3", "1 OR 2"))
  expect_identical(out$diag$EVTID, c("1", "2", "3"))
})
