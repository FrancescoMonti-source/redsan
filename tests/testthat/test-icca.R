test_that("ICCA validation accepts reads and rejects writes", {
  expect_identical(
    redsan:::.icca_validate_read_query("SELECT TOP 0 * FROM dbo.D_Encounter;"),
    "SELECT TOP 0 * FROM dbo.D_Encounter"
  )
  expect_error(redsan:::.icca_validate_read_query("DELETE FROM dbo.D_Encounter"), "read-only")
  expect_error(redsan:::.icca_validate_read_query("SELECT 1; SELECT 2"), "exactly one")
})

test_that("ICCA query binds positional parameters", {
  seen <- NULL
  out <- redsan:::.icca_query(
    "SELECT encounterId FROM dbo.D_Encounter WHERE encounterNumber IN (?, ?)",
    params = c("100", "200"),
    connection = structure(list(), class = "fake_connection"),
    execute = function(connection, sql, params) {
      seen <<- params
      data.frame(encounterId = c(1L, 2L))
    }
  )
  expect_identical(seen, list("100", "200"))
  expect_identical(out$encounterId, c(1L, 2L))
})

test_that("empty EVTID input never contacts CT or SQL", {
  ct_called <- FALSE
  sql_called <- FALSE
  out <- redsan:::.icca_get_encounter(
    character(),
    reidentify = function(...) { ct_called <<- TRUE; stop("unexpected") },
    query = function(...) { sql_called <<- TRUE; stop("unexpected") }
  )
  expect_false(ct_called)
  expect_false(sql_called)
  expect_identical(nrow(out), 0L)
})

test_that("get_icca uses transient IEPs and returns EVTIDs", {
  seen <- NULL
  fake_reidentify <- function(ids, id_type, env, ks_path) {
    tibble::tibble(
      EVTID = ids,
      IEP = c("IEP-1", "IEP-2"),
      status = "matched",
      n_matches = 1L
    )
  }
  fake_query <- function(sql, params, connection) {
    seen <<- list(sql = sql, params = params)
    data.frame(
      encounterId = c(11L, 22L),
      patientId = c(1L, 2L),
      episodeId = c(101L, 202L),
      encounterNumber = c("IEP-2", "IEP-1"),
      gender = c("F", "M"),
      primaryDiagnosis = c("A", "B"),
      isArchived = c(FALSE, TRUE),
      systemId = c(7L, 7L)
    )
  }
  out <- redsan:::.icca_get_encounter(
    c("EVT-1", "EVT-2"),
    reidentify = fake_reidentify,
    query = fake_query
  )
  expect_identical(seen$params, c("IEP-1", "IEP-2"))
  expect_false(grepl("lifeTimeNumber|firstName|lastName|dateOfBirth|accountNumber", seen$sql))
  expect_identical(out$EVTID, c("EVT-2", "EVT-1"))
  expect_false("encounterNumber" %in% names(out))
})

test_that("public icca_get consumes canonical EDSaN CT correspondences", {
  fake_ct_call <- function(api_fct, api_type, api_query, env, ks_path) {
    expect_identical(api_fct, "getEDSaNToHISCorrespondences")
    expect_identical(api_type, "CPAGE")
    expect_identical(api_query, "EVT-1")
    list(`EVT-1` = list(CPAGE = "IEP-1"))
  }
  fake_query <- function(sql, params = NULL, connection = NULL) {
    expect_match(sql, "D_Encounter", fixed = TRUE)
    expect_identical(params, "IEP-1")
    tibble::tibble(
      encounterId = 11L,
      patientId = 1L,
      episodeId = 101L,
      encounterNumber = "IEP-1",
      gender = "F",
      primaryDiagnosis = NA_character_,
      isArchived = FALSE,
      systemId = 7L
    )
  }
  testthat::local_mocked_bindings(
    .edsan_ct_call = fake_ct_call,
    icca_query = fake_query,
    .package = "redsan"
  )

  out <- icca_get(
    "EVT-1",
    source = "encounter",
    connection = structure(list(), class = "fake_connection")
  )

  expect_identical(out$EVTID, "EVT-1")
  expect_identical(out$encounterId, 11L)
  expect_false("encounterNumber" %in% names(out))
})

test_that("get_icca trusts multiple mappings returned by CT", {
  fake_multiple <- function(ids, id_type, env, ks_path) {
    tibble::tibble(
      EVTID = c("EVT-1", "EVT-1"),
      IEP = c("IEP-1", "IEP-2"),
      status = "multiple_matches",
      n_matches = 2L
    )
  }
  out <- redsan:::.icca_get_encounter(
    "EVT-1",
    reidentify = fake_multiple,
    query = function(sql, params, connection) {
      expect_identical(params, c("IEP-1", "IEP-2"))
      data.frame(
        encounterId = c(1L, 2L),
        patientId = c(10L, 10L),
        episodeId = c(100L, 200L),
        encounterNumber = c("IEP-1", "IEP-2"),
        gender = c("F", "F"),
        primaryDiagnosis = c("A", "B"),
        isArchived = c(FALSE, FALSE),
        systemId = c(7L, 7L)
      )
    }
  )
  expect_identical(out$EVTID, c("EVT-1", "EVT-1"))
})

test_that("missing CT mappings produce no SQL query", {
  sql_called <- FALSE
  out <- redsan:::.icca_get_encounter(
    "EVT-1",
    reidentify = function(ids, id_type, env, ks_path) {
      tibble::tibble(
        EVTID = ids,
        IEP = NA_character_,
        status = "not_found",
        n_matches = 0L
      )
    },
    query = function(...) { sql_called <<- TRUE; stop("unexpected") }
  )
  expect_false(sql_called)
  expect_identical(nrow(out), 0L)
})

test_that("empty assessment and medication inputs never contact CT or SQL", {
  for (source in c("assessment", "medication")) {
    ct_called <- FALSE
    sql_called <- FALSE
    out <- redsan:::.icca_get_detail(
      character(),
      source = source,
      reidentify = function(...) { ct_called <<- TRUE; stop("unexpected") },
      query = function(...) { sql_called <<- TRUE; stop("unexpected") }
    )
    expect_false(ct_called)
    expect_false(sql_called)
    expect_identical(nrow(out), 0L)
    expect_true("EVTID" %in% names(out))
  }
})

test_that("assessment retrieval uses DAR and preserves ICCA long rows", {
  seen_detail_sql <- NULL
  fake_reidentify <- function(ids, id_type, env, ks_path) {
    tibble::tibble(
      EVTID = ids,
      IEP = "IEP-1",
      status = "matched",
      n_matches = 1L
    )
  }
  fake_query <- function(sql, params, connection) {
    if (grepl("D_Encounter", sql, fixed = TRUE)) {
      return(data.frame(
        encounterId = 11L,
        patientId = 1L,
        episodeId = 101L,
        encounterNumber = "IEP-1",
        gender = "F",
        primaryDiagnosis = NA_character_,
        isArchived = FALSE,
        systemId = 7L
      ))
    }

    seen_detail_sql <<- sql
    expect_identical(params, 11L)
    data.frame(
      ptAssessmentId = c(1L, 2L),
      encounterId = c(11L, 11L),
      cisPtInterventionId = c("INT-1", "INT-1"),
      interventionId = c(50L, 50L),
      attributeId = c(100L, 101L),
      valueString = c("A", "B")
    )
  }

  out <- redsan:::.icca_get_detail(
    "EVT-1",
    source = "assessment",
    reidentify = fake_reidentify,
    query = fake_query
  )

  expect_match(seen_detail_sql, "CISReportingDB.DAR.PtAssessment", fixed = TRUE)
  expect_identical(out$EVTID, c("EVT-1", "EVT-1"))
  expect_identical(out$cisPtInterventionId, c("INT-1", "INT-1"))
  expect_identical(out$attributeId, c(100L, 101L))
  expect_false("encounterNumber" %in% names(out))
})

test_that("medication retrieval uses DAR and preserves ICCA long rows", {
  seen_detail_sql <- NULL
  fake_reidentify <- function(ids, id_type, env, ks_path) {
    tibble::tibble(
      EVTID = ids,
      IEP = "IEP-1",
      status = "matched",
      n_matches = 1L
    )
  }
  fake_query <- function(sql, params, connection) {
    if (grepl("D_Encounter", sql, fixed = TRUE)) {
      return(data.frame(
        encounterId = 11L,
        patientId = 1L,
        episodeId = 101L,
        encounterNumber = "IEP-1",
        gender = "F",
        primaryDiagnosis = NA_character_,
        isArchived = FALSE,
        systemId = 7L
      ))
    }

    seen_detail_sql <<- sql
    expect_identical(params, 11L)
    data.frame(
      ptMedicationId = c(1L, 2L),
      encounterId = c(11L, 11L),
      cisPtInterventionId = c("MED-1", "MED-1"),
      interventionId = c(60L, 60L),
      attributeId = c(200L, 201L),
      valueString = c("dose", "route"),
      isPrescribed = c(TRUE, TRUE)
    )
  }

  out <- redsan:::.icca_get_detail(
    "EVT-1",
    source = "medication",
    reidentify = fake_reidentify,
    query = fake_query
  )

  expect_match(seen_detail_sql, "CISReportingDB.DAR.PtMedication", fixed = TRUE)
  expect_identical(out$EVTID, c("EVT-1", "EVT-1"))
  expect_identical(out$cisPtInterventionId, c("MED-1", "MED-1"))
  expect_identical(out$attributeId, c(200L, 201L))
  expect_false("encounterNumber" %in% names(out))
})

test_that("public icca_get accepts all validated sources on empty input", {
  expect_s3_class(icca_get(character(), source = "encounter"), "tbl_df")
  expect_s3_class(icca_get(character(), source = "assessment"), "tbl_df")
  expect_s3_class(icca_get(character(), source = "medication"), "tbl_df")
  expect_error(icca_get(character(), source = "other"))
})

test_that("ICCA retrieval splits long value lists below the SQL Server limit", {
  evtids <- as.character(seq_len(2000))
  sizes <- list()
  fake_query <- function(sql, params = NULL, connection = NULL) {
    key <- if (grepl("D_Encounter", sql, fixed = TRUE)) "encounter" else "source"
    sizes[[key]] <<- c(sizes[[key]], length(params))
    expect_identical(lengths(regmatches(sql, gregexpr("?", sql, fixed = TRUE))),
                     length(params))
    if (key == "encounter") {
      return(tibble::tibble(
        encounterId = as.integer(params),
        encounterNumber = params
      ))
    }
    tibble::tibble(encounterId = params, value = params * 2)
  }
  fake_reidentify <- function(ids, ...) tibble::tibble(EVTID = ids, IEP = ids)
  fake_metadata <- function(...) {
    tibble::tibble(has_encounter_id = TRUE, has_patient_id = FALSE,
                   has_episode_id = FALSE)
  }

  detail <- redsan:::.icca_get_detail(
    evtids, "assessment", reidentify = fake_reidentify, query = fake_query
  )
  generic <- redsan:::.icca_get_source(
    evtids, "DAR.PatientVentilation", reidentify = fake_reidentify,
    query = fake_query, metadata = fake_metadata
  )

  expect_identical(sizes$encounter, c(900L, 900L, 200L, 900L, 900L, 200L))
  expect_identical(sizes$source, c(900L, 900L, 200L, 900L, 900L, 200L))
  expect_identical(detail$EVTID, evtids)
  expect_identical(detail$value, as.integer(evtids) * 2)
  expect_identical(generic$EVTID, evtids)
})
