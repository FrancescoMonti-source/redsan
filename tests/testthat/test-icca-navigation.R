test_that("ICCA source names are schema-qualified and aliases stay convenient", {
  expect_identical(
    redsan:::.icca_normalize_source("assessment")$qualified,
    "DAR.PtAssessment"
  )
  expect_identical(
    redsan:::.icca_normalize_source("CISReportingDB.DAR.PatientAssessment")$qualified,
    "DAR.PatientAssessment"
  )
  expect_error(redsan:::.icca_normalize_source("PatientAssessment"), "schema.object")
})

test_that("ICCA relation directions preserve the referencing and referenced objects", {
  edges <- tibble::tibble(
    relation_type = c("view_dependency", "view_dependency", "foreign_key"),
    from_schema = c("DAR", "DAR", "dbo"),
    from_object = c("PatientAssessment", "PtAssessment", "PtAssessment"),
    from_type = c("view", "view", "table"),
    to_schema = c("DAR", "dbo", "dbo"),
    to_object = c("PtAssessment", "PtAssessment", "D_Encounter"),
    to_type = c("view", "table", "table")
  )
  testthat::local_mocked_bindings(
    .icca_relation_rows = function(connection) edges,
    .package = "redsan"
  )
  relations <- function(source, direction = "both") {
    icca_relations(source, direction, connection = "mock")
  }

  view <- "DAR.PtAssessment"
  table_name <- "dbo.PtAssessment"
  expect_identical(relations(view, "depends_on"), edges[2, ])
  expect_identical(relations(view, "used_by"), edges[1, ])
  expect_identical(relations(table_name, "used_by"), edges[2, ])
  expect_identical(relations(table_name, "depends_on"), edges[3, ])
  expect_identical(relations(view, "out"), relations(view, "depends_on"))
  expect_identical(relations(view, "in"), relations(view, "used_by"))
  expect_identical(relations(view), edges[1:2, ])
  expect_identical(relations(NULL), edges)
})

test_that("ICCA link choice prefers encounterId and requires explicit broader linkage", {
  object <- tibble::tibble(
    has_encounter_id = TRUE,
    has_patient_id = TRUE,
    has_episode_id = FALSE
  )
  expect_identical(redsan:::.icca_choose_link(object, "auto"), "encounterId")
  expect_identical(redsan:::.icca_choose_link(object, "patientId"), "patientId")

  broader <- tibble::tibble(
    has_encounter_id = FALSE,
    has_patient_id = TRUE,
    has_episode_id = TRUE
  )
  expect_error(redsan:::.icca_choose_link(broader, "auto"), "Specify `link` explicitly")
  expect_identical(redsan:::.icca_choose_link(broader, "episodeId"), "episodeId")
})

test_that("generic ICCA retrieval queries any encounter-linked object", {
  seen <- NULL
  fake_reidentify <- function(ids, id_type, env, ks_path) {
    tibble::tibble(
      EVTID = ids,
      IEP = "IEP-1",
      status = "matched",
      n_matches = 1L
    )
  }
  fake_metadata <- function(source, connection, query) {
    tibble::tibble(
      schema_name = "DAR",
      object_name = "PatientVentilation",
      type_desc = "VIEW",
      n_columns = 43L,
      has_encounter_id = TRUE,
      has_patient_id = FALSE,
      has_episode_id = FALSE
    )
  }
  fake_query <- function(sql, params = NULL, connection = NULL) {
    if (grepl("D_Encounter", sql, fixed = TRUE)) {
      return(tibble::tibble(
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
    seen <<- list(sql = sql, params = params)
    tibble::tibble(encounterId = 11L, chartTime = as.POSIXct("2026-01-01"), value = 5)
  }

  out <- redsan:::.icca_get_source(
    "EVT-1",
    source = "DAR.PatientVentilation",
    reidentify = fake_reidentify,
    query = fake_query,
    metadata = fake_metadata
  )

  expect_match(seen$sql, "DAR].[PatientVentilation", fixed = TRUE)
  expect_identical(seen$params, 11L)
  expect_identical(out$EVTID, "EVT-1")
  expect_identical(out$value, 5)
})

test_that("generic retrieval accepts another D_Encounter key only explicitly", {
  object <- tibble::tibble(
    has_encounter_id = FALSE,
    has_patient_id = TRUE,
    has_episode_id = TRUE
  )
  expect_identical(redsan:::.icca_choose_link(object, "patientId"), "patientId")
  expect_error(redsan:::.icca_choose_link(object, "auto"), "broader linkage")
})

test_that("public icca_get no longer whitelists clinical sources", {
  expect_s3_class(icca_get(character(), source = "DAR.PatientVentilation"), "tbl_df")
  expect_s3_class(icca_get(character(), source = "dbo.PtLabResult"), "tbl_df")
  expect_s3_class(icca_get(character(), source = "assessment"), "tbl_df")
  expect_s3_class(icca_get(character(), source = "medication"), "tbl_df")
})

test_that("icca_catalog search ignores case in object and column names", {
  rows <- tibble::tibble(
    schema_name = "DAR",
    object_name = c("PtAssessment", "PtMedication"),
    type = "table", n_columns = 1L,
    has_encounter_id = TRUE, has_patient_id = FALSE, has_episode_id = FALSE,
    ordinal_position = 1L, column_name = c("chartTime", "isPrescribed"),
    data_type = "int", max_length = 4L, precision = 10L, scale = 0L,
    is_nullable = FALSE
  )
  testthat::local_mocked_bindings(
    .icca_catalog_rows = function(connection) rows,
    .package = "redsan"
  )
  found <- function(search) icca_catalog(search, connection = "mock")$object_name

  expect_identical(found("dar.ptassess"), "PtAssessment")
  expect_identical(found("PTASSESSMENT"), "PtAssessment")
  expect_identical(found("isprescribed"), "PtMedication")
  expect_identical(found("absent"), character())
})
