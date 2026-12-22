test_that("process_pmsi detects raw-export shape and parsing drift", {
  raw <- list(
    list(
      PATID = "P1",
      EVTID = "E1",
      ELTID = "L1",
      DATENT = "2024-01-01 08:30",
      DATSORT = "2024-01-03",
      PATAGE = "44",
      PATSEX = "M",
      SEJUM = "2024-01-01",
      SEJUF = "2024-01-03",
      DALL = "01:A41 02:I10",
      CODEACTE1 = "ABCD001",
      DATEACTE1 = "2024-01-02 09:15",
      NOMENCLATURE1 = "CCAM",
      UFPRO1 = "UF1"
    )
  )

  out <- pmsi_normalize(raw)

  expect_named(out, c("main", "actes", "diag"))
  expect_true(all(
    c("PATID", "EVTID", "ELTID", "DATENT", "DATSORT") %in%
      names(out$main)
  ))
  expect_true(all(
    c("EVTID", "CODEACTE", "DATEACTE", "NOMENCLATURE") %in%
      names(out$actes)
  ))
  expect_true(all(
    c("EVTID", "diag", "type_diag", "CODE_LABEL") %in%
      names(out$diag)
  ))
  expect_identical(
    list(
      main_time = as.character(out$main$HEURE_DATENT),
      acte = out$actes[c("CODEACTE", "NOMENCLATURE")],
      acte_time = as.character(out$actes$HEURE_DATEACTE),
      diag = out$diag[c("diag", "type_diag")]
    ),
    list(
      main_time = "08:30:00",
      acte = tibble::tibble(CODEACTE = "ABCD001", NOMENCLATURE = "CCAM"),
      acte_time = "09:15:00",
      diag = tibble::tibble(
        diag = c("A41", "I10"),
        type_diag = c("01", "02")
      )
    )
  )
})

test_that("C replaces DW only at the complete PMSI unit grain", {
  main <- tibble::tibble(
    PATID = c("P1", "P1", "P1", "P1", "P1", "P1", NA, NA, "P3", "P3"),
    EVTID = c("E1", "E1", "E1", "E1", "E1", "E1", "E2", "E2", NA, NA),
    ELTID = paste0("L", 1:10),
    SEJUM = c("U1", "U1", "U2", "U3", "U3", "U3", "U4", "U4", "U5", "U5"),
    SEJUF = c("F1", "F1", "F2", "F3", "F3", "F3", "F4", "F4", "F5", "F5"),
    SRC = c("DW", "C", "DW", "C", "other", NA, "DW", "C", "DW", "C")
  )

  expect_identical(
    prefer_pmsi_src_c_over_dw(main)$ELTID,
    paste0("L", 2:10)
  )
})

test_that("PMSI source policy filters main and diag, not actes; bounds use complete main", {
  raw <- list(
    list(
      PATID = "P1", EVTID = "E1", ELTID = "L1",
      SEJUM = "U1", SEJUF = "F1", SRC = "DW",
      DATENT = "10/01/2024 08:00", DATSORT = "20/01/2024",
      DALL = "01:A41", CODEACTE1 = "ACTE1", DATEACTE1 = "2024-01-12"
    ),
    list(
      PATID = "P1", EVTID = "E1", ELTID = "L2",
      SEJUM = "U1", SEJUF = "F1", SRC = "C",
      DATENT = "02/02/2024 09:00", DATSORT = "03/02/2024",
      DALL = "02:I10", CODEACTE1 = "ACTE2", DATEACTE1 = "2024-02-02"
    ),
    list(
      PATID = "P2", EVTID = "E1", ELTID = "L3",
      SEJUM = "U2", SEJUF = "F2", SRC = "C",
      DATENT = "05/03/2024 09:00", DATSORT = "06/03/2024",
      DALL = "03:J20", CODEACTE1 = "ACTE3", DATEACTE1 = "2024-03-05"
    ),
    list(
      PATID = "P3", EVTID = "E2", ELTID = "L4",
      SEJUM = "U3", SEJUF = "F3", SRC = "DW",
      DATENT = "07/04/2024 09:00", DATSORT = "08/04/2024",
      DALL = "01:K20", CODEACTE1 = "ACTE4", DATEACTE1 = "2024-04-07"
    )
  )

  out <- pmsi_normalize(raw)
  out_all <- pmsi_normalize(raw, source_policy = "all")
  bounds <- lapply(out[c("actes", "diag")], function(table) {
    dplyr::distinct(
      table,
      PATID,
      EVTID,
      DATENT = as.Date(DATENT, tz = "Europe/Paris"),
      DATSORT = as.Date(DATSORT, tz = "Europe/Paris")
    )
  })

  expect_identical(
    list(
      filtered_main = out$main$ELTID,
      complete_main = out_all$main$ELTID,
      actes = out$actes$CODEACTE,
      diag = out$diag$diag,
      actes_all = out_all$actes$CODEACTE,
      diag_all = out_all$diag$diag,
      bounds = bounds
    ),
    list(
      filtered_main = c("L2", "L3", "L4"),
      complete_main = c("L1", "L2", "L3", "L4"),
      actes = c("ACTE1", "ACTE2", "ACTE3", "ACTE4"),
      diag = c("I10", "J20", "K20"),
      actes_all = c("ACTE1", "ACTE2", "ACTE3", "ACTE4"),
      diag_all = c("A41", "I10", "J20", "K20"),
      bounds = list(
        actes = tibble::tibble(
          PATID = c("P1", "P2", "P3"),
          EVTID = c("E1", "E1", "E2"),
          DATENT = as.Date(c("2024-01-10", "2024-03-05", "2024-04-07")),
          DATSORT = as.Date(c("2024-02-03", "2024-03-06", "2024-04-08"))
        ),
        diag = tibble::tibble(
          PATID = c("P1", "P2", "P3"),
          EVTID = c("E1", "E1", "E2"),
          DATENT = as.Date(c("2024-01-10", "2024-03-05", "2024-04-07")),
          DATSORT = as.Date(c("2024-02-03", "2024-03-06", "2024-04-08"))
        )
      )
    )
  )
})

# The shape `d2imr` returns: a JSON answer turned into records keyed by ELTID,
# where `ACTES` is a table and a field the source omits is an empty cell.
pmsi_payload <- function(json) {
  parsed <- jsonlite::fromJSON(json, simplifyVector = FALSE)
  jsonlite::fromJSON(jsonlite::toJSON(parsed))
}

test_that("an act with a missing field leaves the other acts unchanged", {
  raw <- pmsi_payload('{
    "L1": {"PATID": "P1", "EVTID": "E1", "ELTID": "L1", "ACTES": [
      {"CODEACTE": "AAAA001", "UFPRO": "100", "DATEACTE": "2024-01-01", "NOMENCLATURE": "CCAM"},
      {"CODEACTE": "BBBB002", "UFPRO": null, "DATEACTE": "2024-01-02"},
      {"CODEACTE": "CCCC003", "UFPRO": "300", "NOMENCLATURE": "NGAP"}
    ]},
    "L2": {"PATID": "P2", "EVTID": "E2", "ELTID": "L2", "ACTES": [
      {"CODEACTE": "DDDD004", "UFPRO": "400", "DATEACTE": "2024-01-04", "NOMENCLATURE": "CCAM"}
    ]},
    "L3": {"PATID": "P3", "EVTID": "E3", "ELTID": "L3", "ACTES": []}
  }')

  actes <- pmsi_normalize(raw)$actes

  expect_identical(actes$EVTID, c("E1", "E1", "E1", "E2"))
  expect_identical(actes$CODEACTE, c("AAAA001", "BBBB002", "CCCC003", "DDDD004"))
  expect_identical(actes$UFPRO, c("100", NA, "300", "400"))
  expect_identical(actes$NOMENCLATURE, c("CCAM", NA, "NGAP", "CCAM"))
  expect_identical(
    as.character(as.Date(actes$DATEACTE, tz = "Europe/Paris")),
    c("2024-01-01", "2024-01-02", NA, "2024-01-04")
  )
})

test_that("numbered and parallel act fields are paired by position", {
  numbered <- list(list(
    PATID = "P1", EVTID = "E1", ELTID = "L1",
    CODEACTE1 = "AAAA001", CODEACTE2 = "BBBB002", CODEACTE3 = "CCCC003",
    UFPRO1 = "100", UFPRO3 = "300"
  ))
  parallel <- list(list(
    PATID = "P1", EVTID = "E1", ELTID = "L1",
    CODEACTE = c("AAAA001", "BBBB002", "CCCC003"),
    UFPRO = list("100", NULL, "300")
  ))

  for (raw in list(numbered, parallel)) {
    actes <- pmsi_normalize(raw)$actes
    expect_identical(actes$CODEACTE, c("AAAA001", "BBBB002", "CCCC003"))
    expect_identical(actes$UFPRO, c("100", NA, "300"))
  }
})

test_that("act arrays nested under one name keep an empty field empty", {
  raw <- pmsi_payload('{"L1": {
    "PATID": "P1", "EVTID": "E1", "ELTID": "L1",
    "ACTES": {"CODEACTE": ["AAAA001", "BBBB002", "CCCC003"], "UFPRO": ["100", null, "300"]}
  }}')

  actes <- pmsi_normalize(raw)$actes

  expect_identical(actes$CODEACTE, c("AAAA001", "BBBB002", "CCCC003"))
  expect_identical(actes$UFPRO, c("100", NA, "300"))
})

test_that("an act table and numbered fields in one entry are not mixed", {
  raw <- list(list(
    PATID = "P1", EVTID = "E1", ELTID = "L1",
    ACTES = data.frame(CODEACTE = c("AAAA001", "BBBB002"), UFPRO = c("100", "200")),
    CODEACTE1 = "ZZZZ009", UFPRO1 = "900"
  ))

  actes <- pmsi_normalize(raw)$actes

  expect_identical(actes$CODEACTE, c("AAAA001", "BBBB002", "ZZZZ009"))
  expect_identical(actes$UFPRO, c("100", "200", "900"))
})

test_that("a single value beside an act array belongs to the first act", {
  raw <- list(list(
    PATID = "P1", EVTID = "E1", ELTID = "L1",
    CODEACTE = c("AAAA001", "BBBB002"), UFPRO = "100"
  ))

  actes <- pmsi_normalize(raw)$actes

  expect_identical(actes$CODEACTE, c("AAAA001", "BBBB002"))
  expect_identical(actes$UFPRO, c("100", NA))
})

test_that("a field with several values stays in one cell", {
  raw <- pmsi_payload('{"L1": {
    "PATID": "P1", "EVTID": "E1", "ELTID": "L1",
    "DATENT": "2024-01-01", "DATSORT": "2024-01-02",
    "SEJUM": ["U1", "U2"], "SEJUF": "F1", "DALL": ["01:A41 02:I10", "02:J20"]
  }}')

  out <- pmsi_normalize(raw)

  expect_identical(out$main$SEJUM, "U1;U2")
  expect_identical(out$diag$diag, c("A41", "I10", "J20"))
})
