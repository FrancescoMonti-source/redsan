# Cases run on the shipped 2026 tables. Root 01M04: age effect above 69 years
# on levels 1 and 2. E43 and E44.0 are level 3, D62 level 2 (exclusion list
# 542, which holds A09).

ghs_rss <- function(id, ghm = "01M043", ghs = "103", dp = "I639",
                    nights = "10", age = "50", exit = "8",
                    end = "2026-06-30", amount = "5000") {
  tibble::tibble(
    ID_RSS = id, NO_SEJOUR = paste0("90000000", id), NO_RSS = paste0("R", id),
    DATE_FIN = end, NUITEES = nights, AGE = age, GHM = ghm, GHS = ghs,
    DP = dp, DR = NA_character_, MODE_SORTIE = exit,
    MONTANT_GHS = amount, MONTANT_DEP = "0"
  )
}

ghs_tariffs <- function() {
  tibble::tibble(
    GHM = c("01M041", "01M042", "01M043", "01M044",
            "01M041", "01M042", "01M043", "01M044",
            "02C051", "02C051", "02C052", "02C052"),
    CODE_GHS = c("101", "102", "103", "104", "5000", "5000", "5000", "5000",
                 "201", "301", "202", "302"),
    PRIX = c("1000", "2000", "5000", "8000", "500", "500", "500", "500",
             "100", "150", "200", "250"),
    HAUT = c("8", "12", "20", "30", "1", "1", "1", "1",
             "5", "5", "5", "5"),
    TARIF_BORNE = c("50", "60", "70", "80", NA, NA, NA, NA,
                    "10", "10", "10", "10"),
    DATE_DEBUT = "2026-01-01",
    DATE_FIN = "2026-12-31"
  )
}

test_that("fallback level follows the complications that remain", {
  rss <- dplyr::bind_rows(
    ghs_rss("1"),                                  # E43 alone
    ghs_rss("2"),                                  # E43 + D62
    ghs_rss("3", dp = "A09"),                      # E43 + D62, D62 cancelled by DP
    ghs_rss("4", age = "75"),                      # E43 + D62, age raises 2 to 3
    ghs_rss("5", nights = "4", exit = "9"),        # E43 alone, death
    ghs_rss("6", nights = "3", ghm = "01M042", ghs = "102")  # too short for 3
  )
  diags <- tibble::tibble(
    ID_RSS = c("1", "2", "2", "3", "3", "4", "4", "5", "6"),
    CODE = c("E43", "E43", "D62", "E43", "D62", "E43", "D62", "E43", "E43")
  )
  out <- redsan:::.ghs_fallback_compute(rss, diags, ghs_tariffs(),
                                        remove = c("E43", "E440"))
  out <- out[order(out$ID_RSS), ]

  expect_identical(out$NIVEAU_CALCULE, c(3L, 3L, 3L, 3L, 3L, 2L))
  expect_true(all(out$CALCUL_OK))
  expect_identical(out$NIVEAU_REPLI, c(1L, 2L, 1L, 3L, 2L, 1L))
  expect_identical(out$CMA_RESTANTES, c("", "D62", "", "D62", "", ""))
  expect_identical(out$GHS_REPLI, c("101", "102", "101", "103", "102", "101"))
  expect_identical(out$ECART_GHS[1:2], c(4000, 3000))
  expect_true(all(out$REGLE_OK))
})

test_that("calculated EXH uses each GHS's upper bound", {
  out <- redsan:::.ghs_fallback_compute(
    ghs_rss("1", nights = "25"),
    tibble::tibble(ID_RSS = "1", CODE = "E43"),
    ghs_tariffs(), remove = "E43"
  )
  expect_identical(out$EXH_ACTUEL_CALCULE, (25 - 20) * 70)
  expect_identical(out$EXH_REPLI, (25 - 8) * 50)
  expect_identical(out$ECART_AVEC_EXH, (5000 + 350) - (1000 + 850))
})

test_that("a GHM with two GHS falls to the GHS of the same rank", {
  out <- redsan:::.ghs_fallback_compute(
    ghs_rss("1", ghm = "02C052", ghs = "302", dp = "H251"),
    tibble::tibble(ID_RSS = "1", CODE = "D62"),
    ghs_tariffs(), remove = "D62"
  )
  expect_identical(out$GHS_REPLI, "301")
  expect_identical(out$NB_GHS_REPLI_CANDIDATS, 2L)
})

test_that("no gap when the stay keeps its GHS", {
  out <- redsan:::.ghs_fallback_compute(
    ghs_rss("1", amount = "4900"),                  # amount below the tariff
    tibble::tibble(ID_RSS = c("1", "1"), CODE = c("E43", "E440")),
    ghs_tariffs(), remove = "E43"                   # E44.0 keeps level 3
  )
  expect_identical(out$GHS_REPLI, "103")
  expect_identical(out$ECART_GHS, 0)
  expect_identical(out$ECART_AVEC_EXH, 0)
})

test_that("GHM outside levels 1 to 4 are left without levels", {
  out <- redsan:::.ghs_fallback_compute(
    ghs_rss("1", ghm = "14Z14A", ghs = "999"),
    tibble::tibble(ID_RSS = "1", CODE = "E43"),
    ghs_tariffs(), remove = "E43"
  )
  expect_true(is.na(out$NIVEAU_REPLI))
  expect_true(is.na(out$CALCUL_OK))
  expect_true(is.na(out$GHS_REPLI))
})

test_that("a year without tables stops the call", {
  expect_error(
    redsan:::.ghs_fallback_compute(
      ghs_rss("1", end = "2019-06-30"),
      tibble::tibble(ID_RSS = "1", CODE = "E43"),
      ghs_tariffs(), remove = "E43"
    ),
    "No GHM severity tables for 2019"
  )
})

test_that("cora_ghs_fallback queries by IEP in batches of 900", {
  seen <- character()
  fake_query <- function(sql, connection) {
    seen <<- c(seen, sql)
    if (grepl("TB_SYNTH_RSS", sql, fixed = TRUE)) {
      # only the first batch holds a stay with an RSS
      if (grepl("'000000001'", sql, fixed = TRUE)) return(ghs_rss("1"))
      return(ghs_rss("1")[0, ])
    }
    if (grepl("TB_DIAG", sql, fixed = TRUE)) {
      return(tibble::tibble(ID_RSS = "1", CODE = "E43"))
    }
    ghs_tariffs()
  }
  ids <- sprintf("%09d", seq_len(1000))
  out <- redsan:::.cora_ghs_fallback(ids, remove = "E43", connection = "fake",
                                     query = fake_query)
  rss_sql <- seen[grepl("TB_SYNTH_RSS", seen, fixed = TRUE)]
  expect_length(rss_sql, 2L)
  expect_match(rss_sql[[1L]], "s.NO_SEJOUR IN ('000000001'", fixed = TRUE)
  expect_identical(out$NIVEAU_REPLI, 1L)
})

test_that("remove refuses codes written with a dot", {
  expect_error(
    redsan:::.cora_ghs_fallback("1", remove = "E44.0", connection = "fake"),
    "without the dot"
  )
})

test_that("cora_ghs_tariff returns both GHS of an art. 6 GHM", {
  fake_query <- function(sql, connection) ghs_tariffs()
  out <- redsan:::.cora_ghs_tariff(c("02C052", "01M042"), "2026-06-30",
                                   connection = "fake", query = fake_query)
  expect_identical(out$CODE_GHS, c("202", "302", "102"))
  expect_identical(out$NB_GHS, c(2L, 2L, 1L))
})
