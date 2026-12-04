# Fallback GHS when diagnosis codes are removed from CORA RSS ------------------
#
# The question this answers: "if these codes had not been coded, which GHS would
# the stay fall to, and how many euros is that?" The GHM root is taken from CORA
# as it is: removing a secondary diagnosis does not change the root, only the
# severity level. So only the level step of grouping is reproduced here, from
# the GHM manual (volume 1) of the campaign, saved as tables under
# inst/extdata/ghm-cma/<year>/ by tools/build_ghm_cma_tables.py.
#
# This is an imitation of the official grouper, not the grouper. Every RSS is
# therefore recomputed with all its codes first, and `CALCUL_OK` says whether
# the imitation finds the level CORA actually gave. A fallback level on a row
# where it does not is not to be used.

.GHM_CMA_FILES <- c(
  cma = "cma-niveaux.csv",
  excl_dp = "exclusions-par-dp.csv",
  excl_racine = "exclusions-par-racine.csv",
  racines = "racines.csv",
  listes_d = "listes-d.csv"
)

# Which grouping version applies to an RSS, by its end date. Up to V2025 a
# version ran from 1 March (GHM manual 2026, vol. 1, chapter 14: "La version
# V2023 sera utilisée du 1er mars 2023 au 29 février 2024"; FG V2025 released in
# March 2025); V2026 starts in January 2026. A row is added with each folder of
# inst/extdata/ghm-cma/.
.GHM_CMA_VERSIONS <- data.frame(
  version = c("2025", "2026"),
  from = as.Date(c("2025-03-01", "2026-01-01")),
  to = as.Date(c("2025-12-31", "2026-12-31")),
  stringsAsFactors = FALSE
)

.ghm_cma_version <- function(dates) {
  v <- .GHM_CMA_VERSIONS
  hit <- vapply(dates, function(d) {
    i <- which(v$from <= d & d <= v$to)
    if (length(i)) v$version[[i]] else NA_character_
  }, character(1))
  if (anyNA(hit)) {
    missing <- range(dates[is.na(hit)])
    stop(
      "No GHM severity tables for RSS ending from ", missing[[1L]], " to ",
      missing[[2L]], ". Tables cover: ",
      paste0("V", v$version, " ", v$from, " to ", v$to, collapse = ", "),
      ". Build the missing version from its GHM manual with ",
      "tools/build_ghm_cma_tables.py.",
      call. = FALSE
    )
  }
  hit
}

.ghm_cma_tables <- function(version) {
  dir <- system.file("extdata", "ghm-cma", version, package = "redsan",
                     mustWork = TRUE)
  tables <- lapply(.GHM_CMA_FILES, function(file) {
    utils::read.csv(file.path(dir, file), colClasses = "character")
  })
  tables$cma$NIVEAU <- as.integer(tables$cma$NIVEAU)
  tables
}

# Codes as CORA stores them: upper case, no dot.
.ghs_code_key <- function(x) gsub(".", "", toupper(trimws(x)), fixed = TRUE)

# JDBC returns Oracle numbers as text, sometimes with a decimal comma.
.ghs_num <- function(x) as.numeric(sub(",", ".", as.character(x), fixed = TRUE))

.ghs_in_list <- function(values) paste0("'", values, "'", collapse = ", ")

# --- SQL ---------------------------------------------------------------------

.cora_ghs_rss_sql <- function(ieps) {
  ieps <- .cora_validate_ieps(ieps)
  paste0(
    "SELECT CAST(r.ID_RSS AS VARCHAR2(40)) AS ID_RSS,\n",
    "  TRIM(s.NO_SEJOUR) AS NO_SEJOUR,\n",
    "  TRIM(r.NO_RSS) AS NO_RSS,\n",
    "  TO_CHAR(r.DATE_FIN, 'YYYY-MM-DD') AS DATE_FIN,\n",
    "  TRUNC(r.DATE_FIN) - TRUNC(r.DATE_DEBUT) AS NUITEES,\n",
    "  FLOOR(MONTHS_BETWEEN(TRUNC(r.DATE_DEBUT), TRUNC(p.DATE_NAIS)) / 12) AS AGE,\n",
    "  TRIM(r.CODE_CMD) || TRIM(r.CODE_GHM) AS GHM,\n",
    "  TRIM(r.CODE_GHS) AS GHS,\n",
    "  REPLACE(TRIM(r.DP_RETENU), '.', '') AS DP,\n",
    "  REPLACE(TRIM(r.DR_RETENU), '.', '') AS DR,\n",
    "  TRIM(r.MODE_SORTIE) AS MODE_SORTIE,\n",
    "  r.MONTANT_GHS, r.MONTANT_DEP\n",
    "FROM CORA_REC.TB_SYNTH_RSS r\n",
    "JOIN CORA_REC.TB_SEJOUR s ON s.ID_SEJOUR = r.ID_SEJOUR\n",
    "LEFT JOIN CORA_REC.TB_PATIENT p ON p.ID_PATIENT = r.ID_PATIENT\n",
    "WHERE s.NO_SEJOUR IN (", .ghs_in_list(ieps), ")"
  )
}

# Codes that can be a complication: the DAS and DR of every RUM, and the DP of
# every RUM. The DP and DR of the RSS itself are dropped later, in R.
.cora_ghs_diag_sql <- function(id_rss) {
  if (!length(id_rss) || any(!grepl("^[0-9]+$", id_rss))) {
    stop("`id_rss` must be digits only.", call. = FALSE)
  }
  ids <- paste(id_rss, collapse = ", ")
  paste0(
    "SELECT CAST(m.ID_RSS AS VARCHAR2(40)) AS ID_RSS,\n",
    "  REPLACE(TRIM(d.CODE_DIAG), '.', '') AS CODE\n",
    "FROM CORA_REC.TB_MVT_RUM m\n",
    "JOIN CORA_REC.TB_DIAG d ON d.ID_MVT = m.ID_MVT\n",
    "WHERE m.ID_RSS IN (", ids, ") AND TRIM(d.TYPE_DIAG) IN ('S', 'R')\n",
    "UNION\n",
    "SELECT CAST(u.ID_RSS AS VARCHAR2(40)) AS ID_RSS,\n",
    "  REPLACE(TRIM(u.DIAG_P), '.', '') AS CODE\n",
    "FROM CORA_REC.TB_SYNTH_RUM u\n",
    "WHERE u.ID_RSS IN (", ids, ")"
  )
}

.cora_ghs_tariff_sql <- function(from, to) {
  dates <- c(from, to)
  if (any(is.na(dates)) || any(!grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", dates))) {
    stop("Tariff dates must be YYYY-MM-DD.", call. = FALSE)
  }
  paste0(
    "SELECT TRIM(GHS) AS GHM, TRIM(CODE_GHS) AS CODE_GHS,\n",
    "  PRIX, HAUT, TARIF_BORNE,\n",
    "  TO_CHAR(DATE_DEBUT, 'YYYY-MM-DD') AS DATE_DEBUT,\n",
    "  TO_CHAR(NVL(DATE_FIN, DATE '9999-12-31'), 'YYYY-MM-DD') AS DATE_FIN\n",
    "FROM CORA_REC.PMSI_LIB_GHS_TARIF\n",
    "WHERE NVL(DATE_FIN, DATE '9999-12-31') >= DATE '", from, "'\n",
    "  AND DATE_DEBUT <= DATE '", to, "'"
  )
}

.cora_ghs_batched <- function(connection, values, sql_fn, query = .cora_query) {
  batches <- split(values, (seq_along(values) - 1L) %/% 900L)
  dplyr::bind_rows(lapply(batches, function(batch) {
    query(sql_fn(batch), connection = connection)
  }))
}

.cora_ghs_tariffs <- function(connection, dates, query = .cora_query) {
  query(.cora_ghs_tariff_sql(min(dates), max(dates)), connection = connection)
}

# --- Level rules (GHM manual volume 1) ----------------------------------------

# Does a code fall in an item of an annex 5 part 1 list? "A04" covers A04 and
# its extensions; "R05-R07" covers R05 to R07 and their extensions. A final "*"
# marks a code some of whose extensions are left out ("M62.89*": M62.890 does
# not count, annex 5 reading note); it is read as the exact code, since each
# list names the extensions that do count. Compared in C collation by the
# caller.
.ghs_code_in_item <- function(code, item) {
  exact <- endsWith(item, "*")
  it <- sub("*", "", item, fixed = TRUE)
  range <- grepl("-", it, fixed = TRUE)
  lo <- ifelse(range, sub("-.*$", "", it), it)
  hi <- ifelse(range, sub("^.*-", "", it), it)
  out <- ifelse(
    range,
    code >= lo & ifelse(exact, code <= hi, code <= hi | startsWith(code, hi)),
    ifelse(exact, code == it, startsWith(code, it))
  )
  !is.na(out) & out
}

# Does a GHM root fall in an item of an annex 5 part 2 list?
.ghs_root_in_item <- function(root, item) {
  cmd <- substr(root, 1, 2)
  type <- substr(root, 3, 3)
  dplyr::case_when(
    item == "Racines_en_C" ~ type == "C",
    item == "Racines_en_K" ~ type == "K",
    item == "Racines_en_M" ~ type == "M",
    startsWith(item, "CMD") ~ cmd == substr(item, 4, 5),
    startsWith(item, "Sous_CMD") ~
      cmd == substr(item, 9, 10) & type == substr(item, 12, 12),
    TRUE ~ root == item
  )
}

# Complications of each RSS that hold, once every exclusion is applied.
.ghs_valid_cma <- function(rss, diags, tables) {
  cand <- dplyr::inner_join(
    diags,
    rss[, c("ID_RSS", "DP", "DR", "RACINE")],
    by = "ID_RSS"
  )
  dp <- dplyr::coalesce(cand$DP, "#")
  dr <- dplyr::coalesce(cand$DR, "#")
  cand <- cand[cand$CODE != dp & cand$CODE != dr, , drop = FALSE]
  cand <- dplyr::distinct(cand, .data$ID_RSS, .data$CODE, .data$DP, .data$DR,
                          .data$RACINE)
  cand <- dplyr::inner_join(cand, tables$cma, by = "CODE")

  by_dp <- cand[cand$LISTE_DP != "", , drop = FALSE]
  by_dp <- dplyr::inner_join(
    by_dp, tables$excl_dp,
    by = c("LISTE_DP" = "LISTE"), suffix = c("", "_ITEM"),
    relationship = "many-to-many"
  )
  by_dp <- by_dp[
    .ghs_code_in_item(dplyr::coalesce(by_dp$DP, "#"), by_dp$DP_ITEM) |
      .ghs_code_in_item(dplyr::coalesce(by_dp$DR, "#"), by_dp$DP_ITEM),
    c("ID_RSS", "CODE"), drop = FALSE
  ]

  by_root <- cand[cand$LISTE_RACINE != "", , drop = FALSE]
  by_root <- dplyr::inner_join(
    by_root, tables$excl_racine,
    by = c("LISTE_RACINE" = "LISTE"), suffix = c("", "_ITEM"),
    relationship = "many-to-many"
  )
  by_root <- by_root[
    .ghs_root_in_item(by_root$RACINE, by_root$RACINE_ITEM),
    c("ID_RSS", "CODE"), drop = FALSE
  ]

  split_d <- strsplit(tables$racines$LISTES_D, ";", fixed = TRUE)
  root_d <- data.frame(
    RACINE = rep(tables$racines$RACINE, lengths(split_d)),
    LISTE_D = unlist(split_d),
    stringsAsFactors = FALSE
  )
  by_d <- dplyr::inner_join(cand, root_d, by = "RACINE",
                            relationship = "many-to-many")
  by_d <- dplyr::inner_join(by_d, tables$listes_d, by = c("LISTE_D", "CODE"))

  dropped <- unique(rbind(by_dp, by_root, by_d[, c("ID_RSS", "CODE")]))
  dplyr::anti_join(cand, dropped, by = c("ID_RSS", "CODE"))
}

# Age, death and minimum length applied to the level the complications give.
.ghs_adjust_level <- function(level, age, age_under_2, age_bound, age_levels,
                              death, nights) {
  top <- c("1" = 1, "1-2" = 2, "1-3" = 3)[age_levels]
  older <- !is.na(age_bound) & age_bound != "" &
    !is.na(age) & age > .ghs_num(age_bound) & !is.na(top) & level <= top
  out <- ifelse(older, level + 1, level)
  baby <- !is.na(age_under_2) & age_under_2 == "1" & !is.na(age) & age < 2
  out <- ifelse(baby & level == 1, pmax(out, 2), out)
  out <- ifelse(death & out == 1 & nights >= 3, 2, out)
  cap <- ifelse(nights >= 5, 4, ifelse(nights >= 4, 3, ifelse(nights >= 3, 2, 1)))
  as.integer(pmin(out, cap))
}

# One value per key, as a named vector: indexing it by an absent key gives NA.
.ghs_by_key <- function(values, keys, f) {
  if (!length(values)) return(stats::setNames(values, character()))
  out <- tapply(values, keys, f)
  stats::setNames(as.vector(out), names(out))
}

.ghs_levels <- function(rss, diags, tables, remove) {
  valid <- .ghs_valid_cma(rss, diags, tables)
  keep <- !valid$CODE %in% remove
  all_codes <- .ghs_by_key(valid$NIVEAU, valid$ID_RSS, max)
  without <- .ghs_by_key(valid$NIVEAU[keep], valid$ID_RSS[keep], max)
  holding <- valid[keep & valid$NIVEAU >= 2, , drop = FALSE]
  holding <- .ghs_by_key(holding$CODE, holding$ID_RSS,
                         function(x) paste(sort(unique(x)), collapse = " "))

  roots <- tables$racines[match(rss$RACINE, tables$racines$RACINE), ,
                          drop = FALSE]
  level_all <- dplyr::coalesce(as.integer(all_codes[rss$ID_RSS]), 1L)
  level_without <- dplyr::coalesce(as.integer(without[rss$ID_RSS]), 1L)
  death <- !is.na(rss$MODE_SORTIE) & rss$MODE_SORTIE == "9"
  adjust <- function(level) {
    .ghs_adjust_level(level, rss$AGE, roots$AGE_MOINS_2, roots$AGE_BORNE,
                      roots$AGE_NIVEAUX, death, rss$NUITEES)
  }
  rss$NIVEAU_CALCULE <- adjust(level_all)
  rss$NIVEAU_REPLI <- adjust(level_without)
  rss$CMA_RESTANTES <- dplyr::coalesce(unname(holding[rss$ID_RSS]), "")
  rss
}

# --- GHS and tariff -----------------------------------------------------------

# Every tariff row of the roots in `keys`, valid on each key's date. Where two
# periods touch on that date, the later one is kept.
.ghs_tariff_rows <- function(keys, tariffs) {
  for (name in c("PRIX", "HAUT", "TARIF_BORNE")) {
    tariffs[[name]] <- .ghs_num(tariffs[[name]])
  }
  tariffs$DATE_DEBUT <- as.Date(tariffs$DATE_DEBUT)
  tariffs$DATE_FIN <- as.Date(tariffs$DATE_FIN)
  keys$RACINE <- substr(keys$GHM, 1, 5)
  tariffs$RACINE <- substr(tariffs$GHM, 1, 5)
  rows <- dplyr::inner_join(
    keys[, c("KEY", "RACINE", "DATE")],
    tariffs,
    by = dplyr::join_by(RACINE, between(DATE, DATE_DEBUT, DATE_FIN)),
    relationship = "many-to-many"
  )
  rows <- rows[order(rows$KEY, rows$GHM, rows$CODE_GHS, rows$DATE_DEBUT,
                     decreasing = c(FALSE, FALSE, FALSE, TRUE),
                     method = "radix"), , drop = FALSE]
  rows[!duplicated(rows[, c("KEY", "GHM", "CODE_GHS")]),
       c("KEY", "GHM", "CODE_GHS", "PRIX", "HAUT", "TARIF_BORNE"), drop = FALSE]
}

# GHS of each requested GHM on a date. A GHS shared by all GHM of the same
# root does not depend on the level: the monorum UHCD GHS of annex 1 ter of
# the tariff decree (art. 6 quater), or in 2026 an art. 6 GHS given whatever
# the level (7005 for 19C02, 8940 for 27C03). It is not a fallback choice and
# is dropped here; a stay billed in it keeps it (see .ghs_fallback_compute()).
# A GHM can then still have two to four GHS: the series of art. 6 (an act, a
# diagnosis or a care setting, such as 05C03 with 1434-1437 and 1528-1531),
# and at level 1 the intermediate GHS of annex 1 bis (stays of less than one
# day, art. 6 ter), such as 3997 for 10M191. RANG numbers them in GHS number
# order for cora_ghs_tariff(); the fallback does not use it.
.ghs_candidates <- function(keys, tariffs) {
  rows <- .ghs_tariff_rows(keys, tariffs)
  shared <- duplicated(rows[, c("KEY", "CODE_GHS")]) |
    duplicated(rows[, c("KEY", "CODE_GHS")], fromLast = TRUE)
  rows <- rows[!shared, , drop = FALSE]
  rows <- rows[order(rows$KEY, rows$GHM, as.integer(rows$CODE_GHS),
                     method = "radix"), , drop = FALSE]
  group <- paste(rows$KEY, rows$GHM)
  rows$RANG <- as.integer(stats::ave(seq_along(group), group, FUN = seq_along))
  rows$NB_GHS <- as.integer(stats::ave(seq_along(group), group, FUN = length))
  tibble::as_tibble(rows)
}

.ghs_fallback_compute <- function(rss, diags, tariffs, remove,
                                  tables_for = .ghm_cma_tables) {
  remove <- .ghs_code_key(remove)
  old <- Sys.getlocale("LC_COLLATE")
  # Code ranges such as R05-R07 are compared in plain ASCII order.
  Sys.setlocale("LC_COLLATE", "C")
  on.exit(Sys.setlocale("LC_COLLATE", old), add = TRUE)

  for (name in c("NUITEES", "AGE", "MONTANT_GHS", "MONTANT_DEP")) {
    rss[[name]] <- .ghs_num(rss[[name]])
  }
  rss$RACINE <- substr(rss$GHM, 1, 5)
  rss$NIVEAU_ACTUEL <- suppressWarnings(as.integer(substr(rss$GHM, 6, 6)))
  rss$NIVEAU_ACTUEL[!rss$NIVEAU_ACTUEL %in% 1:4] <- NA_integer_
  diags <- unique(diags[!is.na(diags$CODE) & nzchar(diags$CODE), , drop = FALSE])

  if (anyNA(rss$DATE_FIN)) {
    stop("CORA returned an RSS without an end date.", call. = FALSE)
  }
  # Levels A-D (CMD 14, 15, 25), J, T, Z and E are outside these rules.
  handled <- !is.na(rss$NIVEAU_ACTUEL)
  # A removed code that is the DP or DR of the RSS may change its root, which
  # these rules take from CORA: such rows get no level.
  removed_dp_dr <- dplyr::coalesce(rss$DP %in% remove | rss$DR %in% remove, FALSE)
  rss$RETIRE_EN_DP_DR <- removed_dp_dr
  handled <- handled & !removed_dp_dr
  version <- rep(NA_character_, nrow(rss))
  version[handled] <- .ghm_cma_version(as.Date(rss$DATE_FIN[handled]))
  version[!handled] <- "none"
  parts <- lapply(split(seq_len(nrow(rss)), version), function(rows) {
    part <- rss[rows, , drop = FALSE]
    part$NIVEAU_CALCULE <- NA_integer_
    part$NIVEAU_REPLI <- NA_integer_
    part$CMA_RESTANTES <- NA_character_
    in_rules <- handled[rows]
    if (any(in_rules)) {
      tables <- tables_for(version[rows][[1L]])
      part[in_rules, ] <- .ghs_levels(part[in_rules, , drop = FALSE],
                                      diags, tables, remove)
    }
    part
  })
  rss <- dplyr::bind_rows(parts)
  rss$CALCUL_OK <- rss$NIVEAU_CALCULE == rss$NIVEAU_ACTUEL
  rss$GHM_REPLI <- ifelse(is.na(rss$NIVEAU_REPLI), NA_character_,
                          paste0(rss$RACINE, rss$NIVEAU_REPLI))
  # J (ambulatory), T (very short stay), Z (root without levels) and E (death)
  # do not depend on complications: removing one leaves the GHM as it is.
  # Levels A-D (CMD 14, 15, 25) do depend on them and stay unknown.
  no_levels <- substr(rss$GHM, 6, 6) %in% c("J", "T", "Z", "E") &
    !rss$RETIRE_EN_DP_DR
  rss$GHM_REPLI[no_levels] <- rss$GHM[no_levels]

  keys <- data.frame(KEY = rss$ID_RSS, GHM = rss$GHM,
                     DATE = as.Date(rss$DATE_FIN), stringsAsFactors = FALSE)
  cand <- .ghs_candidates(keys, tariffs)

  current <- cand[, c("KEY", "GHM", "CODE_GHS", "HAUT", "TARIF_BORNE")]
  names(current) <- c("ID_RSS", "GHM", "GHS", "HAUT_ACTUEL", "TB_ACTUEL")
  current$CANDIDAT_ACTUEL <- TRUE
  rss <- dplyr::left_join(rss, current, by = c("ID_RSS", "GHM", "GHS"))

  fallback <- cand[, c("KEY", "GHM", "CODE_GHS", "NB_GHS", "PRIX", "HAUT",
                       "TARIF_BORNE")]
  names(fallback) <- c("ID_RSS", "GHM_REPLI", "GHS_REPLI",
                       "NB_GHS_REPLI_CANDIDATS", "TARIF_GHS_REPLI",
                       "HAUT_REPLI", "TB_REPLI")
  # Each GHS series is numbered by level: one level down is one number down
  # (01C043 has 28 and 67, 01C041 has 26 and 65). In the 2026 annexes this
  # holds for every GHS of levels 1-4 that is neither intermediate (annex
  # 1 bis) nor shared by the root, so the stay keeps its art. 6 condition and
  # never falls into an intermediate GHS, whatever its number. A GHM with one
  # candidate needs no number.
  rss$GHS_CIBLE <- as.character(suppressWarnings(as.integer(rss$GHS)) -
                                  (rss$NIVEAU_ACTUEL - rss$NIVEAU_REPLI))
  pick <- dplyr::inner_join(
    rss[, c("ID_RSS", "GHM_REPLI", "GHS_CIBLE")], fallback,
    by = c("ID_RSS", "GHM_REPLI")
  )
  pick <- pick[pick$NB_GHS_REPLI_CANDIDATS == 1L |
                 dplyr::coalesce(pick$GHS_REPLI == pick$GHS_CIBLE, FALSE),
               , drop = FALSE]
  pick$GHM_REPLI <- NULL
  pick$GHS_CIBLE <- NULL
  rss$GHS_CIBLE <- NULL
  rss <- dplyr::left_join(rss, pick, by = "ID_RSS", relationship = "one-to-one")

  # The current GHS as billed, even when it is not a candidate (a shared GHS).
  root_rows <- .ghs_tariff_rows(keys, tariffs)
  billed <- root_rows[, c("KEY", "GHM", "CODE_GHS", "PRIX")]
  names(billed) <- c("ID_RSS", "GHM", "GHS", "TARIF_GHS_ACTUEL")
  rss <- dplyr::left_join(rss, billed, by = c("ID_RSS", "GHM", "GHS"),
                          relationship = "many-to-one")

  # Same GHM before and after: the stay keeps its GHS. So does a stay billed
  # in the monorum UHCD GHS of its root, which the fallback GHM shares.
  shared_in_fallback <- paste(rss$ID_RSS, rss$GHM_REPLI, rss$GHS) %in%
    paste(root_rows$KEY, root_rows$GHM, root_rows$CODE_GHS)
  kept <- !is.na(rss$GHM_REPLI) &
    (rss$GHM_REPLI == rss$GHM | (is.na(rss$CANDIDAT_ACTUEL) & shared_in_fallback))
  rss$GHS_REPLI[kept] <- rss$GHS[kept]
  rss$TARIF_GHS_REPLI[kept] <- rss$TARIF_GHS_ACTUEL[kept]
  rss$HAUT_REPLI[kept] <- rss$HAUT_ACTUEL[kept]
  rss$TB_REPLI[kept] <- rss$TB_ACTUEL[kept]

  rss$REGLE_OK <- !is.na(rss$TARIF_GHS_ACTUEL)
  rss$EXH_ACTUEL_CALCULE <- pmax(rss$NUITEES - rss$HAUT_ACTUEL, 0) *
    dplyr::coalesce(rss$TB_ACTUEL, 0)
  rss$EXH_REPLI <- pmax(rss$NUITEES - rss$HAUT_REPLI, 0) *
    dplyr::coalesce(rss$TB_REPLI, 0)
  # Tariff against tariff: CORA's amount can carry adjustments the fallback
  # stay would carry too, which a tariff does not show.
  rss$ECART_GHS <- rss$TARIF_GHS_ACTUEL - rss$TARIF_GHS_REPLI
  rss$ECART_AVEC_EXH <- (rss$TARIF_GHS_ACTUEL + rss$EXH_ACTUEL_CALCULE) -
    (rss$TARIF_GHS_REPLI + rss$EXH_REPLI)
  # Same GHS before and after: nothing is lost.
  same <- kept | (!is.na(rss$GHS_REPLI) & rss$GHS_REPLI == rss$GHS)
  rss$ECART_GHS[same] <- 0
  rss$ECART_AVEC_EXH[same] <- 0

  out <- rss[, c(
    "NO_SEJOUR", "NO_RSS", "ID_RSS", "DATE_FIN", "NUITEES",
    "GHM", "GHS", "MONTANT_GHS", "TARIF_GHS_ACTUEL", "MONTANT_DEP",
    "RETIRE_EN_DP_DR", "NIVEAU_ACTUEL", "NIVEAU_CALCULE", "CALCUL_OK",
    "NIVEAU_REPLI", "CMA_RESTANTES", "GHM_REPLI", "GHS_REPLI",
    "TARIF_GHS_REPLI", "NB_GHS_REPLI_CANDIDATS", "REGLE_OK",
    "EXH_ACTUEL_CALCULE", "EXH_REPLI", "ECART_GHS", "ECART_AVEC_EXH"
  )]
  names(out)[names(out) == "GHM"] <- "GHM_ACTUEL"
  names(out)[names(out) == "GHS"] <- "GHS_ACTUEL"
  names(out)[names(out) == "MONTANT_GHS"] <- "MONTANT_GHS_ACTUEL"
  tibble::as_tibble(out[order(out$NO_SEJOUR, out$DATE_FIN, out$NO_RSS), ])
}

# --- Public functions ---------------------------------------------------------

#' Fallback GHS of CORA stays if some diagnosis codes were removed
#'
#' For each RSS of the given stays, recomputes the GHM severity level without
#' the codes in `remove`, and returns the GHS and tariff it would fall to next
#' to the current GHS and its amount. Use it to put a figure on the euros that
#' depend on codes an audit may refuse.
#'
#' Only the level step of grouping is reproduced; the GHM root is CORA's. The
#' rules come from the GHM manual (volume 1, annexes 3, 4 and 5) of the grouping
#' version in force on the RSS end date, shipped in
#' `inst/extdata/ghm-cma/<version>/`: V2025 from 1 March 2025, V2026 from
#' 1 January 2026. They are an
#' imitation of the official grouper, checked on every row: `CALCUL_OK` is
#' `TRUE` when the rules, with all codes kept, find the level CORA gave.
#'
#' @param ids Character vector of stay identifiers, digits only.
#' @param remove CIM-10 codes to remove, with or without the dot (`"E44.0"`
#'   or `"E440"`).
#' @param id_type `"IEP"` (CORA stay number, default) or `"EVTID"` (EDSaN stay
#'   identifier, mapped to IEPs through EDSaN CT).
#' @param connection Optional existing CORA DBI connection. When `NULL`, one is
#'   opened and closed by this function.
#' @param ojdbc_jar Optional path to an Oracle JDBC driver.
#' @param env EDSaN CT environment used when `id_type = "EVTID"`.
#' @param ks_path Optional d2imr keystore path.
#'
#' @return A tibble with one row per RSS (a stay with two RSS gives two rows):
#'   `NO_SEJOUR`, `NO_RSS`, `ID_RSS`, `DATE_FIN`, `NUITEES`; the current
#'   `GHM_ACTUEL`, `GHS_ACTUEL`, `MONTANT_GHS_ACTUEL` (CORA's GHS amount
#'   without supplements), `TARIF_GHS_ACTUEL` (that GHS's tariff) and
#'   `MONTANT_DEP` (CORA's high-stay supplement, EXH); `RETIRE_EN_DP_DR`
#'   (`TRUE` when a removed code is the RSS's DP or DR: removing it may change
#'   the root, so the row gets no level); `NIVEAU_ACTUEL`, `NIVEAU_CALCULE`,
#'   `CALCUL_OK`; `NIVEAU_REPLI` and
#'   `CMA_RESTANTES` (the complications that hold it); `GHM_REPLI`,
#'   `GHS_REPLI`, `TARIF_GHS_REPLI`, `NB_GHS_REPLI_CANDIDATS`; `REGLE_OK`
#'   (`TRUE` when the current GHS is found among the GHS of its GHM);
#'   `EXH_ACTUEL_CALCULE`, `EXH_REPLI`; `ECART_GHS` (current GHS tariff minus
#'   fallback GHS tariff) and `ECART_AVEC_EXH` (the same with each GHS's
#'   high-stay supplement). Both are 0 when the GHS does not change.
#'   With `id_type = "EVTID"`, `EVTID` comes first. A stay with no RSS in
#'   CORA gives no row.
#'
#' @details GHM ending in J, T, Z or E have no severity level: they keep their
#'   GHM and GHS, with a gap of 0 and `NA` levels. GHM of CMD 14, 15 and 25
#'   (levels A to D) are not handled: their fallback is `NA`. Lists D-387 and D-389 (roots 09C23 to 09C27) are named but not
#'   printed in the 2025 and 2026 manuals, so they are missing. An RSS ending
#'   on a date no version covers (before 1 March 2025) stops the call. The
#'   result holds stay numbers: it stays at the hospital.
#'
#' @examples
#' \dontrun{
#' x <- cora_ghs_fallback(c("123456789", "234567890"), remove = c("E43", "E440"))
#' x[x$CALCUL_OK, ]
#' }
#' @export
cora_ghs_fallback <- function(ids, remove, id_type = c("IEP", "EVTID"),
                              connection = NULL, ojdbc_jar = NULL,
                              env = "edsan-ct", ks_path = NULL) {
  .cora_ghs_fallback(ids, remove, id_type = id_type, connection = connection,
                     ojdbc_jar = ojdbc_jar, env = env, ks_path = ks_path)
}

.cora_ghs_fallback <- function(ids, remove, id_type = c("IEP", "EVTID"),
                               connection = NULL, ojdbc_jar = NULL,
                               env = "edsan-ct", ks_path = NULL,
                               query = .cora_query,
                               id_map = .cora_diet_id_map,
                               tables_for = .ghm_cma_tables) {
  id_type <- match.arg(id_type)
  if (!is.character(remove) || !length(remove) || anyNA(remove) ||
      any(!grepl("^[A-Z][0-9]{2}[0-9A-Z+]*$", .ghs_code_key(remove)))) {
    stop("`remove` must be CIM-10 codes, e.g. \"E44.0\" or \"E440\".",
         call. = FALSE)
  }
  ids <- .cora_validate_observation_ids(ids, id_type)
  mapping <- NULL
  if (identical(id_type, "EVTID")) {
    mapping <- id_map(ids, id_type = "EVTID", env = env, ks_path = ks_path)
    mapping <- unique(mapping[!is.na(mapping$IEP), c("EVTID", "IEP")])
    if (anyDuplicated(mapping$EVTID) || anyDuplicated(mapping$IEP)) {
      stop("Ambiguous EDSaN EVTID/IEP correspondence.", call. = FALSE)
    }
    ieps <- unique(mapping$IEP[!is.na(mapping$IEP) & nzchar(mapping$IEP)])
  } else {
    ieps <- ids
  }
  if (!length(ieps)) stop("No IEP to look up.", call. = FALSE)

  if (is.null(connection)) {
    .cora_require_namespace("DBI", "query execution")
    connection <- .cora_connect(ojdbc_jar = ojdbc_jar, ks_path = ks_path)
    on.exit(DBI::dbDisconnect(connection), add = TRUE)
  }

  rss <- .cora_ghs_batched(connection, ieps, .cora_ghs_rss_sql, query = query)
  if (!nrow(rss)) stop("None of these stays has an RSS in CORA.", call. = FALSE)
  rss$ID_RSS <- as.character(rss$ID_RSS)
  rss$NO_SEJOUR <- trimws(.edsan_as_identifier(rss$NO_SEJOUR))
  diags <- .cora_ghs_batched(connection, unique(rss$ID_RSS), .cora_ghs_diag_sql,
                             query = query)
  diags$ID_RSS <- as.character(diags$ID_RSS)
  tariffs <- .cora_ghs_tariffs(connection, rss$DATE_FIN, query = query)

  out <- .ghs_fallback_compute(rss, diags, tariffs, remove,
                               tables_for = tables_for)
  if (!is.null(mapping)) {
    out <- dplyr::left_join(
      unique(mapping[, c("EVTID", "IEP")]), out,
      by = c("IEP" = "NO_SEJOUR"), relationship = "one-to-many"
    )
    names(out)[names(out) == "IEP"] <- "NO_SEJOUR"
    out <- out[!is.na(out$NO_RSS), , drop = FALSE]
  }
  out
}

#' GHS and tariff of GHMs on given dates
#'
#' Looks up, in CORA's tariff table, the GHS of each GHM valid on each date,
#' with its base price, its upper length bound and its daily high-stay
#' supplement. Useful to price any GHM, for example the same root one level
#' lower.
#'
#' @param ghm Character vector of six-character GHM codes, e.g. `"04M052"`.
#' @param date Dates (or `"YYYY-MM-DD"` text), recycled to the length of `ghm`.
#' @inheritParams cora_ghs_fallback
#'
#' @return A tibble with one row per GHM, date and GHS: `GHM`, `DATE`,
#'   `CODE_GHS`, `PRIX`, `HAUT` (upper bound, in nights), `TARIF_BORNE` (EXH
#'   per night above it), `RANG` and `NB_GHS`. The monorum UHCD GHS shared by
#'   all GHM of a root (annex 1 ter of the tariff decree) is left out. A GHM with two GHS (art. 6) gives
#'   two rows, `RANG` 1 and 2; which applies depends on the stay. A GHM with no
#'   GHS on that date gives no row.
#'
#' @examples
#' \dontrun{
#' cora_ghs_tariff(c("04M052", "04M053"), "2026-06-30")
#' }
#' @export
cora_ghs_tariff <- function(ghm, date, connection = NULL, ojdbc_jar = NULL,
                            ks_path = NULL) {
  .cora_ghs_tariff(ghm, date, connection = connection, ojdbc_jar = ojdbc_jar,
                   ks_path = ks_path)
}

.cora_ghs_tariff <- function(ghm, date, connection = NULL, ojdbc_jar = NULL,
                             ks_path = NULL, query = .cora_query) {
  if (!is.character(ghm) || anyNA(ghm) ||
      any(!grepl("^[0-9]{2}[A-Z][0-9]{2}[0-9A-Z]$", ghm))) {
    stop("`ghm` must be six-character GHM codes, e.g. \"04M052\".",
         call. = FALSE)
  }
  date <- as.Date(date)
  if (anyNA(date)) stop("`date` must be valid dates.", call. = FALSE)
  keys <- data.frame(GHM = ghm, DATE = rep_len(date, length(ghm)),
                     stringsAsFactors = FALSE)
  keys <- unique(keys)
  keys$KEY <- paste(keys$GHM, keys$DATE)

  if (is.null(connection)) {
    .cora_require_namespace("DBI", "query execution")
    connection <- .cora_connect(ojdbc_jar = ojdbc_jar, ks_path = ks_path)
    on.exit(DBI::dbDisconnect(connection), add = TRUE)
  }
  tariffs <- .cora_ghs_tariffs(connection, format(keys$DATE), query = query)
  cand <- .ghs_candidates(keys, tariffs)
  cand <- dplyr::inner_join(keys, cand, by = c("KEY", "GHM"))
  tibble::as_tibble(cand[, c("GHM", "DATE", "CODE_GHS", "PRIX", "HAUT",
                             "TARIF_BORNE", "RANG", "NB_GHS")])
}
