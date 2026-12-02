.date_sejour_coorte <- function(riferimento, iep) {
  assente <- as.Date(NA)
  if (is.null(riferimento)) return(list(data = assente, stato = "file_non_fornito"))
  id <- trimws(as.character(riferimento$IEP))
  valori <- riferimento$data_sejour[which(id == iep)]
  if (!length(valori)) return(list(data = assente, stato = "iep_assente_nel_file"))
  valori <- valori[!is.na(valori) & nzchar(trimws(as.character(valori)))]
  if (!length(valori)) return(list(data = assente, stato = "data_assente_nel_file"))

  if (inherits(valori, "Date")) {
    date <- valori
  } else if (inherits(valori, "POSIXt")) {
    date <- as.Date(format(valori, "%Y-%m-%d"))
  } else {
    testo <- trimws(as.character(valori))
    date <- as.Date(rep(NA_character_, length(valori)))
    for (fmt in c("%d/%m/%Y", "%Y-%m-%d")) {
      lette <- as.Date(testo, format = fmt)
      valide <- which(!is.na(lette) & format(lette, fmt) == testo)
      date[valide] <- lette[valide]
    }
  }

  if (anyNA(date)) return(list(data = assente, stato = "data_non_valida_nel_file"))
  date <- unique(date)
  if (length(date) != 1L) return(list(data = assente, stato = "date_distinte_nel_file"))
  list(data = date[[1L]], stato = "letta_dal_file")
}

.iep_distinti_hdj <- function(iep_coorte) {
  if (is.data.frame(iep_coorte)) {
    colonna <- which(tolower(names(iep_coorte)) == "iep")
    if (!length(colonna) && ncol(iep_coorte) == 1L) colonna <- 1L
    if (length(colonna) != 1L) stop("Passa il vettore degli IEP.")
    iep_coorte <- iep_coorte[[colonna]]
  }
  x <- trimws(as.character(iep_coorte))
  unique(x[!is.na(x) & nzchar(x)])
}

.primi_iep_hdj <- function(iep_coorte) {
  iep <- head(.iep_distinti_hdj(iep_coorte), 5L)
  stopifnot(length(iep) == 5L)
  iep
}

.data_controllo_ivt <- function(con, hdj, data_sejour) {
  ivt <- hdj$ivt_form
  ivt$jour_sejour <- rep(NA, nrow(ivt))
  if (!nrow(ivt)) return(list(ivt = ivt, stato = "aucun_champ"))
  segnaposto <- paste(rep("?", length(hdj$consult_id)), collapse = ", ")
  r <- tryCatch(DBI::dbGetQuery(con, paste0("
    SELECT itemdataid, CONVERT(char(19), tdate, 120) AS horodatage_ivt
    FROM SoftalmoUser.itemdata
    WHERE consultid IN (", segnaposto, ")
  "), params = as.list(hdj$consult_id)), error = function(e) NULL)
  if (is.null(r)) return(list(ivt = ivt, stato = "lecture_sql_impossible"))

  cle <- trimws(r$itemdataid)
  idx <- match(trimws(ivt$itemdataid), cle)
  if (length(idx) != nrow(ivt) || anyNA(idx) || anyDuplicated(cle)) {
    return(list(ivt = ivt, stato = "rattachement_incomplet"))
  }

  x <- r$horodatage_ivt[idx]
  # UTC here is only the Excel encoding for a wall-clock time read from SQL.
  ivt$tdate <- as.POSIXct(x, format = "%Y-%m-%d %H:%M:%S", tz = "UTC")
  jour <- as.Date(substr(x, 1L, 10L), format = "%Y-%m-%d")
  if (!is.na(data_sejour)) ivt$jour_sejour <- jour == data_sejour
  stato <- if (is.na(data_sejour)) "date_sejour_absente" else "lu"
  list(ivt = ivt, stato = stato)
}

.texte_champ_hdj <- function(x) {
  x <- as.character(x)
  if (!length(x) || all(is.na(x))) return(NA_character_)
  x <- paste(x[!is.na(x)], collapse = "\n")
  x <- gsub("\\r\\n|\\r", "\n", x, perl = TRUE)
  x <- gsub("[\\x01-\\x08\\x0B\\x0C\\x0E-\\x1F]", "", x, perl = TRUE)
  if (nzchar(trimws(x))) x else NA_character_
}

.champs_renseignes_hdj <- function(champs) {
  if (!nrow(champs)) return(champs)
  champs$cdata <- vapply(champs$cdata, .texte_champ_hdj, character(1))
  champs$texte_integral <- vapply(champs$texte_integral, .texte_champ_hdj, character(1))
  champs[!is.na(champs$cdata) | !is.na(champs$texte_integral), , drop = FALSE]
}

.estrai_dossier_hdj <- function(con, iep, destinazione, riferimento_sejour,
                               au = NULL, progresso = NULL) {
  if (!is.null(riferimento_sejour) &&
      (!is.data.frame(riferimento_sejour) ||
       !all(c("IEP", "data_sejour") %in% names(riferimento_sejour)))) {
    stop("riferimento_sejour deve avere le colonne IEP e data_sejour.")
  }
  for (p in c("base64enc", "DBI", "xml2")) {
    if (!requireNamespace(p, quietly = TRUE)) stop("Package requis : ", p)
  }
  if (!is.null(destinazione)) {
    stopifnot(length(destinazione) == 1L, !is.na(destinazione), dir.exists(destinazione))
    for (p in c("openxlsx", "zip")) {
      if (!requireNamespace(p, quietly = TRUE)) stop("Package requis : ", p)
    }
  }

  cherche_auteur <- if (is.null(au)) .cache_auteur_hdj(con) else au

  rapport_vuoto <- function(k) {
    data.frame(caso = k, oct = NA_integer_, oct_da_verificare = NA_integer_,
                    ivt = NA_integer_, consultation = NA_integer_,
                    ldl = "non_testata", stato = NA_character_, firma_docx = NA_character_,
                    cuserid_presente = NA, auteur_ldl_trouve = FALSE,
                    lettura_data_ldl = "non_testata",
                    data_sejour_file = "non_testata", data_uguale_sejour = NA,
                    date_ivt = "non_testate", ivt_hors_jour_sejour = NA_integer_,
                    ivt_horodatage_assente = NA_integer_, dossier = "non_richiesto")
  }
  prova <- function(k) {
    r <- rapport_vuoto(k)
    riferimento <- .date_sejour_coorte(riferimento_sejour, iep[[k]])
    r$data_sejour_file <- riferimento$stato
    hdj <- tryCatch(ripristina_hdj_softalmo(con, iep[[k]]),
      softalmo_consultazione_non_univoca = function(e) e$motif,
      error = function(e) "errore_estrazione")
    if (is.character(hdj)) {
      r$ldl <- hdj
      if (!is.null(destinazione)) r$dossier <- hdj
      return(r)
    }

    pdf <- hdj$documenti_oct
    consegnabili <- pdf$collegamento %in% c("consultazione", "stessa_ammissione", "dossier_e_date", "giorno_consultazione")
    r$oct <- sum(consegnabili)
    r$oct_da_verificare <- sum(!consegnabili)
    hdj$ivt_form <- .champs_renseignes_hdj(hdj$ivt_form)
    hdj$contact_consultation <- .champs_renseignes_hdj(hdj$contact_consultation)
    date_ivt <- .data_controllo_ivt(con, hdj, riferimento$data)
    hdj$ivt_form <- date_ivt$ivt
    r$date_ivt <- date_ivt$stato
    r$ivt <- nrow(hdj$ivt_form)
    if (date_ivt$stato %in% c("lu", "aucun_champ", "date_sejour_absente")) {
      r$ivt_horodatage_assente <- sum(is.na(hdj$ivt_form$tdate))
    }
    if (date_ivt$stato %in% c("lu", "aucun_champ")) {
      r$ivt_hors_jour_sejour <- sum(hdj$ivt_form$jour_sejour %in% FALSE)
    }
    r$consultation <- nrow(hdj$contact_consultation)
    doc <- tryCatch(.choisi_ldl_hdj(con, hdj$consult_id),
                    error = function(e) list(esito = "errore_lettura_ldl"))
    r$ldl <- doc$esito
    if (!is.null(doc$stato)) {
      r$stato <- doc$stato
    }

    inspecte <- function(lettre) {
      info <- list(data_ldl = as.Date(NA), stato_data_ldl = "non_testata",
                   date_sejour_identique = NA, titre_signature = "indetermine")
      if (!identical(lettre$esito, "docx_valido")) return(info)
      info$stato_data_ldl <- "errore_xml"
      tryCatch(.info_ldl_hdj(lettre$byte, riferimento$data), error = function(e) info)
    }
    lettres <- if (is.null(doc$lettres)) list(doc) else doc$lettres
    auteurs_presents <- vapply(lettres, function(x) {
      if (is.null(x$id_utilisateur_present)) NA else x$id_utilisateur_present
    }, logical(1))
    r$cuserid_presente <- any(auteurs_presents)
    inspections <- lapply(lettres, inspecte)
    info <- inspections[[1L]]
    if (length(lettres) > 1L) {
      dates <- vapply(inspections, function(x) {
        if (is.null(x$fonte_data_ldl) || is.na(x$fonte_data_ldl) ||
            x$fonte_data_ldl == "en_tete") return(NA_real_)
        as.numeric(x$data_ldl)
      }, numeric(1))
      valides <- vapply(lettres, function(x) identical(x$esito, "docx_valido"), logical(1))
      titres <- unique(vapply(inspections[valides], function(x) x$titre_signature, character(1)))
      choix <- .hdj_date_finales(dates, riferimento$data)
      info$data_ldl <- choix$data
      info$stato_data_ldl <- choix$stato
      info$date_sejour_identique <- choix$coincide
      info$titre_signature <- if (length(titres) > 1L) "divergents" else
        if (length(titres)) titres[[1L]] else "indetermine"
    }
    r$lettura_data_ldl <- info$stato_data_ldl
    r$firma_docx <- info$titre_signature
    r$data_uguale_sejour <- info$date_sejour_identique
    if (is.null(destinazione)) return(r)

    if (!is.null(au) && (doc$esito == "errore_lettura_ldl" ||
                        date_ivt$stato == "lecture_sql_impossible")) {
      r$dossier <- "lettura_sql_da_riprovare"
      return(r)
    }
    for (i in seq_along(lettres)) {
      lettre <- lettres[[i]]
      lettre$info <- inspections[[i]]
      if (identical(lettre$esito, "docx_valido") &&
          length(lettre$cle_auteur)) {
        auteur <- tryCatch(cherche_auteur(lettre$cle_auteur), error = function(e) NULL)
        if (is.null(auteur) && !is.null(au)) {
          r$dossier <- "autore_da_riprovare"
          return(r)
        }
        lettre$auteur <- auteur
        r$auteur_ldl_trouve <- r$auteur_ldl_trouve || any(!is.na(auteur))
      }
      lettres[[i]] <- lettre
    }
    if (length(lettres) == 1L) doc <- lettres[[1L]] else doc$lettres <- lettres

    r$dossier <- tryCatch({
      .hdj_pubblica_dossier(con, destinazione, iep[[k]], hdj, pdf, consegnabili,
                          doc, info, riferimento)
    }, error = function(e) "errore_scrittura")
    r
  }

  do.call(rbind, lapply(seq_along(iep), function(k) {
    r <- tryCatch(prova(k), error = function(e) {
      r <- rapport_vuoto(k)
      r$ldl <- "errore_inatteso"
      if (!is.null(destinazione)) r$dossier <- "errore_inatteso"
      r
    })
    if (!is.null(progresso)) progresso(k, r$dossier)
    r
  }))
}

.hdj_pubblica_dossier <- function(con, destinazione, iep, hdj, pdf, consegnabili,
                               doc, info, riferimento) {
  if (!grepl("^[A-Za-z0-9_-]+$", iep) ||
      grepl("^(CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])$", iep, ignore.case = TRUE)) {
    return("iep_non_valido_per_cartella")
  }
  destinazione <- normalizePath(destinazione, winslash = "/", mustWork = TRUE)
  uscita <- file.path(destinazione, iep)
  if (file.exists(uscita)) return("dossier_esiste_gia")
  lavoro <- tempfile(pattern = ".hdj-", tmpdir = destinazione)
  if (!dir.create(lavoro)) stop("Dossier de travail indisponible.")
  lavoro <- normalizePath(lavoro, winslash = "/", mustWork = TRUE)
  stopifnot(identical(dirname(lavoro), destinazione))
  on.exit(unlink(lavoro, recursive = TRUE), add = TRUE)

  oct <- pdf[consegnabili, , drop = FALSE]
  if (nrow(oct)) salva_pdf_oct(con, oct, lavoro)
  lettres <- if (is.null(doc$lettres)) list(doc) else doc$lettres
  fichiers <- rep(NA_character_, length(lettres))
  for (i in seq_along(lettres)) {
    if (!identical(lettres[[i]]$esito, "docx_valido")) next
    fichiers[[i]] <- if (length(lettres) > 1L) sprintf("lettre_IVT_FINAL_%02d.docx", i) else
      if (doc$stato == "DRAFT") "lettre_IVT_DRAFT.docx" else "lettre_IVT.docx"
    writeBin(lettres[[i]]$byte, file.path(lavoro, fichiers[[i]]))
  }
  .hdj_scrivi_fiche(file.path(lavoro, "HDJ.xlsx"), iep, hdj, sum(consegnabili),
                    sum(!consegnabili), doc, lettres, fichiers, info, riferimento)
  if (!dir.create(uscita, showWarnings = FALSE)) {
    if (file.exists(uscita)) return("dossier_esiste_gia")
    return("errore_pubblicazione")
  }
  uscita <- normalizePath(uscita, winslash = "/", mustWork = TRUE)
  stopifnot(identical(dirname(uscita), destinazione))
  pubblicato <- FALSE
  on.exit(if (!pubblicato) unlink(uscita, recursive = TRUE), add = TRUE)
  fiche <- file.path(lavoro, "HDJ.xlsx")
  file <- setdiff(list.files(lavoro, full.names = TRUE), fiche)
  if (length(file) && !all(file.copy(file, uscita, overwrite = FALSE))) {
    return("errore_pubblicazione")
  }
  if (!file.copy(fiche, uscita, overwrite = FALSE)) return("errore_pubblicazione")
  pubblicato <- TRUE
  "salvato"
}
