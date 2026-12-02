.fiche_hdj_complete <- function(dossier, iep) {
  t <- .hdj_leggi_sintesi(dossier, iep)
  if (is.null(t) || is.na(t[["oct"]]) || !grepl("^[0-9]+$", t[["oct"]]) ||
      is.na(t[["extraction_ldl"]])) return(FALSE)
  n <- suppressWarnings(as.integer(t[["oct"]]))
  if (is.na(n)) return(FALSE)
  pdfs <- list.files(dossier, pattern = "^OCT_[0-9]+\\.pdf$")
  if (length(pdfs) != n) return(FALSE)

  doc <- .hdj_fichiers_ldl(t[["fichier_ldl"]])
  if (anyNA(doc) || (!length(doc) &&
      t[["extraction_ldl"]] %in% c("DOCX valide", "docx_valido"))) return(FALSE)
  tailles <- file.info(file.path(dossier, c(pdfs, doc)))$size
  all(!is.na(tailles) & tailles > 0)
}

.verifie_racine_hdj <- function(destinazione, iep, riferimento) {
  manifeste <- file.path(destinazione, ".cohorte_hdj.txt")
  jours <- vapply(iep, function(i) {
    r <- .date_sejour_coorte(riferimento, i)
    paste(i, format(r$data, "%Y-%m-%d"), r$stato, sep = "\t")
  }, character(1), USE.NAMES = FALSE)
  tmp <- tempfile()
  on.exit(unlink(tmp))
  writeLines(jours, tmp, useBytes = TRUE)
  empreinte <- c("HDJ-cohorte-v1", as.character(length(iep)), unname(tools::md5sum(tmp)))
  if (file.exists(manifeste)) {
    if (!identical(empreinte, readLines(manifeste, warn = FALSE))) {
      stop("Questa cartella appartiene a un altro elenco o ad altre date di coorte.")
    }
  } else {
    if (length(list.files(destinazione, all.files = TRUE, no.. = TRUE))) {
      stop("Per il primo avvio, scegli una cartella nuova o vuota.")
    }
    writeLines(empreinte, tmp)
    if (!file.copy(tmp, manifeste, overwrite = FALSE)) stop("Impossibile iniziare l'export.")
  }
}

.pubblica_suivi_hdj <- function(nouveau, sortie) {
  secours <- tempfile(fileext = ".xlsx")
  on.exit(unlink(secours))
  existant <- file.exists(sortie)
  if (existant && !file.copy(sortie, secours)) stop("Impossibile salvare la copia del suivi.")
  avant <- if (existant) unname(tools::md5sum(secours)) else NA_character_
  imprevu <- "Impossibile aggiornare Suivi_HDJ.xlsx. Chiudilo in Excel e rilancia."
  fait <- suppressWarnings(file.copy(nouveau, sortie, overwrite = TRUE))
  apres <- if (file.exists(sortie)) unname(tools::md5sum(sortie)) else NA_character_
  if (fait && identical(apres, unname(tools::md5sum(nouveau)))) return(invisible(sortie))
  if (!identical(apres, avant)) {
    if (existant) {
      suppressWarnings(file.copy(secours, sortie, overwrite = TRUE))
      if (!identical(unname(tools::md5sum(sortie)), avant)) {
        on.exit(NULL)
        stop("Impossibile ripristinare il suivi. Copia di recupero: ", secours)
      }
    } else {
      unlink(sortie)
    }
  }
  stop(imprevu)
}

esporta_hdj_coorte <- function(con, iep_coorte, riferimento, destinazione) {
  if (!is.data.frame(riferimento) || !all(c("IEP", "data_sejour") %in% names(riferimento))) {
    stop("riferimento deve contenere IEP e data_sejour.")
  }
  iep <- .iep_distinti_hdj(iep_coorte)
  stopifnot(length(iep) > 0L,
            all(grepl("^[A-Za-z0-9_-]+$", iep)), !anyDuplicated(tolower(iep)),
            !any(grepl("^(CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])$", iep, ignore.case = TRUE)))
  if (!any(trimws(as.character(riferimento$IEP)) %in% iep)) {
    stop("Nessun IEP della coorte corrisponde al file delle date.")
  }
  stopifnot(is.character(destinazione), length(destinazione) == 1L,
            !is.na(destinazione), nzchar(destinazione))
  for (p in c("DBI", "base64enc", "xml2", "openxlsx", "zip")) {
    if (!requireNamespace(p, quietly = TRUE)) stop("Package requis : ", p)
  }
  if (!dir.exists(destinazione) &&
      !dir.create(destinazione, recursive = TRUE, showWarnings = FALSE)) {
    stop("Impossibile creare la cartella di destinazione.")
  }
  .verifie_racine_hdj(destinazione, iep, riferimento)

  percorsi <- file.path(destinazione, iep)
  presenti <- file.exists(percorsi)
  pronti <- rep(FALSE, length(iep))
  pronti[presenti] <- vapply(which(presenti), function(i) {
    .fiche_hdj_complete(percorsi[[i]], iep[[i]])
  }, logical(1))
  da_estrarre <- iep[!presenti]
  message(sprintf("Cohorte : %d IEP. Dossiers repris : %d. Dossiers \u00e0 traiter : %d.",
                  length(iep), sum(pronti), length(da_estrarre)))
  nouveau <- character()
  problemi <- character()
  if (length(da_estrarre)) {
    rapport <- .estrai_dossier_hdj(con, da_estrarre, destinazione, riferimento,
      au = .cache_auteur_hdj(con),
      progresso = function(k, stato) {
        if (k %% 25L == 0L || k == length(da_estrarre)) {
          message(sprintf("Dossiers trait\u00e9s dans cette session : %d / %d", k, length(da_estrarre)))
        }
      })
    nouveau <- da_estrarre[rapport$dossier %in% "salvato"]
    problemi <- rapport$dossier[!(rapport$dossier %in% "salvato")]
  }

  validi <- c(iep[pronti], nouveau)
  tmp <- tempfile(fileext = ".xlsx")
  on.exit(unlink(tmp))
  suivi <- consolida_sintesi_hdj(destinazione, uscita = tmp, iep_attesi = iep,
                                riferimento_sejour = riferimento, iep_valides = validi)
  sortie <- file.path(destinazione, "Suivi_HDJ.xlsx")
  .pubblica_suivi_hdj(tmp, sortie)
  list(iep = length(iep), dossier_exportes = length(validi),
       dossier_repris = sum(pronti), dossier_non_exportes = length(iep) - length(validi),
       dossiers_existants_a_verifier = sum(presenti & !pronti),
       syntheses_a_verifier = suivi$syntheses_a_verifier,
       incidents = table(problemi), fichier = sortie)
}
