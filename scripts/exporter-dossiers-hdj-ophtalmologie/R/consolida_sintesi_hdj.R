consolida_sintesi_hdj <- function(cartella, uscita = file.path(cartella, "Suivi_HDJ.xlsx"),
                                 iep_attesi = NULL,
                                 riferimento_sejour = NULL, iep_valides = NULL) {
  stopifnot(length(cartella) == 1L, !is.na(cartella), dir.exists(cartella),
            length(uscita) == 1L, !is.na(uscita), dir.exists(dirname(uscita)))
  if (file.exists(uscita)) stop("Il file di suivi esiste gia. Scegli un nuovo nome.")
  if (!exists(".hdj_scrivi_xlsx", mode = "function")) {
    stop("Chargez cet export avec le script principal.")
  }

  da_verificare <- "\u00c0 v\u00e9rifier"
  si_no <- function(n) {
    if (is.na(n)) da_verificare else if (n > 0L) "Oui" else "Non"
  }

  leggi <- function(dossier) {
    iep <- basename(dossier)
    verificabile <- is.null(iep_valides) || iep %in% iep_valides
    tab <- if (verificabile) .hdj_leggi_sintesi(dossier, iep) else NULL
    if (is.null(tab) && is.null(iep_attesi)) return(NULL)
    valore <- function(cle) if (is.null(tab)) NA_character_ else tab[[cle]]
    numero <- function(nom) suppressWarnings(as.integer(valore(nom)))

    estrazione <- valore("extraction_ldl")
    stato <- valore("statut_ldl")
    if (!stato %in% c("FINAL", "DRAFT")) stato <- NA_character_
    docx <- .hdj_fichiers_ldl(valore("fichier_ldl"))
    n_docx <- sum(!is.na(docx) & file.exists(file.path(dossier, docx)))
    partial <- estrazione %in% c("lettres_finales_incomplete",
                                 .libelle_ldl_hdj("Extraction LDL", "lettres_finales_incomplete"))
    ldl <- if (estrazione %in% c("docx_valido", "DOCX valide") || (partial && n_docx > 0L)) {
      "Oui"
    } else if (estrazione %in% c("lettera_ivt_assente", "Lettre IVT absente")) "Non" else da_verificare

    oct <- numero("oct")
    oct_dubbio <- numero("oct_a_verifier")
    presenza_oct <- if (isTRUE(oct > 0L)) {
      "Oui"
    } else if (isTRUE(oct == 0L && oct_dubbio == 0L)) "Non" else da_verificare

    auteur <- valore("auteur")
    n_finales <- numero("n_finales")
    if (is.na(auteur) || grepl("confirmer|v.rifier", auteur, ignore.case = TRUE)) {
      auteur <- if (ldl == "Non") NA_character_ else da_verificare
    }
    titre <- valore("titre")
    if (ldl == "Oui" && (is.na(titre) || identical(titre, "Ind\u00e9termin\u00e9")) &&
        exists(".leggi_ldl_docx", mode = "function")) {
      lettres <- file.path(dossier, c("lettre_IVT.docx", "lettre_IVT_DRAFT.docx"))
      lettres <- lettres[file.exists(lettres)]
      if (length(lettres) == 1L) {
        info <- tryCatch(.leggi_ldl_docx(lettres[[1L]], as.Date(NA)),
                         error = function(e) NULL)
        titres <- c(docteur = "Docteur", madame = "Madame", monsieur = "Monsieur")
        if (!is.null(info) && info$titre_signature %in% names(titres)) {
          titre <- unname(titres[info$titre_signature])
        }
      }
    }

    data_sejour <- as.Date(valore("date_sejour"), "%d/%m/%Y")
    if (is.na(data_sejour) && !is.null(riferimento_sejour)) {
      data_sejour <- .date_sejour_coorte(riferimento_sejour, iep)$data
    }
    details_ldl <- valore("detail_ldl")
    if (is.na(details_ldl)) {
      details_ldl <- .hdj_detail_ldl(n_finales, titre, valore("lecture_ldl"), estrazione, n_docx)
    }

    data.frame(
      IEP = iep,
      "Date du s\u00e9jour" = data_sejour,
      "Date LDL" = as.Date(valore("date_ldl"), "%d/%m/%Y"),
      "Dates concordantes" = valore("concordance"),
      "Auteur LDL" = auteur,
      "Titre dans la signature" = titre,
      "Statut LDL" = stato,
      LDL = ldl, OCT = presenza_oct, IVT = si_no(numero("ivt")),
      "Donn\u00e9es Consultation" = si_no(numero("consultation")),
      "Nombre de lettres finales" = n_finales,
      "D\u00e9tail LDL" = details_ldl,
      .sintesi_letta = !is.null(tab),
      check.names = FALSE
    )
  }

  dossiers <- if (is.null(iep_attesi)) list.dirs(cartella, full.names = TRUE, recursive = FALSE) else
    file.path(cartella, iep_attesi)
  suivi <- do.call(rbind, lapply(dossiers, leggi))
  if (is.null(suivi)) stop("Nessun dossier con HDJ.xlsx o HDJ_revisionato.xlsx.")
  problemi <- sum(!suivi$.sintesi_letta)
  suivi$.sintesi_letta <- NULL
  wb <- openxlsx::createWorkbook()
  openxlsx::addWorksheet(wb, "Suivi HDJ", gridLines = FALSE)
  en_tete <- openxlsx::createStyle(fgFill = "#24364B", fontColour = "#FFFFFF",
                                   textDecoration = "bold", wrapText = TRUE, valign = "center")
  date <- openxlsx::createStyle(numFmt = "dd/mm/yyyy")
  openxlsx::writeData(wb, "Suivi HDJ", suivi, headerStyle = en_tete, withFilter = TRUE)
  openxlsx::setRowHeights(wb, "Suivi HDJ", 1L, 30)
  openxlsx::setColWidths(wb, "Suivi HDJ", seq_len(ncol(suivi)),
                          c(17, 17, 16, 17, 25, 20, 13, 11, 11, 11, 19, 17, 46))
  openxlsx::addStyle(wb, "Suivi HDJ", date, rows = seq_len(nrow(suivi)) + 1L,
                     cols = 2:3, gridExpand = TRUE)
  openxlsx::freezePane(wb, "Suivi HDJ", firstRow = TRUE)
  tmp <- tempfile(fileext = ".xlsx")
  on.exit(unlink(tmp), add = TRUE)
  .hdj_scrivi_xlsx(wb, tmp)
  if (!file.copy(tmp, uscita, overwrite = FALSE)) stop("Impossibile salvare il suivi.")

  list(dossiers = nrow(suivi),
       syntheses_a_verifier = problemi,
       fichier = uscita)
}
