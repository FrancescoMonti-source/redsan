consolida_sintesi_hdj <- function(cartella, uscita = file.path(cartella, "Suivi_HDJ.xlsx"),
                                 autori_ldl = NULL, iep_attesi = NULL,
                                 riferimento_sejour = NULL, iep_valides = NULL) {
  stopifnot(length(cartella) == 1L, !is.na(cartella), dir.exists(cartella),
            length(uscita) == 1L, !is.na(uscita), dir.exists(dirname(uscita)))
  if (file.exists(uscita)) stop("Il file di suivi esiste gia. Scegli un nuovo nome.")
  if (!exists(".hdj_scrivi_xlsx", mode = "function")) {
    stop("Chargez cet export avec le script principal.")
  }

  if (!is.null(autori_ldl)) {
    if (!is.data.frame(autori_ldl) || !all(c("IEP", "auteur_ldl") %in% names(autori_ldl))) {
      stop("autori_ldl deve avere le colonne IEP e auteur_ldl.")
    }
    autori_ldl$IEP <- trimws(as.character(autori_ldl$IEP))
    if (anyNA(autori_ldl$IEP) || any(!nzchar(autori_ldl$IEP)) || anyDuplicated(autori_ldl$IEP)) {
      stop("Gli IEP degli autori devono essere presenti e univoci.")
    }
  }

  da_verificare <- "\u00c0 v\u00e9rifier"
  si_no <- function(n) {
    if (is.na(n)) da_verificare else if (n > 0L) "Oui" else "Non"
  }

  leggi <- function(dossier) {
    file <- file.path(dossier, c("HDJ_revisionato.xlsx", "HDJ.xlsx"))
    file <- file[file.exists(file)]
    if (!is.null(iep_valides) && !basename(dossier) %in% iep_valides) file <- character()
    if (!length(file) && is.null(iep_attesi)) return(NULL)
    tab <- if (length(file)) tryCatch(
      openxlsx::read.xlsx(file[[1L]], "Synth\u00e8se", cols = 1:2),
      error = function(e) NULL
    ) else NULL
    verifica <- !is.null(tab) && all(c("Indicateur", "Valeur") %in% names(tab)) &&
      !anyDuplicated(tab$Indicateur) &&
      "IEP" %in% tab$Indicateur &&
      identical(trimws(as.character(tab$Valeur[match("IEP", tab$Indicateur)])), basename(dossier))
    valeur <- function(nom) {
      if (!verifica) return(NA_character_)
      x <- trimws(as.character(tab$Valeur[match(nom, tab$Indicateur)]))
      if (is.na(x) || !nzchar(x)) NA_character_ else x
    }
    numero <- function(nom) suppressWarnings(as.integer(valeur(nom)))

    estrazione <- valeur("Extraction LDL")
    stato <- valeur("Statut LDL (Softalmo)")
    if (!stato %in% c("FINAL", "DRAFT")) stato <- NA_character_
    ldl <- if (estrazione %in% c("docx_valido", "DOCX valide")) {
      "Oui"
    } else if (estrazione %in% c("lettera_ivt_assente", "Lettre IVT absente")) "Non" else da_verificare

    oct <- numero("PDF OCT")
    oct_dubbio <- numero("PDF OCT \u00e0 v\u00e9rifier")
    presenza_oct <- if (isTRUE(oct > 0L)) {
      "Oui"
    } else if (isTRUE(oct == 0L && oct_dubbio == 0L)) "Non" else da_verificare

    auteur <- valeur("Auteur Correspondances")
    n_finales <- numero("Nombre de lettres finales")
    if (ldl == "Oui" && !isTRUE(n_finales > 1L) && !is.null(autori_ldl)) {
      idx <- match(basename(dossier), autori_ldl$IEP)
      strutturato <- trimws(as.character(autori_ldl$auteur_ldl[idx]))
      if (!is.na(strutturato) && nzchar(strutturato)) auteur <- strutturato
    }
    if (is.na(auteur) || grepl("confirmer|v.rifier", auteur, ignore.case = TRUE)) {
      auteur <- if (ldl == "Non") NA_character_ else da_verificare
    }
    titre <- valeur("Titre dans la signature")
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

    data_sejour <- as.Date(valeur("Date du s\u00e9jour (fichier de cohorte)"), "%d/%m/%Y")
    if (is.na(data_sejour) && !is.null(riferimento_sejour)) {
      data_sejour <- .date_sejour_coorte(riferimento_sejour, basename(dossier))$data
    }
    details_ldl <- if (isTRUE(n_finales > 1L)) paste(n_finales, "lettres finales") else
      NA_character_
    if (isTRUE(n_finales > 1L) && isTRUE(titre == "Titres divergents")) {
      details_ldl <- paste(details_ldl, "titres de signature divergents", sep = " \u00b7 ")
    }
    if (isTRUE(valeur("Lecture de la date LDL") ==
               .libelle_ldl_hdj("Lecture de la date LDL", "date_sejour_unique"))) {
      details_ldl <- paste(details_ldl, "autre(s) date(s) hors jour du s\u00e9jour",
                           sep = " \u00b7 ")
    }

    data.frame(
      IEP = basename(dossier),
      "Date du s\u00e9jour" = data_sejour,
      "Date LDL" = as.Date(valeur("Date dans la LDL"), "%d/%m/%Y"),
      "Dates concordantes" = valeur("Date LDL = date du s\u00e9jour"),
      "Auteur LDL" = auteur,
      "Titre dans la signature" = titre,
      "Statut LDL" = stato,
      LDL = ldl, OCT = presenza_oct, IVT = si_no(numero("Champs IVT")),
      "Donn\u00e9es Consultation" = si_no(numero("Champs Consultation")),
      "Nombre de lettres finales" = n_finales,
      "D\u00e9tail LDL" = details_ldl,
      .sintesi_letta = verifica,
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
