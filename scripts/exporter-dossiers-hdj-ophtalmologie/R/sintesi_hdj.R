.hdj_indicateurs <- c(
  iep = "IEP",
  date_sejour = "Date du s\u00e9jour (fichier de cohorte)",
  date_ldl = "Date dans la LDL",
  concordance = "Date LDL = date du s\u00e9jour",
  lecture_ldl = "Lecture de la date LDL",
  statut_ldl = "Statut LDL (Softalmo)",
  fichier_ldl = "Fichier LDL",
  extraction_ldl = "Extraction LDL",
  titre = "Titre dans la signature",
  categorie = "Cat\u00e9gorie du signataire",
  auteur = "Auteur Correspondances",
  oct = "PDF OCT",
  oct_a_verifier = "PDF OCT \u00e0 v\u00e9rifier",
  ivt = "Champs IVT",
  consultation = "Champs Consultation",
  n_finales = "Nombre de lettres finales",
  detail_ldl = "D\u00e9tail LDL",
  mode_contacts = "Rattachement des contacts",
  n_contacts = "Contacts retenus"
)

.hdj_table_sintesi <- function(...) {
  valeurs <- c(...)
  data.frame(Indicateur = unname(.hdj_indicateurs[names(valeurs)]),
             Valeur = unname(valeurs))
}

.hdj_leggi_sintesi <- function(dossier, iep = basename(dossier)) {
  fiches <- file.path(dossier, c("HDJ_revisionato.xlsx", "HDJ.xlsx"))
  fiches <- fiches[file.exists(fiches)]
  if (!length(fiches)) return(NULL)
  t <- tryCatch(suppressWarnings(openxlsx::read.xlsx(fiches[[1L]], "Synth\u00e8se", cols = 1:2)),
                error = function(e) NULL)
  if (is.null(t) || !all(c("Indicateur", "Valeur") %in% names(t)) ||
      anyDuplicated(t$Indicateur)) return(NULL)

  valeurs <- trimws(as.character(t$Valeur[match(.hdj_indicateurs, t$Indicateur)]))
  names(valeurs) <- names(.hdj_indicateurs)
  valeurs[which(!nzchar(valeurs, keepNA = TRUE))] <- NA_character_
  if (!identical(valeurs[["iep"]], iep)) return(NULL)
  valeurs
}

.hdj_fichiers_ldl <- function(fichier) {
  if (is.na(fichier)) return(character())
  noms <- strsplit(fichier, "; ", fixed = TRUE)[[1L]]
  if (!length(noms) || anyDuplicated(noms) ||
      !all(grepl("^lettre_IVT(_DRAFT|_FINAL_[0-9]{2,})?\\.docx$", noms))) {
    return(NA_character_)
  }
  noms
}

.hdj_detail_ldl <- function(n_finales, titre, lecture, extraction, n_docx) {
  details <- character()
  if (isTRUE(n_finales > 1L)) details <- paste(n_finales, "lettres finales")
  if (identical(titre, "Titres divergents")) {
    details <- c(details, "titres de signature divergents")
  }
  libelle_date <- function(etat) .libelle_ldl_hdj("Lecture de la date LDL", etat)
  if (identical(lecture, libelle_date("date_sejour_unique"))) {
    details <- c(details, "autre(s) date(s) hors jour du s\u00e9jour")
  } else if (identical(lecture, libelle_date("date_finales_divergentes"))) {
    details <- c(details, "dates des finales divergentes")
  }
  if (extraction %in% c("lettres_finales_incomplete",
                       .libelle_ldl_hdj("Extraction LDL", "lettres_finales_incomplete"))) {
    nombre <- if (is.na(n_finales)) as.character(n_docx) else paste0(n_docx, "/", n_finales)
    details <- c(details, paste(nombre, "DOCX r\u00e9cup\u00e9r\u00e9s"))
  }
  if (length(details)) paste(details, collapse = " \u00b7 ") else NA_character_
}
