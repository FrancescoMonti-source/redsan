# Point d'entrée commun du pilote et de la cohorte.
esporta_hdj_pilota <- (function(projet) {
  hdj <- new.env(parent = asNamespace("utils"))
  moduli <- c(
    "lettura_softalmo.R", "scrivi_xlsx.R", "decodifica_ldl.R",
    "dossier_hdj.R", "autore_ldl.R", "consolida_sintesi_hdj.R",
    "esporta_hdj_coorte.R"
  )
  for (modulo in moduli) {
    source(file.path(projet, "R", modulo), local = hdj, encoding = "UTF-8")
  }

  function(con, iep_coorte, riferimento, destinazione) {
    stopifnot(is.character(destinazione), length(destinazione) == 1L,
              !is.na(destinazione), nzchar(destinazione))
    if (dir.exists(destinazione) && length(list.files(destinazione, all.files = TRUE,
                                                       no.. = TRUE))) {
      stop("Scegli una cartella nuova o vuota per il pilota.")
    }
    if (!dir.exists(destinazione) &&
        !dir.create(destinazione, recursive = TRUE, showWarnings = FALSE)) {
      stop("Impossibile creare la cartella di destinazione.")
    }
    dossier <- hdj$pilota_dossier_hdj(con, iep_coorte, destinazione, riferimento)
    if (!any(dossier$dossier %in% c("salvato", "dossier_esiste_gia"))) {
      return(list(dossier = dossier, suivi = NULL, auteurs = "non_recherches"))
    }
    autori <- tryCatch(hdj$autori_ldl_pilota(con, iep_coorte), error = function(e) NULL)
    suivi <- hdj$consolida_sintesi_hdj(destinazione, autori_ldl = autori)
    list(dossier = dossier, suivi = suivi,
         auteurs = if (is.null(autori)) "recherche_impossible" else
           sum(!is.na(autori$auteur_ldl)))
  }
})(local({
  cadres <- sys.frames()
  fichiers <- lapply(cadres, function(cadre) get0("ofile", envir = cadre, inherits = FALSE))
  fichiers <- Filter(function(fichier) is.character(fichier) && length(fichier) == 1L,
                     fichiers)
  if (!length(fichiers)) stop("Chargez cet export avec source().")
  dirname(normalizePath(tail(fichiers, 1L)[[1L]], mustWork = TRUE))
}))

esporta_hdj_coorte <- function(con, iep_coorte, riferimento, destinazione) {
  environment(esporta_hdj_pilota)$hdj$esporta_hdj_coorte(
    con, iep_coorte, riferimento, destinazione
  )
}
