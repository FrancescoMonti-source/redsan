# Point d'entrée commun du pilote et de la cohorte.
invisible(list2env(local({
  fichiers <- lapply(sys.frames(), function(cadre) get0("ofile", envir = cadre, inherits = FALSE))
  fichiers <- Filter(function(fichier) is.character(fichier) && length(fichier) == 1L,
                     fichiers)
  if (!length(fichiers)) stop("Chargez cet export avec source().")
  projet <- dirname(normalizePath(tail(fichiers, 1L)[[1L]], mustWork = TRUE))

  hdj <- new.env(parent = asNamespace("utils"))
  moduli <- c(
    "lettura_softalmo.R", "scrivi_xlsx.R", "decodifica_ldl.R", "lecture_ldl_docx.R",
    "lettres_softalmo.R", "autore_ldl.R", "sintesi_hdj.R", "fiche_hdj.R",
    "dossier_hdj.R", "consolida_sintesi_hdj.R", "esporta_hdj_coorte.R", "pilote_hdj.R"
  )
  for (modulo in moduli) {
    source(file.path(projet, "R", modulo), local = hdj, encoding = "UTF-8")
  }

  mget(c("esporta_hdj_pilota", "esporta_hdj_coorte"), envir = hdj, inherits = FALSE)
}), envir = environment()))
