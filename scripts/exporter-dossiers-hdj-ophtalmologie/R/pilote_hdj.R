esporta_hdj_pilota <- function(con, iep_coorte, riferimento, destinazione) {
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
  dossier <- .estrai_dossier_hdj(con, .primi_iep_hdj(iep_coorte), destinazione, riferimento)
  if (!any(dossier$dossier %in% c("salvato", "dossier_esiste_gia"))) {
    return(list(dossier = dossier, suivi = NULL, auteurs = "non_recherches"))
  }
  suivi <- consolida_sintesi_hdj(destinazione)
  list(dossier = dossier, suivi = suivi, auteurs = sum(dossier$auteur_ldl_trouve))
}
