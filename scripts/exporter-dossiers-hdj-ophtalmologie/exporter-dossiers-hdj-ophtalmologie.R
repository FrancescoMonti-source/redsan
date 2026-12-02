# Exporte les dossiers de contrôle HDJ d’ophtalmologie depuis Softalmo.
# La première feuille du classeur Excel doit contenir IEP et DATE.FIN.RUM.
# Dans RStudio, ouvrir ce fichier puis cliquer sur Source.
lancer_hdj <- local({
  fichiers <- lapply(sys.frames(), function(cadre) get0("ofile", envir = cadre, inherits = FALSE))
  fichiers <- Filter(function(fichier) is.character(fichier) && length(fichier) == 1L,
                     fichiers)
  if (!length(fichiers)) stop("Ouvrez exporter-dossiers-hdj-ophtalmologie.R dans RStudio et cliquez sur Source.")
  projet <- dirname(normalizePath(tail(fichiers, 1L)[[1L]], mustWork = TRUE))
  source(file.path(projet, "R", "charger_hdj.R"), local = TRUE, encoding = "UTF-8")

  function(fichier_cohorte = NULL, dossier = NULL, mode = NULL) {
    modes <- c("pilote", "complet", "reprise")
    if (is.null(mode)) {
      action <- utils::menu(
        c("Pilote sur les cinq premiers IEP", "Nouvelle extraction complète",
          "Reprendre une extraction complète"),
        title = "Vérification des HDJ d’ophtalmologie"
      )
      if (action == 0L) return(invisible(NULL))
      mode <- modes[[action]]
    }
    mode <- match.arg(mode, modes)

    windows <- .Platform$OS.type == "windows"
    if (is.null(fichier_cohorte)) {
      if (windows) {
        fichier_cohorte <- utils::choose.files(
          caption = "Sélectionnez le classeur de cohorte",
          multi = FALSE,
          filters = matrix(c("Classeur Excel", "*.xlsx"), ncol = 2L)
        )
      } else {
        message("Sélectionnez le classeur de cohorte (.xlsx).")
        fichier_cohorte <- file.choose()
      }
      if (!length(fichier_cohorte)) return(invisible(NULL))
    }
    if (!requireNamespace("openxlsx", quietly = TRUE)) stop("Package requis : openxlsx.")
    cohorte <- openxlsx::read.xlsx(fichier_cohorte, check.names = TRUE, detectDates = TRUE)
    if (!all(c("IEP", "DATE.FIN.RUM") %in% names(cohorte))) {
      stop("La première feuille du classeur doit contenir IEP et DATE.FIN.RUM.")
    }
    dates <- cohorte[["DATE.FIN.RUM"]]
    if (is.numeric(dates) && !inherits(dates, "Date")) {
      dates <- openxlsx::convertToDate(dates, origin = openxlsx::getDateOrigin(fichier_cohorte))
    }
    reference <- data.frame(IEP = trimws(as.character(cohorte[["IEP"]])), data_sejour = dates)
    iep <- unique(reference$IEP[!is.na(reference$IEP) & nzchar(reference$IEP)])
    if (!length(iep)) stop("Le classeur ne contient aucun IEP.")
    if (mode == "pilote" && length(iep) < 5L) stop("Le pilote nécessite cinq IEP distincts.")

    reprise <- mode == "reprise"
    if (is.null(dossier)) {
      titre <- if (reprise) "Sélectionnez le dossier de l’extraction à reprendre" else
        "Sélectionnez le dossier où créer la nouvelle extraction"
      dossier <- if (windows) {
        utils::choose.dir(default = dirname(fichier_cohorte), caption = titre)
      } else {
        readline(paste0(titre, " > "))
      }
      if (is.na(dossier) || !nzchar(dossier)) return(invisible(NULL))
    }
    dossier <- normalizePath(dossier, winslash = "/", mustWork = TRUE)
    if (!dir.exists(dossier)) stop("Sélectionnez un dossier existant.")
    if (reprise && !file.exists(file.path(dossier, ".cohorte_hdj.txt"))) {
      stop("Ce dossier ne contient pas de manifeste d’extraction HDJ à reprendre.")
    }
    destination <- dossier
    if (!reprise) {
      prefixe <- if (mode == "pilote") "HDJ pilote" else "HDJ"
      destination <- file.path(dossier, paste(prefixe, "-", format(Sys.time(), "%Y%m%d_%H%M%S")))
    }

    message("Export vers ", destination)
    con <- redsan::db_connect("softalmo")
    on.exit(DBI::dbDisconnect(con), add = TRUE)
    if (!reprise && !dir.create(destination, showWarnings = FALSE)) {
      stop("Impossible de créer le nouveau dossier d’extraction : ", destination)
    }

    if (mode == "pilote") {
      resultat <- esporta_hdj_pilota(con, iep, reference, destination)
      suivi <- resultat$suivi$fichier
      message(sprintf("%d dossiers exportés sur %d.",
                      sum(resultat$dossier$dossier %in% "salvato"), nrow(resultat$dossier)))
    } else {
      resultat <- esporta_hdj_coorte(con, iep, reference, destination)
      suivi <- resultat$fichier
      message(sprintf("%d dossiers exportés sur %d, dont %d repris.",
                      resultat$dossier_exportes, resultat$iep, resultat$dossier_repris))
    }
    if (is.null(suivi)) message("Le pilote n’a produit aucune fiche.") else
      message("Suivi disponible dans ", suivi)
    invisible(resultat)
  }
})

if (interactive()) invisible(lancer_hdj())
