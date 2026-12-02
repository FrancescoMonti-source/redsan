.hdj_libelle_fr <- function(x) {
  mesures <- c(Sph = "Sph\u00e8re", Cyl = "Cylindre", Axe = "Axe")
  series <- c(EC1 = "Correction port\u00e9e", Obj = "R\u00e9fraction objective",
              Subj = "R\u00e9fraction subjective")
  for (serie in names(series)) {
    for (mesure in names(mesures)) {
      motif <- paste0("^", serie, "\\.? .*\\b", mesure, " (OD|OG) (CP1|Obj\\.|Subj\\.)$")
      x <- sub(motif, paste0(series[[serie]], " \u00b7 ", mesures[[mesure]], " \\1"), x)
    }
  }
  x <- sub("^- (Motif consultation|Conclusion)$", "\\1", x)
  x <- sub("^Anamnese Histoire de la maladie$", "Histoire de la maladie", x)
  x <- sub("^Lunettes ALD Lunettes ALD$", "Lunettes ALD", x)
  x <- sub("^EC1 type TYP Type de verres CP1$", "Correction port\u00e9e \u00b7 Type de verres", x)
  x <- sub("^Visus Subj\\.? R[e\u00e9]fr\\.? [LR] AV Loin (OD|OG) Subj\\.?$",
           "R\u00e9fraction subjective \u00b7 Acuit\u00e9 de loin \\1", x, ignore.case = TRUE)
  x <- sub("^Oogdruk (Rechts|Links) PIO Air (OD|OG)$",
           "Tension oculaire \u00b7 PIO \u00e0 air \\2", x)
  x <- sub("^Spleetlamp (Rechts|Links) (Lampe \u00e0 fente (OD|OG))$", "\\2", x)
  x <- sub("^Oogfundus (Rechts|Links) Fond d['\u2019]oeil (OD|OG)$", "Fond d\u2019\u0153il \\2", x)
  x <- sub("^Injectie product Produit inject\u00e9 (OD|OG)$", "IVT \\1 \u00b7 Produit inject\u00e9", x)
  sub("^New item Remarque IVT (OD|OG)$", "IVT \\1 \u00b7 Remarque", x)
}

.table_champs_hdj <- function(champs, ivt) {
  contenu <- ifelse(is.na(champs$cdata), champs$texte_integral,
                    ifelse(is.na(champs$texte_integral), champs$cdata,
                           paste0("Valeur : ", champs$cdata, "\nTexte : ", champs$texte_integral)))
  parties <- lapply(contenu, function(s) {
    # Excel limits a cell to 32,767 UTF-16 code units.
    debuts <- seq.int(1L, nchar(s), by = 16000L)
    substring(s, debuts, debuts + 15999L)
  })
  n <- lengths(parties)
  r <- rep(seq_len(nrow(champs)), n)
  libelle <- trimws(gsub("[[:space:]]+", " ", champs$libelle))
  libelle_fr <- .hdj_libelle_fr(libelle)
  cote <- paste(champs$section, libelle)
  droite <- grepl("\\bOD\\b", cote, ignore.case = TRUE, perl = TRUE)
  gauche <- grepl("\\bOG\\b", cote, ignore.case = TRUE, perl = TRUE)
  oeil <- ifelse(droite & gauche, "\u00c0 v\u00e9rifier",
                 ifelse(droite, "OD", ifelse(gauche, "OG", NA_character_)))
  if (ivt) {
    jours <- champs$jour_sejour
    if (is.null(jours)) jours <- rep(NA, nrow(champs))
    jour <- ifelse(is.na(jours), "\u00c0 v\u00e9rifier", ifelse(jours, "Oui", "Non"))
    out <- data.frame(
      "\u0152il" = oeil[r], "Libell\u00e9" = libelle_fr[r],
      "Contenu" = unlist(parties, use.names = FALSE),
      "Horodatage du champ IVT" = champs$tdate[r],
      "Jour du s\u00e9jour" = jour[r], "Section Softalmo" = champs$section[r],
      check.names = FALSE
    )
  } else {
    out <- data.frame(
      "Rubrique" = libelle_fr[r], "Contenu" = unlist(parties, use.names = FALSE),
      "Horodatage du champ" = champs$tdate[r],
      "\u0152il" = oeil[r], "Section Softalmo" = champs$section[r],
      check.names = FALSE
    )
  }
  out[["Libell\u00e9 Softalmo"]] <- champs$libelle[r]
  if (!is.null(champs$consultid)) out[["Contact Softalmo"]] <- trimws(champs$consultid[r])
  if (any(n > 1L)) out$Partie <- ifelse(n[r] > 1L, paste0(sequence(n), "/", n[r]), NA_character_)
  out
}

.hdj_scrivi_fiche <- function(fiche, iep, hdj, pdf_n, pdf_a_verifier,
                             doc, lettres, fichiers, info, riferimento) {
  valides <- fichiers[!is.na(fichiers)]
  lettera <- if (length(valides)) paste(valides, collapse = "; ") else NA_character_
  auteurs <- vapply(lettres, function(x) if (is.null(x$auteur)) NA_character_ else x$auteur,
                    character(1))
  auteur <- if (anyNA(auteurs) || length(unique(auteurs)) != 1L) "\u00c0 v\u00e9rifier" else
    auteurs[[1L]]

  j <- function(x) if (is.na(x)) "\u00c0 v\u00e9rifier" else if (x) "Oui" else "Non"
  firme <- c(madame = "Madame", monsieur = "Monsieur", docteur = "Docteur",
             indetermine = "Ind\u00e9termin\u00e9", ambigu = "Ambigu",
             divergents = "Titres divergents")
  stato <- if (is.null(doc$stato)) NA_character_ else doc$stato
  contacts <- hdj$consultations
  mode <- if (is.null(contacts$direct)) NA_character_ else if (any(contacts$direct == 0L))
    "Dossier et dates du s\u00e9jour" else "Venue"
  n_finales <- sum(vapply(lettres, function(x) identical(x$stato, "FINAL"), logical(1)))
  titre <- unname(firme[info$titre_signature])
  extraction <- .libelle_ldl_hdj("Extraction LDL", doc$esito)
  lecture <- .libelle_ldl_hdj("Lecture de la date LDL", info$stato_data_ldl)
  synthese <- .hdj_table_sintesi(
    iep = iep,
    date_sejour = format(riferimento$data, "%d/%m/%Y"),
    date_ldl = format(info$data_ldl, "%d/%m/%Y"),
    concordance = j(info$date_sejour_identique),
    lecture_ldl = lecture,
    statut_ldl = stato,
    fichier_ldl = lettera,
    extraction_ldl = extraction,
    titre = titre,
    categorie = switch(info$titre_signature, madame = "Interne", monsieur = "Interne",
                       docteur = "Chef", "\u00c0 v\u00e9rifier"),
    auteur = auteur,
    oct = pdf_n,
    oct_a_verifier = pdf_a_verifier,
    ivt = nrow(hdj$ivt_form),
    consultation = nrow(hdj$contact_consultation),
    n_finales = n_finales,
    detail_ldl = .hdj_detail_ldl(n_finales, titre, lecture, extraction, length(valides)),
    mode_contacts = mode,
    n_contacts = length(hdj$consult_id)
  )
  wb <- openxlsx::createWorkbook()
  openxlsx::addWorksheet(wb, "Synth\u00e8se")
  openxlsx::writeData(wb, "Synth\u00e8se", synthese)
  openxlsx::setColWidths(wb, "Synth\u00e8se", cols = 1:2, widths = c(37, 44))
  if (length(lettres) > 1L) {
    champ <- function(x, nom) if (is.null(x[[nom]])) NA_character_ else x[[nom]]
    details <- data.frame(
      Fichier = fichiers,
      "Horodatage Softalmo" = vapply(lettres, champ, character(1), nom = "date_softalmo"),
      Contact = vapply(lettres, champ, character(1), nom = "contact"),
      Auteur = auteurs,
      "Titre dans la signature" = unname(firme[vapply(
        lettres, function(x) x$info$titre_signature, character(1))]),
      "Date LDL" = vapply(lettres, function(x) format(x$info$data_ldl, "%d/%m/%Y"), character(1)),
      Extraction = vapply(lettres, function(x) .libelle_ldl_hdj("Extraction LDL", x$esito),
                          character(1)),
      check.names = FALSE
    )
    openxlsx::addWorksheet(wb, "Lettres")
    openxlsx::writeData(wb, "Lettres", details, withFilter = TRUE)
    openxlsx::setColWidths(wb, "Lettres", seq_len(ncol(details)), c(29, 22, 43, 26, 25, 16, 29))
  }
  colonnes_fiche <- c(IVT = 0L, Consultation = 0L)
  for (nom in names(colonnes_fiche)) {
    champs <- if (nom == "IVT") hdj$ivt_form else hdj$contact_consultation
    openxlsx::addWorksheet(wb, nom)
    if (nrow(champs)) {
      ivt <- nom == "IVT"
      tableau <- .table_champs_hdj(champs, ivt)
      openxlsx::writeData(wb, nom, tableau, withFilter = nrow(tableau) > 1L)
      widths <- if (ivt) c(10, 40, 64, 25, 19, 26) else c(40, 92, 24, 10, 26)
      supplement <- c("Libell\u00e9 Softalmo" = 44, "Contact Softalmo" = 42, Partie = 12)
      widths <- c(widths, unname(supplement[intersect(names(tableau), names(supplement))]))
      colonnes_fiche[[nom]] <- ncol(tableau)
      lignes <- seq_len(nrow(tableau)) + 1L
      date <- if (ivt) 4L else 3L
      contenu <- if (ivt) 3L else 2L
      openxlsx::setColWidths(wb, nom, cols = seq_along(widths), widths = widths)
      openxlsx::addStyle(wb, nom, openxlsx::createStyle(wrapText = TRUE, valign = "top"),
                         rows = lignes, cols = seq_along(widths), gridExpand = TRUE)
      if (inherits(tableau[[date]], "POSIXt")) {
        openxlsx::addStyle(wb, nom, openxlsx::createStyle(numFmt = "dd/mm/yyyy hh:mm"),
                           rows = lignes, cols = date, gridExpand = TRUE, stack = TRUE)
      }
      hauteur <- vapply(strsplit(tableau[[contenu]], "\n", fixed = TRUE), function(s) {
        min(360, 9 + 14 * sum(pmax(1, ceiling(nchar(s, type = "width") / (widths[contenu] * 0.8)))))
      }, numeric(1))
      openxlsx::setRowHeights(wb, nom, rows = lignes, heights = hauteur)
    }
  }
  en_tete <- openxlsx::createStyle(fgFill = "#24364B", fontColour = "#FFFFFF",
                                      textDecoration = "bold")
  for (nom in names(wb)) {
    colonnes <- if (nom %in% names(colonnes_fiche)) colonnes_fiche[[nom]] else
      if (nom == "Lettres") ncol(details) else 2L
    if (!colonnes) next
    openxlsx::addStyle(wb, nom, en_tete, rows = 1L, cols = seq_len(colonnes),
                       gridExpand = TRUE)
    openxlsx::freezePane(wb, nom, firstRow = TRUE)
  }
  .hdj_scrivi_xlsx(wb, fiche)
}
