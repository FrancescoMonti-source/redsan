source("esporta_hdj_pilota.R", encoding = "UTF-8")
hdj <- environment(esporta_hdj_pilota)$hdj

date_exemple <- as.Date("2099-01-08")
iep <- sprintf("TEST-%02d", 1:7)
reference <- data.frame(IEP = iep, data_sejour = date_exemple)

champs <- data.frame(
  itemdataid = "test-champ", tdate = as.POSIXct("2099-01-08 00:01", tz = "UTC"),
  libelle = "Produit injecte OG", section = "IVT OG", cdata = "Produit fictif",
  texte_integral = "Observation fictive"
)

appels <- character()
echec_provisoire <- TRUE
hdj$ripristina_hdj_softalmo <- function(con, iep) {
  appels <<- c(appels, iep)
  if (iep == "TEST-03" && echec_provisoire) stop("Coupure simulee")
  list(
    consult_id = iep, ivt_form = champs, contact_consultation = champs,
    documenti_oct = data.frame(data_doc = champs$tdate, collegamento = "consultazione")
  )
}
hdj$.data_controllo_ivt <- function(con, hdj, data_sejour) {
  hdj$ivt_form$jour_sejour <- TRUE
  list(ivt = hdj$ivt_form, stato = "lu")
}
hdj$salva_pdf_oct <- function(con, documenti_oct, cartella) {
  file <- file.path(cartella, "OCT_01.pdf")
  writeBin(charToRaw("%PDF-Synthetic"), file)
  data.frame(file = file)
}
racine_docx <- tempfile("hdj-lettre-")
dir.create(file.path(racine_docx, "word"), recursive = TRUE)
dir.create(file.path(racine_docx, "_rels"))
writeLines(paste0(
  '<Types><Override PartName="/word/document.xml" ContentType="application/vnd.',
  'openxmlformats-officedocument.wordprocessingml.document.main+xml"/></Types>'
), file.path(racine_docx, "[Content_Types].xml"))
writeLines("<Relationships/>", file.path(racine_docx, "_rels", ".rels"))
writeLines(paste0(
  '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">',
  '<w:body><w:p><w:r><w:t>Le 08/01/2099</w:t></w:r></w:p>',
  '<w:p><w:r><w:t>Orthoptiste ayant r&#233;alis&#233; l&#39;OCT</w:t></w:r></w:p>',
  '<w:p><w:r><w:t>Salutations distingu&#233;es.</w:t></w:r></w:p>',
  '<w:p><w:r><w:t>Madame Exemple</w:t></w:r></w:p></w:body></w:document>'
), file.path(racine_docx, "word", "document.xml"))
archive <- tempfile(fileext = ".zip")
zip::zipr(archive, c("[Content_Types].xml", "_rels/.rels", "word/document.xml"),
          root = racine_docx, mode = "mirror")
byte <- readBin(archive, "raw", file.info(archive)$size)
payload <- base64enc::base64encode(c(raw(15L), memCompress(byte, "gzip")))
hdj$.choisi_ldl_hdj <- function(con, consult_id) {
  if (consult_id != "TEST-01") return(list(esito = "lettera_ivt_assente"))
  doc <- hdj$decodifica_docx_ivt(payload)
  c(doc, list(stato = "DRAFT", cle_auteur = "test-auteur", id_utilisateur_present = TRUE))
}
hdj$.schema_user_auteur <- function(con) data.frame()
hdj$.leggi_campi_user_auteur <- function(con, autori, colonnes, nomi) {
  data.frame(firstnamealpha = "Auteur", lastnamealpha = "Exemple")
}
hdj$autori_ldl_pilota <- function(con, iep_coorte) NULL

pilote <- tempfile("hdj-pilote-")
sortie <- tempfile("hdj-cohorte-")
p <- esporta_hdj_pilota(NULL, iep, reference, pilote)
stopifnot(nrow(p$dossier) == 5L, file.exists(p$suivi$fichier))
appels <- character()

r <- esporta_hdj_coorte(NULL, iep, reference, sortie)
suivi <- openxlsx::read.xlsx(r$fichier, "Suivi HDJ", sep.names = " ")
dossier <- file.path(sortie, "TEST-01", "HDJ.xlsx")
ivt <- openxlsx::read.xlsx(dossier, "IVT", sep.names = " ")
stopifnot(r$iep == 7L, r$dossier_exportes == 6L, identical(appels, iep),
          identical(suivi$IEP, iep), suivi$LDL[[1L]] == "Oui", suivi$LDL[[2L]] == "Non",
          suivi[["Statut LDL"]][[1L]] == "DRAFT",
          suivi[["Dates concordantes"]][[1L]] == "Oui",
          suivi[["Auteur LDL"]][[1L]] == "Exemple Auteur",
          file.exists(file.path(dirname(dossier), "lettre_IVT_DRAFT.docx")),
          suivi$LDL[[3L]] == "\u00c0 v\u00e9rifier", !is.na(suivi[["Date du s\u00e9jour"]][[3L]]),
          identical(openxlsx::getSheetNames(dossier), c("Synth\u00e8se", "IVT", "Consultation")),
          ivt[["Jour du s\u00e9jour"]][[1L]] == "Oui",
          ivt[["\u0152il"]][[1L]] == "OG")

unlink(file.path(sortie, "TEST-04", "OCT_01.pdf"))
appels <- character()
echec_provisoire <- FALSE
r <- esporta_hdj_coorte(NULL, iep, reference, sortie)
stopifnot(identical(appels, "TEST-03"), r$dossier_repris == 5L,
          r$dossier_exportes == 6L, r$dossiers_existants_a_verifier == 1L)

reference$data_sejour[[1L]] <- date_exemple + 1L
stopifnot(inherits(try(esporta_hdj_coorte(NULL, iep, reference, sortie),
                       silent = TRUE), "try-error"))
cat("Pilote, export et reprise verifies avec des donnees synthetiques.\n")

# Deux finales d'une meme venue avec une date commune et des titres differents.
document <- file.path(racine_docx, "word", "document.xml")
writeLines(sub("Madame Exemple", "Docteur Exemple", readLines(document)), document)
archive_b <- tempfile(fileext = ".zip")
zip::zipr(archive_b, c("[Content_Types].xml", "_rels/.rels", "word/document.xml"),
          root = racine_docx, mode = "mirror")
byte_b <- readBin(archive_b, "raw", file.info(archive_b)$size)
hdj$.choisi_ldl_hdj <- function(con, consult_id) {
  if (consult_id != "TEST-02") return(list(esito = "lettera_ivt_assente"))
  lettre <- function(contenu, heure) {
    list(esito = "docx_valido", byte = contenu, stato = "FINAL",
         cle_auteur = "test-auteur", contact = consult_id, date_softalmo = heure)
  }
  list(esito = "docx_valido", stato = "FINAL",
       lettres = list(lettre(byte, "2099-01-08 10:00:00"),
                      lettre(byte_b, "2099-01-08 11:00:00")))
}
sortie_finales <- tempfile("hdj-finales-")
resultat <- esporta_hdj_coorte(NULL, c("TEST-02", "TEST-03"), reference, sortie_finales)
dossier_finales <- file.path(sortie_finales, "TEST-02")
fiche <- file.path(dossier_finales, "HDJ.xlsx")
lettres <- openxlsx::read.xlsx(fiche, "Lettres", sep.names = " ")
suivi <- openxlsx::read.xlsx(resultat$fichier, "Suivi HDJ", sep.names = " ",
                             detectDates = TRUE)
stopifnot(resultat$dossier_exportes == 2L, identical(suivi$LDL, c("Oui", "Non")),
          suivi[["Date LDL"]][[1L]] == date_exemple,
          suivi[["Nombre de lettres finales"]][[1L]] == 2L,
          suivi[["Titre dans la signature"]][[1L]] == "Titres divergents",
          identical(lettres[["Titre dans la signature"]], c("Madame", "Docteur")),
          all(file.exists(file.path(dossier_finales, lettres$Fichier))),
          hdj$.fiche_hdj_complete(dossier_finales, "TEST-02"))
unlink(file.path(dossier_finales, lettres$Fichier[[2L]]))
stopifnot(!hdj$.fiche_hdj_complete(dossier_finales, "TEST-02"))
cat("Export et date commune de deux lettres finales verifies.\n")

sections <- data.frame(
  section = c("Oogfundus", "Subj.refractie\r\nR\u00e9fraction subjective",
              "Objectieve refractie\r\nR\u00e9fraction objective", "Refractie\r\nREFRACTION",
              "New folder\r\n0. Items de recopie OD-OG", "New folder\r\nEC1VERRES",
              "Eigen corr. 1\r\nCorrection port\u00e9e", "BLOC", "IVT OG", NA),
  dossier_consultation = c(1L, rep(0L, 9L))
)
stopifnot(identical(hdj$.hdj_section_consultation(sections),
                    c(rep(TRUE, 7L), rep(FALSE, 3L))))
cat("Classification des rubriques de consultation verifiee.\n")

jour <- "2099-01-08"
attribuable <- hdj$.hdj_contacts_sans_admission_attribuables
stopifnot(attribuable(jour), attribuable(rep(jour, 2L)),
          !attribuable(c(jour, "2099-01-09")), !attribuable(rep(jour, 3L)),
          !attribuable(c(jour, NA_character_)), !attribuable(character()))
cat("Attribution de deux contacts sans admission le meme jour verifiee.\n")

# Deux dates differentes, une seule correspond au sejour.
writeLines(sub("08/01/2099", "08/03/2099", readLines(document)), document)
archive_c <- tempfile(fileext = ".zip")
zip::zipr(archive_c, c("[Content_Types].xml", "_rels/.rels", "word/document.xml"),
          root = racine_docx, mode = "mirror")
byte_b <- readBin(archive_c, "raw", file.info(archive_c)$size)
sortie_dates <- tempfile("hdj-finales-dates-")
dates <- esporta_hdj_coorte(NULL, "TEST-02", reference, sortie_dates)
suivi_dates <- openxlsx::read.xlsx(dates$fichier, "Suivi HDJ", sep.names = " ",
                                   detectDates = TRUE)
stopifnot(suivi_dates[["Date LDL"]][[1L]] == date_exemple,
          suivi_dates[["Dates concordantes"]][[1L]] == "Oui",
          grepl("hors jour", suivi_dates[["D\u00e9tail LDL"]][[1L]], fixed = TRUE),
          length(list.files(file.path(sortie_dates, "TEST-02"),
                            pattern = "\\.docx$")) == 2L,
          is.na(hdj$.hdj_date_finales(as.numeric(date_exemple + c(1L, 2L)),
                                     date_exemple)$data),
          is.na(hdj$.hdj_date_finales(c(as.numeric(date_exemple), NA_real_),
                                     date_exemple)$data))
cat("Selection de la date du sejour parmi les lettres finales verifiee.\n")
