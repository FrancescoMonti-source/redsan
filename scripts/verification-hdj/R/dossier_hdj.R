.info_ldl_hdj <- function(byte, data_sejour) {
  tmp <- tempfile(fileext = ".docx")
  on.exit(unlink(tmp), add = TRUE)
  writeBin(byte, tmp)
  .leggi_ldl_docx(tmp, data_sejour)
}

.leggi_ldl_docx <- function(fichier, data_sejour) {
  voci <- utils::unzip(fichier, list = TRUE)
  leggi_xml <- function(nome) {
    membro <- unz(fichier, nome, open = "rb")
    on.exit(close(membro))
    dimensione <- voci$Length[match(nome, voci$Name)]
    xml2::read_xml(readBin(membro, "raw", n = dimensione), options = "NONET")
  }
  leggi_paragrafi <- function(xml, xpath) {
    paragrafi <- xml2::xml_find_all(xml, xpath)
    vapply(paragrafi, function(p) {
      nodi <- xml2::xml_find_all(p,
        ".//*[local-name()='t' or local-name()='br' or local-name()='cr' or local-name()='tab']")
      # Text boxes can contain their own paragraphs within an outer paragraph.
      proprietari <- xml2::xml_find_first(nodi, "ancestor::*[local-name()='p'][1]")
      nodi <- nodi[xml2::xml_path(proprietari) == xml2::xml_path(p)]
      pezzi <- xml2::xml_text(nodi)
      tipi <- xml2::xml_name(nodi)
      pezzi[tipi == "tab"] <- " "
      pezzi[tipi %in% c("br", "cr")] <- "\n"
      paste0(pezzi, collapse = "")
    }, character(1))
  }

  documento <- leggi_xml("word/document.xml")
  intestazioni <- lapply(grep("^word/header[0-9]+\\.xml$", voci$Name, value = TRUE),
                        leggi_xml)
  corpo <- leggi_paragrafi(documento,
    "/*[local-name()='document']/*[local-name()='body']//*[local-name()='p']")
  testa <- unlist(lapply(intestazioni, leggi_paragrafi, xpath = "//*[local-name()='p']"),
                  use.names = FALSE)
  info <- .controlli_testo_ldl(corpo, data_sejour, testa)
  istruzioni <- unlist(lapply(c(list(documento), intestazioni), function(x) {
    nodi <- xml2::xml_find_all(x, "//*[local-name()='instrText']")
    semplici <- xml2::xml_find_all(x, "//*[local-name()='fldSimple']/@*[local-name()='instr']")
    c(xml2::xml_text(nodi), xml2::xml_text(semplici))
  }), use.names = FALSE)
  info$champs_date_word <- sum(grepl(
    "\\b(?:DATE|CREATEDATE|SAVEDATE|PRINTDATE)\\b|\\bMERGEFIELD\\s+[^\\\\]*date",
    istruzioni, ignore.case = TRUE, perl = TRUE))
  info
}

.righe_ldl <- function(x) {
  x <- as.character(x)
  x <- unlist(strsplit(x, "\\r\\n|[\\r\\n]", perl = TRUE), use.names = FALSE)
  x <- trimws(gsub("[\u00a0\u202f\u2007]", " ", gsub("[\ufeff\u200b\u200e\u200f]", "", x)))
  x[nzchar(x)]
}

.data_da_righe_ldl <- function(righe, inline = FALSE) {
  prefisso <- if (inline) "\\ble\\s*:?\\s*" else
    "^(?:[\\p{L}][\\p{L} .'\u2019-]{0,44},\\s*)?le\\s*:?\\s*"
  giorno <- "([0-9]{1,2})\\s*[/.-]\\s*([0-9]{1,2})\\s*[/.-]\\s*([0-9]{4})(?![0-9])"
  modello <- paste0(prefisso, giorno)
  solo_le <- grep(paste0(prefisso, "$"), righe, ignore.case = TRUE, perl = TRUE)
  solo_le <- solo_le[solo_le < length(righe)]
  if (length(solo_le)) righe <- c(righe, paste(righe[solo_le], righe[solo_le + 1L]))
  matches <- unlist(regmatches(righe, gregexpr(modello, righe, ignore.case = TRUE, perl = TRUE)),
                    use.names = FALSE)
  matches <- as.character(matches)
  testi <- regmatches(matches, regexec(modello, matches, ignore.case = TRUE, perl = TRUE))
  candidati <- vapply(testi, function(x) {
    sprintf("%02d/%02d/%04d", as.integer(x[[2L]]), as.integer(x[[3L]]), as.integer(x[[4L]]))
  }, character(1))
  date <- as.Date(candidati, format = "%d/%m/%Y")
  valide <- unique(date[!is.na(date) & format(date, "%d/%m/%Y") == candidati])
  list(data = if (length(valide) == 1L) valide[[1L]] else as.Date(NA),
       stato = if (length(valide) > 1L) "ambigua" else if (length(valide)) "letta" else
         if (length(candidati)) "non_valida" else "non_trovata")
}

.controlli_testo_ldl <- function(paragrafi, data_sejour, intestazioni = character()) {
  paragrafi <- .righe_ldl(paragrafi)
  intestazioni <- .righe_ldl(intestazioni)
  data <- list(data = as.Date(NA), stato = "non_trovata")
  fonte_data <- NA_character_
  repere <- "\\borthoptiste\\s+ayant\\s+r[e\u00e9]alis[e\u00e9]\\s+l\\s*['\u2019\u02bc]\\s*oct\\b"
  v <- regexpr(repere, paragrafi, ignore.case = TRUE, perl = TRUE)
  i <- which(v > 0L)[1L]
  if (!is.na(i)) {
    prefisso_riga <- substr(paragrafi[[i]], 1L, v[[i]] - 1L)
    prima <- head(paragrafi, i - 1L)
    for (n in c(1L, 3L)) {
      intorno <- .righe_ldl(c(tail(prima, n), prefisso_riga))
      intorno <- intorno[!grepl("\\b(?:n[e\u00e9]e?|naissance)\\s*(?:le\\b|:)",
                               intorno, ignore.case = TRUE, perl = TRUE)]
      data <- .data_da_righe_ldl(intorno, inline = TRUE)
      if (data$stato != "non_trovata") break
    }
    if (data$stato == "letta") fonte_data <- "avant_orthoptiste"
  }
  if (data$stato == "non_trovata") {
    data <- .data_da_righe_ldl(head(paragrafi, 30L))
    if (data$stato == "letta") fonte_data <- "corps"
  }
  if (data$stato == "non_trovata") {
    data <- .data_da_righe_ldl(intestazioni)
    if (data$stato == "letta") fonte_data <- "en_tete"
  }
  if (data$stato == "non_trovata") {
    apertura <- paste(head(paragrafi, 18L), collapse = "\n")
    esordio <- "\\b(?:orthoptiste|m[eé]decin\\s+ayant|motif\\s+d['’]hospitalisation|cher(?:s|e|es)?\\s|chère\\s|votre\\s+patient(?:e)?)\\b"
    i <- regexpr(esordio, apertura, ignore.case = TRUE, perl = TRUE)[[1L]]
    if (i > 0L) apertura <- substr(apertura, 1L, i - 1L)
    prima_del_corpo <- .righe_ldl(apertura)
    prima_del_corpo <- prima_del_corpo[!grepl(
      "\\b(?:n[eé]e?|naissance|date\\s+de\\s+naissance)\\s*(?:le\\b|:)",
      prima_del_corpo, ignore.case = TRUE, perl = TRUE)]
    data <- .data_da_righe_ldl(prima_del_corpo, inline = TRUE)
    if (data$stato == "letta") fonte_data <- "ouverture_corps"
  }
  data_ldl <- data$data
  stato_data <- data$stato
  date_qualsiasi <- "[0-9]{1,2}\\s*[/.-]\\s*[0-9]{1,2}\\s*[/.-]\\s*[0-9]{4}"
  le_date <- paste0("\\ble\\s*:?\\s*", date_qualsiasi)

  # Only look for titles after the closing formula, where a signature belongs.
  chiusura <- "salutations[[:space:]]+distingu\u00e9es|sentiments[[:space:]]+distingu\u00e9s|salutations[[:space:]]+confraternelles|bien[[:space:]]+confraternellement"
  pos <- grep(chiusura, paragrafi, ignore.case = TRUE)
  titolo <- "indetermine"
  if (length(pos)) {
    i <- tail(pos, 1L)
    fine <- sub(paste0("^.*(?:", chiusura, ")[[:space:].,:;!-]*"), "",
                paragrafi[[i]], ignore.case = TRUE, perl = TRUE)
    blocco <- c(fine, head(paragrafi[seq_along(paragrafi) > i], 4L))
    corrisp <- regmatches(blocco, regexpr(
      "^(?:Madame|Monsieur|Docteur|Dcoteur|Dre?|Mme|M)\\.?[[:space:]]+(?=[[:alpha:]])",
      blocco, ignore.case = TRUE, perl = TRUE))
    titoli <- tolower(gsub("[[:space:].]", "", corrisp))
    categorie <- unique(ifelse(titoli %in% c("docteur", "dcoteur", "dr", "dre"), "docteur",
                               ifelse(titoli %in% c("madame", "mme"), "madame", "monsieur")))
    if (length(categorie) == 1L) titolo <- categorie[[1L]]
    if (length(categorie) > 1L) titolo <- "ambigu"
  }

  list(data_ldl = data_ldl, stato_data_ldl = stato_data, fonte_data_ldl = fonte_data,
       data_numerica_corps = any(grepl(date_qualsiasi, paragrafi, perl = TRUE)),
       le_data_corps = any(grepl(le_date, paragrafi, ignore.case = TRUE, perl = TRUE)),
       prima_riga_le_data = grep(le_date, paragrafi, ignore.case = TRUE, perl = TRUE)[1L],
       date_sejour_identique = if (anyNA(c(data_ldl, data_sejour))) NA else
         data_ldl == data_sejour,
       titre_signature = titolo)
}

.choisi_ldl_hdj <- function(con, consult_id) {
  liens <- DBI::dbGetQuery(con, "
    SELECT cbriefid, status, cuserid AS cle_auteur,
           CASE WHEN NULLIF(LTRIM(RTRIM(cuserid)), '') IS NULL THEN 0 ELSE 1 END
             AS id_utilisateur_present
    FROM SoftalmoUser.brieven
    WHERE cconsultid = ? AND COALESCE(isdeleted, 0) = 0
      AND cstddocname = 'lettre IVT'
  ", params = list(consult_id))
  stato <- toupper(trimws(liens$status))
  finales <- which(stato %in% "FINAL")
  if (length(finales) > 1L) return(list(esito = "piu_lettere_finali"))
  if (length(finales) == 1L) {
    i <- finales[[1L]]
  } else if (nrow(liens) == 1L && identical(stato[[1L]], "DRAFT")) {
    i <- 1L
  } else {
    esito <- if (!nrow(liens)) "lettera_ivt_assente" else
      if (nrow(liens) > 1L) "piu_lettere_ivt" else "stato_non_ammesso"
    return(list(esito = esito))
  }

  riga <- DBI::dbGetQuery(con, "
    SELECT DATALENGTH(mattest) AS byte_sql, CONVERT(varchar(max), mattest) AS payload
    FROM SoftalmoUser.brieven
    WHERE cbriefid = CAST(? AS char(38)) AND status = CAST(? AS char(5))
      AND COALESCE(isdeleted, 0) = 0
  ", params = list(trimws(liens$cbriefid[[i]]), stato[[i]]))
  doc <- if (nrow(riga) != 1L || is.na(riga$payload[[1L]]) ||
             !nzchar(riga$payload[[1L]])) {
    list(esito = "payload_assente")
  } else if (nchar(riga$payload[[1L]], type = "bytes") != riga$byte_sql[[1L]]) {
    list(esito = "payload_incompleto")
  } else {
    decodifica_docx_ivt(riga$payload[[1L]])
  }

  doc$stato <- stato[[i]]
  doc$cle_auteur <- liens$cle_auteur[[i]]
  doc$id_utilisateur_present <- isTRUE(as.integer(liens$id_utilisateur_present[[i]]) == 1L)
  doc
}

.date_sejour_coorte <- function(riferimento, iep) {
  assente <- as.Date(NA)
  if (is.null(riferimento)) return(list(data = assente, stato = "file_non_fornito"))
  id <- trimws(as.character(riferimento$IEP))
  valori <- riferimento$data_sejour[which(id == iep)]
  if (!length(valori)) return(list(data = assente, stato = "iep_assente_nel_file"))
  valori <- valori[!is.na(valori) & nzchar(trimws(as.character(valori)))]
  if (!length(valori)) return(list(data = assente, stato = "data_assente_nel_file"))

  if (inherits(valori, "Date")) {
    date <- valori
  } else if (inherits(valori, "POSIXt")) {
    date <- as.Date(format(valori, "%Y-%m-%d"))
  } else {
    testo <- trimws(as.character(valori))
    date <- as.Date(rep(NA_character_, length(valori)))
    for (fmt in c("%d/%m/%Y", "%Y-%m-%d")) {
      lette <- as.Date(testo, format = fmt)
      valide <- which(!is.na(lette) & format(lette, fmt) == testo)
      date[valide] <- lette[valide]
    }
  }

  if (anyNA(date)) return(list(data = assente, stato = "data_non_valida_nel_file"))
  date <- unique(date)
  if (length(date) != 1L) return(list(data = assente, stato = "date_distinte_nel_file"))
  list(data = date[[1L]], stato = "letta_dal_file")
}

.iep_distinti_hdj <- function(iep_coorte) {
  if (is.data.frame(iep_coorte)) {
    colonna <- which(tolower(names(iep_coorte)) == "iep")
    if (!length(colonna) && ncol(iep_coorte) == 1L) colonna <- 1L
    if (length(colonna) != 1L) stop("Passa il vettore degli IEP.")
    iep_coorte <- iep_coorte[[colonna]]
  }
  x <- trimws(as.character(iep_coorte))
  unique(x[!is.na(x) & nzchar(x)])
}

.primi_iep_hdj <- function(iep_coorte) {
  iep <- head(.iep_distinti_hdj(iep_coorte), 5L)
  stopifnot(length(iep) == 5L)
  iep
}

.data_controllo_ivt <- function(con, hdj, data_sejour) {
  ivt <- hdj$ivt_form
  ivt$jour_sejour <- rep(NA, nrow(ivt))
  if (!nrow(ivt)) return(list(ivt = ivt, stato = "aucun_champ"))
  r <- tryCatch(DBI::dbGetQuery(con, "
    SELECT itemdataid, CONVERT(char(19), tdate, 120) AS horodatage_ivt
    FROM SoftalmoUser.itemdata
    WHERE consultid = ?
  ", params = list(hdj$consult_id)), error = function(e) NULL)
  if (is.null(r)) return(list(ivt = ivt, stato = "lecture_sql_impossible"))

  cle <- trimws(r$itemdataid)
  idx <- match(trimws(ivt$itemdataid), cle)
  if (length(idx) != nrow(ivt) || anyNA(idx) || anyDuplicated(cle)) {
    return(list(ivt = ivt, stato = "rattachement_incomplet"))
  }

  x <- r$horodatage_ivt[idx]
  # UTC here is only the Excel encoding for a wall-clock time read from SQL.
  ivt$tdate <- as.POSIXct(x, format = "%Y-%m-%d %H:%M:%S", tz = "UTC")
  jour <- as.Date(substr(x, 1L, 10L), format = "%Y-%m-%d")
  if (!is.na(data_sejour)) ivt$jour_sejour <- jour == data_sejour
  stato <- if (is.na(data_sejour)) "date_sejour_absente" else "lu"
  list(ivt = ivt, stato = stato)
}

.texte_champ_hdj <- function(x) {
  x <- as.character(x)
  if (!length(x) || all(is.na(x))) return(NA_character_)
  x <- paste(x[!is.na(x)], collapse = "\n")
  x <- gsub("\\r\\n|\\r", "\n", x, perl = TRUE)
  x <- gsub("[\\x01-\\x08\\x0B\\x0C\\x0E-\\x1F]", "", x, perl = TRUE)
  if (nzchar(trimws(x))) x else NA_character_
}

.champs_renseignes_hdj <- function(champs) {
  if (!nrow(champs)) return(champs)
  champs$cdata <- vapply(champs$cdata, .texte_champ_hdj, character(1))
  champs$texte_integral <- vapply(champs$texte_integral, .texte_champ_hdj, character(1))
  champs[!is.na(champs$cdata) | !is.na(champs$texte_integral), , drop = FALSE]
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
  if (ivt) {
    cote <- paste(champs$section, libelle)
    droite <- grepl("\\bOD\\b", cote, ignore.case = TRUE, perl = TRUE)
    gauche <- grepl("\\bOG\\b", cote, ignore.case = TRUE, perl = TRUE)
    oeil <- ifelse(droite & gauche, "\u00c0 v\u00e9rifier",
                   ifelse(droite, "OD", ifelse(gauche, "OG", NA_character_)))
    jours <- champs$jour_sejour
    if (is.null(jours)) jours <- rep(NA, nrow(champs))
    jour <- ifelse(is.na(jours), "\u00c0 v\u00e9rifier", ifelse(jours, "Oui", "Non"))
    out <- data.frame(
      "\u0152il" = oeil[r], "Libell\u00e9" = libelle[r],
      "Contenu" = unlist(parties, use.names = FALSE),
      "Horodatage du champ IVT" = champs$tdate[r],
      "Jour du s\u00e9jour" = jour[r], "Section Softalmo" = champs$section[r],
      check.names = FALSE
    )
  } else {
    out <- data.frame(
      "Rubrique" = libelle[r], "Contenu" = unlist(parties, use.names = FALSE),
      "Horodatage du champ" = champs$tdate[r], check.names = FALSE
    )
  }
  if (any(n > 1L)) out$Partie <- ifelse(n[r] > 1L, paste0(sequence(n), "/", n[r]), NA_character_)
  out
}

pilota_dossier_hdj <- function(con, iep_coorte, destinazione = NULL, riferimento_sejour = NULL) {
  .estrai_dossier_hdj(con, .primi_iep_hdj(iep_coorte), destinazione, riferimento_sejour)
}

.estrai_dossier_hdj <- function(con, iep, destinazione, riferimento_sejour,
                               au = NULL, progresso = NULL) {
  if (!is.null(riferimento_sejour) &&
      (!is.data.frame(riferimento_sejour) ||
       !all(c("IEP", "data_sejour") %in% names(riferimento_sejour)))) {
    stop("riferimento_sejour deve avere le colonne IEP e data_sejour.")
  }
  for (p in c("base64enc", "DBI", "xml2")) {
    if (!requireNamespace(p, quietly = TRUE)) stop("Package requis : ", p)
  }
  if (!is.null(destinazione)) {
    stopifnot(length(destinazione) == 1L, !is.na(destinazione), dir.exists(destinazione))
    for (p in c("openxlsx", "zip")) {
      if (!requireNamespace(p, quietly = TRUE)) stop("Package requis : ", p)
    }
  }

  rapport_vuoto <- function(k) {
    data.frame(caso = k, oct = NA_integer_, oct_da_verificare = NA_integer_,
                    ivt = NA_integer_, consultation = NA_integer_,
                    ldl = "non_testata", stato = NA_character_, firma_docx = NA_character_,
                    cuserid_presente = NA, lettura_data_ldl = "non_testata",
                    data_sejour_file = "non_testata", data_uguale_sejour = NA,
                    date_ivt = "non_testate", ivt_hors_jour_sejour = NA_integer_,
                    ivt_horodatage_assente = NA_integer_, dossier = "non_richiesto")
  }
  prova <- function(k) {
    r <- rapport_vuoto(k)
    riferimento <- .date_sejour_coorte(riferimento_sejour, iep[[k]])
    r$data_sejour_file <- riferimento$stato
    hdj <- tryCatch(ripristina_hdj_softalmo(con, iep[[k]]),
      softalmo_consultazione_non_univoca = function(e) "consultazione_non_univoca",
      error = function(e) "errore_estrazione")
    if (is.character(hdj)) {
      r$ldl <- hdj
      if (!is.null(destinazione)) r$dossier <- hdj
      return(r)
    }

    pdf <- hdj$documenti_oct
    consegnabili <- pdf$collegamento %in% c("consultazione", "stessa_ammissione", "dossier_e_date")
    r$oct <- sum(consegnabili)
    r$oct_da_verificare <- sum(!consegnabili)
    hdj$ivt_form <- .champs_renseignes_hdj(hdj$ivt_form)
    hdj$contact_consultation <- .champs_renseignes_hdj(hdj$contact_consultation)
    date_ivt <- .data_controllo_ivt(con, hdj, riferimento$data)
    hdj$ivt_form <- date_ivt$ivt
    r$date_ivt <- date_ivt$stato
    r$ivt <- nrow(hdj$ivt_form)
    if (date_ivt$stato %in% c("lu", "aucun_champ", "date_sejour_absente")) {
      r$ivt_horodatage_assente <- sum(is.na(hdj$ivt_form$tdate))
    }
    if (date_ivt$stato %in% c("lu", "aucun_champ")) {
      r$ivt_hors_jour_sejour <- sum(hdj$ivt_form$jour_sejour %in% FALSE)
    }
    r$consultation <- nrow(hdj$contact_consultation)
    doc <- tryCatch(.choisi_ldl_hdj(con, hdj$consult_id),
                    error = function(e) list(esito = "errore_lettura_ldl"))
    r$ldl <- doc$esito
    if (!is.null(doc$stato)) {
      r$stato <- doc$stato
      r$cuserid_presente <- doc$id_utilisateur_present
    }

    info <- list(data_ldl = as.Date(NA), stato_data_ldl = "non_testata",
                 date_sejour_identique = NA, titre_signature = "indetermine")
    if (identical(doc$esito, "docx_valido")) {
      info$stato_data_ldl <- "errore_xml"
      info <- tryCatch(.info_ldl_hdj(doc$byte, riferimento$data), error = function(e) info)
      r$lettura_data_ldl <- info$stato_data_ldl
      r$firma_docx <- info$titre_signature
      r$data_uguale_sejour <- info$date_sejour_identique
    }
    if (is.null(destinazione)) return(r)

    if (!is.null(au)) {
      if (doc$esito == "errore_lettura_ldl" || date_ivt$stato == "lecture_sql_impossible") {
        r$dossier <- "lettura_sql_da_riprovare"
        return(r)
      }
      if (identical(doc$esito, "docx_valido") && length(doc$cle_auteur)) {
        auteur <- tryCatch(au(doc$cle_auteur), error = function(e) NULL)
        if (is.null(auteur)) {
          r$dossier <- "autore_da_riprovare"
          return(r)
        }
        doc$auteur <- auteur
      }
    }

    r$dossier <- tryCatch({
      .esporta_pilota_hdj(con, destinazione, iep[[k]], hdj, pdf, consegnabili,
                          doc, info, riferimento)
    }, error = function(e) "errore_scrittura")
    r
  }

  do.call(rbind, lapply(seq_along(iep), function(k) {
    r <- tryCatch(prova(k), error = function(e) {
      r <- rapport_vuoto(k)
      r$ldl <- "errore_inatteso"
      if (!is.null(destinazione)) r$dossier <- "errore_inatteso"
      r
    })
    if (!is.null(progresso)) progresso(k, r$dossier)
    r
  }))
}

.libelles_ldl_hdj <- list(
  "Lecture de la date LDL" = c(
    letta = "Lue", non_trovata = "Introuvable", non_valida = "Date invalide",
    ambigua = "Plusieurs dates possibles", non_testata = "Non contr\u00f4l\u00e9e",
    errore_xml = "Lecture du document impossible", docx_assente = "Document absent",
    piu_docx = "Plusieurs documents disponibles"
  ),
  "Extraction LDL" = c(
    docx_valido = "DOCX valide", lettera_ivt_assente = "Lettre IVT absente",
    piu_lettere_finali = "Plusieurs lettres finales", piu_lettere_ivt = "Plusieurs lettres IVT",
    stato_non_ammesso = "Statut \u00e0 v\u00e9rifier", payload_assente = "Contenu absent",
    payload_incompleto = "Contenu incomplet", base64_non_valido = "Encodage invalide",
    zlib_non_trovato = "Compression non reconnue", docx_non_riconosciuto = "Format Word non reconnu",
    errore_lettura_ldl = "Lecture impossible", errore_decodifica = "D\u00e9codage impossible",
    non_testata = "Non contr\u00f4l\u00e9e"
  )
)

.libelle_ldl_hdj <- function(indicateur, valeur) {
  texte <- unname(.libelles_ldl_hdj[[indicateur]][valeur])
  if (length(texte) == 1L && !is.na(texte)) texte else "\u00c0 v\u00e9rifier"
}

.esporta_pilota_hdj <- function(con, destinazione, iep, hdj, pdf, consegnabili,
                               doc, info, riferimento) {
  if (!grepl("^[A-Za-z0-9_-]+$", iep) ||
      grepl("^(CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])$", iep, ignore.case = TRUE)) {
    return("iep_non_valido_per_cartella")
  }
  destinazione <- normalizePath(destinazione, winslash = "/", mustWork = TRUE)
  uscita <- file.path(destinazione, iep)
  if (file.exists(uscita)) return("dossier_esiste_gia")
  lavoro <- tempfile(pattern = ".hdj-", tmpdir = destinazione)
  if (!dir.create(lavoro)) stop("Dossier de travail indisponible.")
  lavoro <- normalizePath(lavoro, winslash = "/", mustWork = TRUE)
  stopifnot(identical(dirname(lavoro), destinazione))
  on.exit(unlink(lavoro, recursive = TRUE), add = TRUE)

  oct <- pdf[consegnabili, , drop = FALSE]
  if (nrow(oct)) salva_pdf_oct(con, oct, lavoro)
  lettera <- NA_character_
  if (identical(doc$esito, "docx_valido")) {
    lettera <- if (doc$stato == "DRAFT") "lettre_IVT_DRAFT.docx" else "lettre_IVT.docx"
    writeBin(doc$byte, file.path(lavoro, lettera))
  }

  j <- function(x) if (is.na(x)) "\u00c0 v\u00e9rifier" else if (x) "Oui" else "Non"
  firme <- c(madame = "Madame", monsieur = "Monsieur", docteur = "Docteur",
             indetermine = "Ind\u00e9termin\u00e9", ambigu = "Ambigu")
  stato <- if (is.null(doc$stato)) NA_character_ else doc$stato
  synthese <- data.frame(
    "Indicateur" = c("IEP", "Date du s\u00e9jour (fichier de cohorte)", "Date dans la LDL",
                    "Date LDL = date du s\u00e9jour", "Lecture de la date LDL",
                    "Statut LDL (Softalmo)", "Fichier LDL", "Extraction LDL", "Titre dans la signature",
                    "Cat\u00e9gorie du signataire", "Auteur Correspondances",
                    "PDF OCT", "PDF OCT \u00e0 v\u00e9rifier", "Champs IVT", "Champs Consultation"),
    "Valeur" = c(iep, format(riferimento$data, "%d/%m/%Y"),
                 format(info$data_ldl, "%d/%m/%Y"), j(info$date_sejour_identique),
                 .libelle_ldl_hdj("Lecture de la date LDL", info$stato_data_ldl),
                 stato, lettera, .libelle_ldl_hdj("Extraction LDL", doc$esito),
                 unname(firme[info$titre_signature]),
                 switch(info$titre_signature, madame = "Interne", monsieur = "Interne",
                        docteur = "Chef", "\u00c0 v\u00e9rifier"),
                 if (is.null(doc$auteur) || is.na(doc$auteur)) "\u00c0 v\u00e9rifier" else doc$auteur,
                 sum(consegnabili), sum(!consegnabili), nrow(hdj$ivt_form),
                 nrow(hdj$contact_consultation)), check.names = FALSE
  )
  wb <- openxlsx::createWorkbook()
  openxlsx::addWorksheet(wb, "Synth\u00e8se")
  openxlsx::writeData(wb, "Synth\u00e8se", synthese)
  openxlsx::setColWidths(wb, "Synth\u00e8se", cols = 1:2, widths = c(37, 44))
  colonnes_fiche <- c(IVT = 0L, Consultation = 0L)
  for (nom in names(colonnes_fiche)) {
    champs <- if (nom == "IVT") hdj$ivt_form else hdj$contact_consultation
    openxlsx::addWorksheet(wb, nom)
    if (nrow(champs)) {
      ivt <- nom == "IVT"
      tableau <- .table_champs_hdj(champs, ivt)
      openxlsx::writeData(wb, nom, tableau, withFilter = nrow(tableau) > 1L)
      widths <- if (ivt) c(10, 40, 64, 25, 19, 26) else c(40, 92, 24)
      if (ncol(tableau) > length(widths)) widths <- c(widths, 12)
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
    colonnes <- if (nom %in% names(colonnes_fiche)) colonnes_fiche[[nom]] else 2L
    if (!colonnes) next
    openxlsx::addStyle(wb, nom, en_tete, rows = 1L, cols = seq_len(colonnes),
                       gridExpand = TRUE)
    openxlsx::freezePane(wb, nom, firstRow = TRUE)
  }
  .hdj_scrivi_xlsx(wb, file.path(lavoro, "HDJ.xlsx"))
  if (!dir.create(uscita, showWarnings = FALSE)) {
    if (file.exists(uscita)) return("dossier_esiste_gia")
    return("errore_pubblicazione")
  }
  uscita <- normalizePath(uscita, winslash = "/", mustWork = TRUE)
  stopifnot(identical(dirname(uscita), destinazione))
  pubblicato <- FALSE
  on.exit(if (!pubblicato) unlink(uscita, recursive = TRUE), add = TRUE)
  fiche <- file.path(lavoro, "HDJ.xlsx")
  file <- setdiff(list.files(lavoro, full.names = TRUE), fiche)
  if (length(file) && !all(file.copy(file, uscita, overwrite = FALSE))) {
    return("errore_pubblicazione")
  }
  if (!file.copy(fiche, uscita, overwrite = FALSE)) return("errore_pubblicazione")
  pubblicato <- TRUE
  "salvato"
}
