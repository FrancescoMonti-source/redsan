.choisi_ldl_hdj <- function(con, consult_id) {
  segnaposto <- paste(rep("?", length(consult_id)), collapse = ", ")
  liens <- DBI::dbGetQuery(con, paste0("
    SELECT cbriefid, status, cuserid AS cle_auteur, cconsultid,
           CONVERT(char(19), ddate, 120) AS date_softalmo,
           CASE WHEN NULLIF(LTRIM(RTRIM(cuserid)), '') IS NULL THEN 0 ELSE 1 END
             AS id_utilisateur_present
    FROM SoftalmoUser.brieven
    WHERE cconsultid IN (", segnaposto, ") AND COALESCE(isdeleted, 0) = 0
      AND cstddocname = 'lettre IVT'
    ORDER BY ddate, cbriefid
  "), params = as.list(consult_id))
  stati <- toupper(trimws(liens$status))
  finales <- which(stati %in% "FINAL")
  if (length(finales) > 1L) {
    lettres <- lapply(finales, function(i) .leggi_payload_ldl(con, liens[i, ], stati[[i]]))
    return(list(esito = if (all(vapply(lettres, function(x) x$esito == "docx_valido", logical(1)))) {
      "docx_valido"
    } else "lettres_finales_incomplete", stato = "FINAL", lettres = lettres))
  }
  if (length(finales)) return(.leggi_payload_ldl(con, liens[finales, ], "FINAL"))
  if (nrow(liens) == 1L && identical(stati[[1L]], "DRAFT")) {
    return(.leggi_payload_ldl(con, liens, "DRAFT"))
  }
  esito <- if (!nrow(liens)) "lettera_ivt_assente" else
    if (nrow(liens) > 1L) "piu_lettere_ivt" else "stato_non_ammesso"
  list(esito = esito)
}

.leggi_payload_ldl <- function(con, lien, stato) {
  riga <- DBI::dbGetQuery(con, "
    SELECT DATALENGTH(mattest) AS byte_sql, CONVERT(varchar(max), mattest) AS payload
    FROM SoftalmoUser.brieven
    WHERE cbriefid = CAST(? AS char(38)) AND status = CAST(? AS char(5))
      AND COALESCE(isdeleted, 0) = 0
  ", params = list(trimws(lien$cbriefid[[1L]]), stato))
  doc <- if (nrow(riga) != 1L || is.na(riga$payload[[1L]]) ||
             !nzchar(riga$payload[[1L]])) {
    list(esito = "payload_assente")
  } else if (nchar(riga$payload[[1L]], type = "bytes") != riga$byte_sql[[1L]]) {
    list(esito = "payload_incompleto")
  } else {
    decodifica_docx_ivt(riga$payload[[1L]])
  }

  doc$stato <- stato
  doc$cle_auteur <- lien$cle_auteur[[1L]]
  doc$id_utilisateur_present <- isTRUE(as.integer(lien$id_utilisateur_present[[1L]]) == 1L)
  doc$contact <- trimws(lien$cconsultid[[1L]])
  doc$date_softalmo <- lien$date_softalmo[[1L]]
  doc
}

.hdj_date_finales <- function(dates, date_sejour) {
  toutes_lisibles <- !anyNA(dates)
  commune <- toutes_lisibles && length(unique(dates)) == 1L
  concordantes <- which(dates == as.numeric(date_sejour))
  unique_sejour <- toutes_lisibles && length(concordantes) == 1L
  date <- if (commune) dates[[1L]] else if (unique_sejour) dates[[concordantes]] else NA_real_
  date <- as.Date(date, origin = "1970-01-01")
  list(data = date, coincide = date == date_sejour,
       stato = if (commune) "letta" else if (unique_sejour) "date_sejour_unique" else
         if (toutes_lisibles) "date_finales_divergentes" else "ambigua")
}

.libelles_ldl_hdj <- list(
  "Lecture de la date LDL" = c(
    letta = "Lue", non_trovata = "Introuvable", non_valida = "Date invalide",
    date_sejour_unique = "Date du s\u00e9jour retenue parmi les finales",
    date_finales_divergentes = "Dates des finales divergentes",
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
    lettres_finales_incomplete = "Lettres finales incompl\u00e8tes",
    non_testata = "Non contr\u00f4l\u00e9e"
  )
)

.libelle_ldl_hdj <- function(indicateur, valeur) {
  texte <- unname(.libelles_ldl_hdj[[indicateur]][valeur])
  if (length(texte) == 1L && !is.na(texte)) texte else "\u00c0 v\u00e9rifier"
}
