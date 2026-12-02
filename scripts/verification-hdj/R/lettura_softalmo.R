ripristina_hdj_softalmo <- function(con, iep) {
  stopifnot(is.character(iep), length(iep) == 1L,
            !is.na(iep), nzchar(trimws(iep)))
  iep <- trimws(iep)

  admission <- DBI::dbGetQuery(con, "
    SELECT admissionid FROM SoftalmoUser.admissions WHERE accountnr = ?
  ", params = list(iep))
  attribution_impossible <- function(motif, n = 0L) {
    stop(errorCondition(motif, class = "softalmo_consultazione_non_univoca",
                        motif = motif, n_consultazioni = n))
  }
  if (nrow(admission) != 1L) {
    attribution_impossible(if (nrow(admission)) "ammissioni_multiple" else "ammissione_assente")
  }
  consultations <- DBI::dbGetQuery(con, "
    WITH admission AS (
      SELECT admissionid, patientid, admitdatetime, dischargedatetime
      FROM SoftalmoUser.admissions WHERE accountnr = ?
    ), directs AS (
      SELECT c.consultid, c.dossierid, c.admissionid, c.tdate AS date_consultation,
             a.admitdatetime, a.dischargedatetime, 1 AS direct,
             CONVERT(char(10), c.tdate, 23) AS jour_contact,
             COUNT(*) OVER () AS n_directs,
             CASE WHEN CAST(c.tdate AS date) BETWEEN CAST(a.admitdatetime AS date)
               AND CAST(COALESCE(a.dischargedatetime, a.admitdatetime) AS date)
               THEN 1 ELSE 0 END AS dans_sejour
      FROM admission AS a JOIN SoftalmoUser.consult AS c ON c.admissionid = a.admissionid
    )
    SELECT * FROM directs WHERE n_directs = 1 OR dans_sejour = 1
    UNION ALL
    SELECT c.consultid, c.dossierid, c.admissionid, c.tdate,
           a.admitdatetime, a.dischargedatetime, 0,
           CONVERT(char(10), c.tdate, 23), 0, 1
    FROM admission AS a JOIN SoftalmoUser.consult AS c ON c.dossierid = a.patientid
    WHERE NOT EXISTS (SELECT 1 FROM directs)
      AND NULLIF(LTRIM(RTRIM(c.admissionid)), '') IS NULL
      AND c.tdate >= CAST(a.admitdatetime AS date)
      AND c.tdate < DATEADD(day, 1, CAST(
          COALESCE(a.dischargedatetime, a.admitdatetime) AS date))
    ORDER BY date_consultation, consultid
  ", params = list(iep))
  if (!nrow(consultations)) attribution_impossible("consultazione_non_attribuita")
  if (any(consultations$direct == 0L) &&
      !.hdj_contacts_sans_admission_attribuables(consultations$jour_contact)) {
    attribution_impossible("candidate_senza_ammissione_multiple", nrow(consultations))
  }
  dossiers <- unique(trimws(consultations$dossierid))
  if (anyDuplicated(consultations$consultid) || length(dossiers) != 1L ||
      is.na(dossiers[[1L]]) || !nzchar(dossiers[[1L]])) {
    attribution_impossible("consultazioni_incoerenti", nrow(consultations))
  }
  consult_id <- consultations$consultid
  stopifnot(!anyNA(consult_id), all(nzchar(trimws(consult_id))))
  leggi_champs <- function(id) DBI::dbGetQuery(con, "
    WITH saisie AS (
      SELECT itemdataid, itemid, tdate, validated, cdata, mdata
      FROM SoftalmoUser.itemdata
      WHERE consultid = ?
    ),
    arbre AS (
      SELECT DISTINCT i.itemid AS champ_id, i.parentid,
             CAST(i.itemname AS nvarchar(255)) AS libelle, 0 AS niveau
      FROM saisie AS s
      JOIN SoftalmoUser.items AS i ON i.itemid = s.itemid
      UNION ALL
      SELECT a.champ_id, p.parentid,
             CAST(p.itemname AS nvarchar(255)), a.niveau + 1
      FROM arbre AS a
      JOIN SoftalmoUser.items AS p ON p.itemid = a.parentid
      WHERE a.niveau < 12
    )
    SELECT s.itemdataid, s.itemid, s.tdate, s.validated, CAST(s.cdata AS nvarchar(255)) AS cdata,
           CAST(i.itemname AS nvarchar(255)) AS libelle,
           CAST(p.itemname AS nvarchar(255)) AS section,
           CASE WHEN EXISTS (
             SELECT 1 FROM arbre AS a
             WHERE a.champ_id = s.itemid AND a.libelle LIKE '%Consultation%'
           ) THEN 1 ELSE 0 END AS dossier_consultation,
           CAST(s.mdata AS nvarchar(255)) AS texte_integral,
           DATALENGTH(CAST(s.cdata AS nvarchar(max))) AS byte_valore,
           DATALENGTH(CAST(s.mdata AS nvarchar(max))) AS byte_testo
    FROM saisie AS s
    LEFT JOIN SoftalmoUser.items AS i ON i.itemid = s.itemid
    LEFT JOIN SoftalmoUser.items AS p ON p.itemid = i.parentid
    ORDER BY s.tdate, i.norder, s.itemdataid
  ", params = list(id))

  champs <- do.call(rbind, lapply(consult_id, function(id) {
    t <- leggi_champs(id)
    for (colonne in list(c("cdata", "byte_valore"), c("texte_integral", "byte_testo"))) {
      lunghe <- which(t[[colonne[[2L]]]] > 510L)
      fonte <- if (colonne[[1L]] == "cdata") "cdata" else "mdata"
      for (i in lunghe) {
        t[[colonne[[1L]]]][i] <- .hdj_texte_long(con, id, t$itemdataid[i],
                                                  fonte, t[[colonne[[2L]]]][i])
      }
    }
    t$consultid <- rep(id, nrow(t))
    t
  }))

  selezionati <- paste(rep("?", length(consult_id)), collapse = ", ")
  documenti_oct <- DBI::dbGetQuery(con, paste0("
    WITH selezionati AS (
      SELECT consultid, admissionid, CAST(tdate AS date) AS giorno
      FROM SoftalmoUser.consult WHERE consultid IN (", selezionati, ")
    )
    SELECT m.cobjectid AS id, m.tdate AS data_doc, t.cname AS tipo,
           m.fileextension AS estensione, DATALENGTH(m.imagecontent) AS byte_in_sql,
           CASE WHEN EXISTS (
             SELECT 1 FROM selezionati AS s WHERE s.consultid = m.cconsultid
           ) THEN 1 ELSE 0 END AS contatto_selezionato,
           CASE WHEN NULLIF(LTRIM(RTRIM(m.cconsultid)), '') IS NOT NULL
             THEN 1 ELSE 0 END AS contatto_esplicito,
           CASE WHEN CAST(m.tdate AS date) <= CAST(
                COALESCE(a.dischargedatetime, a.admitdatetime) AS date)
             THEN 1 ELSE 0 END AS giorno_nel_sejour,
           CASE WHEN contatti.n = 1 AND EXISTS (
             SELECT 1 FROM selezionati AS s
             WHERE s.admissionid = a.admissionid AND s.giorno = CAST(m.tdate AS date)
           ) THEN 1 ELSE 0 END AS giorno_contatto_diretto,
           CASE WHEN EXISTS (
             SELECT 1 FROM SoftalmoUser.admissions AS altra
             WHERE altra.admissionid <> a.admissionid
               AND (altra.patientid = a.patientid OR altra.patientid = m.cdossierid)
               AND m.tdate >= CAST(altra.admitdatetime AS date)
               AND (
                 m.tdate < DATEADD(day, 1, CAST(
                   COALESCE(altra.dischargedatetime, altra.admitdatetime) AS date))
                 OR (
                   m.tdate < DATEADD(day, 4, CAST(
                     COALESCE(altra.dischargedatetime, altra.admitdatetime) AS date))
                   AND contatti.n = 1 AND contatti.admissionid = CONVERT(varchar(80), altra.admissionid)
                   AND 1 = (
                     SELECT COUNT(*) FROM SoftalmoUser.consult AS c
                     WHERE c.admissionid = altra.admissionid
                   )
                 )
               )
           ) THEN 1 ELSE 0 END AS altro_sejour
    FROM SoftalmoUser.admissions AS a
    JOIN SoftalmoUser.multimedia AS m ON m.cdossierid = ?
    JOIN SoftalmoUser.MultimediaTypes AS t ON t.ctypeid = m.ctypeid
    OUTER APPLY (
      SELECT COUNT(*) AS n, MIN(CONVERT(varchar(80), c.admissionid)) AS admissionid
      FROM SoftalmoUser.consult AS c
      WHERE c.dossierid = m.cdossierid AND c.tdate >= CAST(m.tdate AS date)
        AND c.tdate < DATEADD(day, 1, CAST(m.tdate AS date))
        AND NULLIF(LTRIM(RTRIM(m.cconsultid)), '') IS NULL
    ) AS contatti
    WHERE a.accountnr = ?
      AND m.tdate >= CAST(a.admitdatetime AS date)
      AND m.tdate < DATEADD(day, 4, CAST(
          COALESCE(a.dischargedatetime, a.admitdatetime) AS date))
      AND t.cname = '50-OCT SEG POS'
      AND LOWER(REPLACE(LTRIM(RTRIM(m.fileextension)), '.', '')) = 'pdf'
      AND DATALENGTH(m.imagecontent) > 0
    ORDER BY m.tdate, m.cobjectid
  "), params = c(as.list(consult_id), list(dossiers[[1L]], iep)))

  documenti_oct$collegamento <- .hdj_classe_oct(documenti_oct)
  est_ivt <- grepl("\\bIVT\\b", paste(champs$section, champs$libelle), ignore.case = TRUE)
  ivt_form <- champs[est_ivt, , drop = FALSE]
  list(
    consultations = consultations,
    consult_id = consult_id,
    champs = champs,
    oct = subset(champs, grepl("Oogfundus", libelle, ignore.case = TRUE)),
    ivt_form = ivt_form,
    contact_consultation = champs[!est_ivt & .hdj_section_consultation(champs), , drop = FALSE],
    documenti_oct = documenti_oct
  )
}


# An explicit link takes precedence. Dossier-only PDFs need a single plausible stay.
.hdj_classe_oct <- function(pdf) {
  resultat <- rep("dopo_dimissione", nrow(pdf))
  resultat[pdf$giorno_contatto_diretto %in% 1L] <- "giorno_consultazione"
  resultat[pdf$giorno_nel_sejour %in% 1L] <- "dossier_e_date"
  resultat[pdf$altro_sejour %in% 1L & resultat != "dopo_dimissione"] <- "sejour_ambigu"
  resultat[pdf$contatto_esplicito %in% 1L] <- "altra_consultazione"
  resultat[pdf$contatto_selezionato %in% 1L] <- "consultazione"
  resultat
}

.hdj_contacts_sans_admission_attribuables <- function(jours) {
  !anyNA(jours) && (length(jours) == 1L ||
                    (length(jours) == 2L && jours[[1L]] == jours[[2L]]))
}

.hdj_section_consultation <- function(champs) {
  section <- trimws(gsub("[[:space:]]+", " ", champs$section))
  # Ces rubriques figurent dans Consultation dans Softalmo, hors de son arbre SQL.
  clinique <- grepl(paste0(
    "(^| )(R[e\u00e9]fraction( subjective| objective)?|Correction port\u00e9e|",
    "Items de recopie OD-OG|EC1VERRES)$"
  ), section, ignore.case = TRUE)
  champs$dossier_consultation %in% 1L | clinique
}

.hdj_texte_long <- function(con, consultid, itemdataid, fonte, taille) {
  stopifnot(fonte %in% c("cdata", "mdata"))
  blocs <- DBI::dbGetQuery(con, paste0("
    WITH contenu AS (
      SELECT CONVERT(varbinary(max), CAST(", fonte, " AS nvarchar(max))) AS texte
      FROM SoftalmoUser.itemdata WHERE consultid = ? AND itemdataid = ?
    ), positions AS (
      SELECT 1 AS pos
      UNION ALL SELECT pos + 240 FROM positions WHERE pos + 240 <= ?
    )
    SELECT CONVERT(varchar(480), SUBSTRING(c.texte, p.pos, 240), 2) AS fragment
    FROM contenu AS c CROSS JOIN positions AS p ORDER BY p.pos
    OPTION (MAXRECURSION 0)
  "), params = list(consultid, itemdataid, taille))
  stopifnot(!anyNA(blocs$fragment))
  hex <- paste0(blocs$fragment, collapse = "")
  stopifnot(nchar(hex) == 2 * taille, grepl("^[0-9A-Fa-f]+$", hex))
  pos <- seq.int(1L, nchar(hex), by = 2L)
  byte <- as.raw(strtoi(substring(hex, pos, pos + 1L), base = 16L))
  texte <- iconv(list(byte), from = "UTF-16LE", to = "UTF-8")
  stopifnot(!is.na(texte))
  texte
}

.softalmo_pdf_bytes <- function(x) {
  firma <- charToRaw("%PDF-")
  pdf_valido <- function(b) {
    is.raw(b) && length(b) >= length(firma) &&
      identical(b[seq_along(firma)], firma)
  }
  if (pdf_valido(x)) return(x)

  testo <- tryCatch(rawToChar(x), error = function(e) "")
  testo <- gsub("[[:space:]]", "", testo, useBytes = TRUE)
  testo <- sub("^data:application/pdf;base64,", "", testo, ignore.case = TRUE)
  if (startsWith(testo, "JVBERi0")) {
    x <- base64enc::base64decode(testo)
  } else if (grepl("^(0[xX])?255044462[dD][0-9a-fA-F]*$", testo)) {
    hex <- sub("^0[xX]", "", testo)
    if (nchar(hex) %% 2L != 0L) stop("PDF esadecimale incompleto.")
    pos <- seq.int(1L, nchar(hex), by = 2L)
    x <- as.raw(strtoi(substring(hex, pos, pos + 1L), base = 16L))
  }
  if (!pdf_valido(x)) stop("Intestazione PDF non riconosciuta.")
  x
}

.leggi_pdf_oct <- function(con, id, byte_in_sql) {
  r <- DBI::dbGetQuery(con, "
    SELECT CONVERT(varbinary(max), CONVERT(varchar(max), imagecontent)) AS payload
    FROM SoftalmoUser.multimedia
    WHERE cobjectid = ?
  ", params = list(id))
  stopifnot(nrow(r) == 1L, is.raw(r$payload[[1L]]),
            length(r$payload[[1L]]) == byte_in_sql)
  .softalmo_pdf_bytes(r$payload[[1L]])
}

salva_pdf_oct <- function(con, documenti_oct, cartella) {
  stopifnot(nrow(documenti_oct) > 0L, length(cartella) == 1L,
            !is.na(cartella), dir.exists(cartella))
  file <- file.path(cartella, sprintf("OCT_%02d.pdf", seq_len(nrow(documenti_oct))))
  if (any(file.exists(file))) stop("Uno o piu PDF di destinazione esistono gia.")

  contenuti <- lapply(seq_len(nrow(documenti_oct)), function(i) {
    .leggi_pdf_oct(con, documenti_oct$id[[i]], documenti_oct$byte_in_sql[[i]])

  })
  for (i in seq_along(file)) writeBin(contenuti[[i]], file[[i]])
  data.frame(file = file, data_softalmo = documenti_oct$data_doc)
}
