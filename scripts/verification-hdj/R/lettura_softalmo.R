ripristina_hdj_softalmo <- function(con, iep) {
  stopifnot(is.character(iep), length(iep) == 1L,
            !is.na(iep), nzchar(trimws(iep)))
  iep <- trimws(iep)

  consultations <- DBI::dbGetQuery(con, "
    SELECT c.consultid, c.dossierid, c.admissionid, c.tdate AS date_consultation,
           a.admitdatetime, a.dischargedatetime
    FROM SoftalmoUser.admissions AS a
    JOIN SoftalmoUser.consult AS c ON c.admissionid = a.admissionid
    WHERE a.accountnr = ?
  ", params = list(iep))
  if (nrow(consultations) != 1L) {
    stop(errorCondition(
      paste0("Attesa una sola consultazione; trovate: ", nrow(consultations), "."),
      class = "softalmo_consultazione_non_univoca", n_consultazioni = nrow(consultations)
    ))
  }
  consult_id <- consultations$consultid[[1L]]
  stopifnot(!is.na(consult_id), nzchar(trimws(consult_id)))

  champs <- DBI::dbGetQuery(con, "
    WITH saisie AS (
      SELECT itemdataid, itemid, tdate, validated, cdata, mdata
      FROM SoftalmoUser.itemdata
      WHERE consultid = ?
    ),
    arbre AS (
      SELECT DISTINCT i.itemid AS champ_id, i.parentid,
             CAST(i.itemname AS nvarchar(512)) AS libelle, 0 AS niveau
      FROM saisie AS s
      JOIN SoftalmoUser.items AS i ON i.itemid = s.itemid
      UNION ALL
      SELECT a.champ_id, p.parentid,
             CAST(p.itemname AS nvarchar(512)), a.niveau + 1
      FROM arbre AS a
      JOIN SoftalmoUser.items AS p ON p.itemid = a.parentid
      WHERE a.niveau < 12
    )
    SELECT s.itemdataid, s.itemid, s.tdate, s.validated, s.cdata,
           CAST(i.itemname AS nvarchar(512)) AS libelle,
           CAST(p.itemname AS nvarchar(512)) AS section,
           CASE WHEN EXISTS (
             SELECT 1 FROM arbre AS a
             WHERE a.champ_id = s.itemid AND a.libelle LIKE '%Consultation%'
           ) THEN 1 ELSE 0 END AS dossier_consultation,
           CAST(s.mdata AS nvarchar(max)) AS texte_integral
    FROM saisie AS s
    LEFT JOIN SoftalmoUser.items AS i ON i.itemid = s.itemid
    LEFT JOIN SoftalmoUser.items AS p ON p.itemid = i.parentid
    ORDER BY s.tdate, i.norder, s.itemdataid
  ", params = list(consult_id))

  documenti_oct <- DBI::dbGetQuery(con, "
    SELECT m.cobjectid AS id, m.tdate AS data_doc, t.cname AS tipo,
           m.fileextension AS estensione, DATALENGTH(m.imagecontent) AS byte_in_sql,
           CASE
             WHEN m.cconsultid = c.consultid THEN 'consultazione'
             WHEN EXISTS (
               SELECT 1 FROM SoftalmoUser.consult AS mc
               WHERE mc.consultid = m.cconsultid
                 AND mc.admissionid = a.admissionid AND mc.dossierid = c.dossierid
             ) THEN 'stessa_ammissione'
             WHEN NULLIF(LTRIM(RTRIM(m.cconsultid)), '') IS NOT NULL THEN 'altra_consultazione'
             WHEN CAST(m.tdate AS date) > CAST(
                  COALESCE(a.dischargedatetime, a.admitdatetime) AS date) THEN 'dopo_dimissione'
             ELSE 'dossier_e_date'
           END AS collegamento
    FROM SoftalmoUser.consult AS c
    JOIN SoftalmoUser.admissions AS a ON a.admissionid = c.admissionid
    JOIN SoftalmoUser.multimedia AS m ON m.cdossierid = c.dossierid
    JOIN SoftalmoUser.MultimediaTypes AS t ON t.ctypeid = m.ctypeid
    WHERE c.consultid = ? AND a.accountnr = ?
      AND m.tdate >= CAST(a.admitdatetime AS date)
      AND m.tdate < DATEADD(day, 4, CAST(
          COALESCE(a.dischargedatetime, a.admitdatetime) AS date))
      AND t.cname = '50-OCT SEG POS'
      AND LOWER(REPLACE(LTRIM(RTRIM(m.fileextension)), '.', '')) = 'pdf'
      AND DATALENGTH(m.imagecontent) > 0
    ORDER BY m.tdate, m.cobjectid
  ", params = list(consult_id, iep))

  lettres <- DBI::dbGetQuery(con, "
    SELECT cbriefid, ddate, cstddocid, cstddocname AS modello,
           cdocument AS riferimento_file, status, DATALENGTH(mattest) AS byte_mattest
    FROM SoftalmoUser.brieven
    WHERE cconsultid = ? AND COALESCE(isdeleted, 0) = 0
      AND cstddocname = 'lettre IVT' AND status = 'FINAL'
    ORDER BY ddate, cbriefid
  ", params = list(consult_id))

  ivt_form <- subset(champs,
    grepl("\\bIVT\\b", paste(section, libelle), ignore.case = TRUE))
  list(
    consultations = consultations,
    consult_id = consult_id,
    champs = champs,
    oct = subset(champs, grepl("Oogfundus", libelle, ignore.case = TRUE)),
    ivt_form = ivt_form,
    contact_consultation = subset(champs, dossier_consultation == 1L),
    documenti_oct = documenti_oct,
    lettres = lettres
  )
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
