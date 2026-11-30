.chiavi_autore_pilota <- function(con, iep) {
  pilot <- DBI::dbGetQuery(con, "
    SELECT DISTINCT v.caso, b.cbriefid, b.cuserid, b.status
    FROM (VALUES (1, CAST(? AS varchar(80))), (2, CAST(? AS varchar(80))),
                 (3, CAST(? AS varchar(80))), (4, CAST(? AS varchar(80))),
                 (5, CAST(? AS varchar(80)))) AS v(caso, iep)
    JOIN SoftalmoUser.admissions AS a ON a.accountnr = v.iep
    JOIN SoftalmoUser.consult AS c ON c.admissionid = a.admissionid
    JOIN SoftalmoUser.brieven AS b ON b.cconsultid = c.consultid
    WHERE COALESCE(b.isdeleted, 0) = 0 AND b.cstddocname = 'lettre IVT'
  ", params = as.list(iep))
  scegli <- function(x) {
    stato <- toupper(trimws(x$status))
    final <- which(stato %in% "FINAL")
    if (length(final) == 1L) x$cuserid[[final[[1L]]]] else
      if (nrow(x) == 1L && identical(stato, "DRAFT")) x$cuserid[[1L]] else NA_character_
  }
  vapply(split(pilot, pilot$caso), scegli, character(1))
}

.schema_user_auteur <- function(con) {
  DBI::dbGetQuery(con, "
    SELECT COLUMN_NAME AS colonne, DATA_TYPE AS tipo,
           CHARACTER_MAXIMUM_LENGTH AS lunghezza
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = 'SoftalmoUser' AND TABLE_NAME = 'user_'
    ORDER BY ORDINAL_POSITION
  ")
}

.leggi_campi_user_auteur <- function(con, autori, colonnes, nomi) {
  chiave <- colonnes[tolower(colonnes$colonne) == "cuserid", , drop = FALSE]
  if (nrow(chiave) != 1L) stop("Colonna user_.cuserid non identificata.")
  testo <- c("char", "varchar", "nchar", "nvarchar")
  autori <- trimws(autori)
  autori <- unique(autori[!is.na(autori) & nzchar(autori)])
  guid <- sub("^\\{", "", sub("\\}$", "", autori))
  guid_validi <- grepl("^[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}$", guid)
  if (chiave$tipo == "uniqueidentifier") {
    param <- unique(tolower(guid[guid_validi]))
    tipo <- "uniqueidentifier"
  } else if (chiave$tipo %in% testo && isTRUE(chiave$lunghezza > 0L)) {
    g <- unique(c(tolower(guid[guid_validi]), toupper(guid[guid_validi])))
    param <- unique(c(autori, g, paste0("{", g, "}")[seq_along(g)]))
    param <- param[nchar(param) <= chiave$lunghezza]
    tipo <- sprintf("%s(%d)", chiave$tipo, chiave$lunghezza)
  } else {
    stop("Tipo della chiave utente non supportato.")
  }

  if (!length(param) || !length(nomi)) return(data.frame())
  if (!all(nomi %in% colonnes$colonne)) stop("Colonna utente non identificata.")
  quote <- as.character(DBI::dbQuoteIdentifier(con, nomi))
  espressioni <- sprintf("CAST(u.%s AS nvarchar(256)) AS %s", quote, quote)
  params <- paste(rep(sprintf("CAST(? AS %s)", tipo), length(param)), collapse = ", ")
  DBI::dbGetQuery(con, paste0(
    "SELECT ", paste(espressioni, collapse = ", "),
    " FROM SoftalmoUser.user_ AS u WHERE u.cuserid IN (", params, ")"
  ), params = as.list(param))
}

autori_ldl_pilota <- function(con, iep_coorte) {
  iep <- .primi_iep_hdj(iep_coorte)
  chiavi <- unname(.chiavi_autore_pilota(con, iep)[as.character(seq_along(iep))])
  colonnes <- .schema_user_auteur(con)
  affichage <- function(chiave) {
    if (is.na(chiave) || !nzchar(trimws(chiave))) return(NA_character_)
    utente <- .leggi_campi_user_auteur(con, chiave, colonnes,
                                      c("firstnamealpha", "lastnamealpha"))
    if (nrow(utente) != 1L) return(NA_character_)
    nome <- trimws(c(utente$lastnamealpha[[1L]], utente$firstnamealpha[[1L]]))
    if (anyNA(nome) || any(!nzchar(nome))) return(NA_character_)
    paste(nome, collapse = " ")
  }
  distinti <- unique(chiavi)
  nomi <- vapply(distinti, affichage, character(1), USE.NAMES = FALSE)
  data.frame(IEP = iep, auteur_ldl = nomi[match(chiavi, distinti)])
}
