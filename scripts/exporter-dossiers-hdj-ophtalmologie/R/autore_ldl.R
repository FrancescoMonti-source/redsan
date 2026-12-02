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

.cache_auteur_hdj <- function(con) {
  schema <- NULL
  vus <- new.env(parent = emptyenv())
  function(cle) {
    cle <- trimws(cle)
    if (is.na(cle) || !nzchar(cle)) return(NA_character_)
    if (exists(cle, vus, inherits = FALSE)) return(get(cle, vus, inherits = FALSE))
    if (is.null(schema)) schema <<- .schema_user_auteur(con)
    t <- .leggi_campi_user_auteur(con, cle, schema, c("firstnamealpha", "lastnamealpha"))
    nom <- NA_character_
    if (nrow(t) == 1L) {
      p <- trimws(c(t$lastnamealpha[[1L]], t$firstnamealpha[[1L]]))
      if (!anyNA(p) && all(nzchar(p))) nom <- paste(p, collapse = " ")
    }
    assign(cle, nom, envir = vus)
    nom
  }
}
