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
