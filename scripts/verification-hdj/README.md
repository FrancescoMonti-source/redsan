# Vérification des HDJ d’ophtalmologie

Routine interne du DIM pour préparer les dossiers de contrôle à partir de Softalmo. Le code est versionné ici. Les fichiers de cohorte, les exports et les identifiants de connexion restent en dehors du dépôt.

## Préparer la cohorte

Ouvrir une session RStudio qui a accès au keystore D2IM. Utiliser une version de `redsan` qui prend en charge `db_connect("softalmo")`. L’exemple ci-dessous suppose que le répertoire courant de R est la racine du dépôt redsan. Les autres paquets requis sont `DBI`, `odbc`, `base64enc`, `xml2`, `openxlsx` et `zip`.

```r
source("scripts/verification-hdj/esporta_hdj_pilota.R", encoding = "UTF-8")

cohorte <- openxlsx::read.xlsx("chemin/vers/cohorte.xlsx", detectDates = TRUE)
date_sejour <- cohorte[["DATE.FIN.RUM"]]
if (is.numeric(date_sejour) && !inherits(date_sejour, "Date")) {
  origine <- openxlsx::getDateOrigin("chemin/vers/cohorte.xlsx")
  date_sejour <- openxlsx::convertToDate(date_sejour, origin = origine)
}
riferimento <- data.frame(IEP = trimws(as.character(cohorte$IEP)),
                          data_sejour = date_sejour)
iep_coorte <- riferimento$IEP
```

Conserver la colonne `IEP` au format texte dans Excel si elle contient des zéros initiaux. Choisir une destination de travail autorisée en dehors du dépôt.

## Lancer l’export

Après avoir ouvert la connexion ci-dessous, lancer le pilote ou la cohorte.

```r
con <- redsan::db_connect("softalmo")

# Pilote sur les cinq premiers IEP distincts, dans un dossier vide
pilote <- esporta_hdj_pilota(con, iep_coorte, riferimento, "chemin/vers/pilote_hdj")

# Cohorte complète, dans un dossier distinct du pilote
esito <- esporta_hdj_coorte(con, iep_coorte, riferimento, "chemin/vers/cohorte_hdj")
print(esito)

DBI::dbDisconnect(con)
```

Après une interruption, relancer `esporta_hdj_coorte()` avec les mêmes IEP, les mêmes dates de référence et la même destination. La routine reprend les dossiers complets et réessaie les dossiers absents. Tout dossier déjà présent mais incomplet est signalé pour vérification et conservé tel quel. Fermer `Suivi_HDJ.xlsx` dans Excel avant de relancer. Utiliser une destination vide pour une nouvelle extraction avec des règles mises à jour. Pour un dossier existant avec `HDJ_revisionato.xlsx`, la reprise contrôle cette version et le suivi lit la même fiche.

## Lire les résultats

- `Suivi_HDJ.xlsx` contient une ligne par IEP et signale les dossiers ou éléments à vérifier.
- Chaque dossier par IEP contient `HDJ.xlsx` avec la Synthèse, les champs IVT et les données de Consultation. Quand ils sont disponibles, les PDF OCT et la lettre IVT Word sont enregistrés à côté.
- La date de séjour est celle du fichier de cohorte (`DATE.FIN.RUM`), comparée à la date lue dans la lettre. L’horodatage IVT indique la saisie du champ dans Softalmo.
- L’auteur vient du compte Softalmo. Le titre dans la signature vient du texte de la lettre. Le suivi conserve le statut de la lettre, y compris `DRAFT`.

Pour réextraire un sous-ensemble déjà exporté avec de nouvelles règles, appeler
`esporta_hdj_coorte()` avec ses IEP, les dates de référence et une nouvelle
destination vide. Comparer les résultats avant de remplacer les dossiers existants.

### Rattachement des données Softalmo

- Un contact directement lié à la venue est conservé même si son jour diffère de
  la date administrative. En présence de plusieurs contacts directs, seuls ceux
  des dates du séjour sont lus. Sans contact direct, les contacts dépourvus de
  rattachement sont recherchés par dossier et dates du séjour. Un contact unique
  ou deux contacts du même jour peuvent être retenus ensemble.
- Un PDF OCT lié uniquement au dossier et daté après la sortie peut être retenu
  le jour d’un contact direct sélectionné, dans la fenêtre de recherche et si
  le dossier n’a qu’un contact ce jour-là. Un OCT lié uniquement au dossier
  reste `À vérifier` si un autre séjour peut le revendiquer. Le lien explicite
  à un contact retenu reste prioritaire.
- Les onglets de champs affichent le libellé original Softalmo à côté du libellé
  français et donnent la section, le côté lorsqu’il est identifiable et le contact d’origine.
- Si plusieurs lettres FINAL sont liées aux contacts retenus, chacune est
  documentée dans l’onglet Lettres et exportée si son DOCX peut être récupéré.
  Le suivi affiche `LDL = Oui` dès qu’un DOCX est récupéré, avec le nombre
  de DOCX récupérés dans `Détail LDL` en cas de récupération incomplète.
  La date de LDL du séjour est
  renseignée si toutes les lettres donnent la même date lisible dans leur corps.
  Si leurs dates sont toutes lisibles et diffèrent, celle du séjour est retenue
  si elle figure dans une seule finale. La divergence figure dans `Détail LDL`
  de la fiche et du suivi, même lorsque la date LDL reste vide.

## Vérifier le code sans connexion

Depuis le dossier `scripts/verification-hdj`, exécuter `Rscript tests/exemple_synthetique.R`. L’exemple utilise des IEP fictifs et une connexion simulée. Il crée ses fichiers dans le dossier temporaire de R et vérifie l’export, la reprise et le suivi.
