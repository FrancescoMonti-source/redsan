# Vérification des HDJ d’ophtalmologie

Routine interne du DIM pour préparer les dossiers de contrôle à partir de Softalmo. Le code est versionné ici. Les fichiers de cohorte, les exports et les identifiants de connexion restent en dehors du dépôt.

## Lancer depuis RStudio

1. Ouvrir `scripts/exporter-dossiers-hdj-ophtalmologie/exporter-dossiers-hdj-ophtalmologie.R` dans RStudio et cliquer sur **Source**.
2. Choisir **Pilote**, **Nouvelle extraction complète** ou **Reprendre une extraction complète**.
3. Sélectionner le classeur Excel de cohorte, puis le dossier de destination.

Le classeur doit avoir les colonnes `IEP` et `DATE.FIN.RUM` sur sa première
feuille. Conserver les IEP au format texte dans Excel s’ils contiennent des
zéros initiaux. Le script lit les dates, ouvre la connexion Softalmo et la
ferme à la fin de l’export, même en cas d’erreur.

- **Pilote** traite les cinq premiers IEP distincts.
- **Nouvelle extraction complète** traite toute la cohorte. Comme pour le pilote, choisir un dossier parent hors du dépôt. Le script y crée un dossier horodaté.
- **Reprendre une extraction complète** utilise le classeur de la session précédente et le sous-dossier horodaté de cette extraction. Fermer `Suivi_HDJ.xlsx` dans Excel avant de relancer. La routine reprend les dossiers complets, réessaie les dossiers absents et signale les dossiers existants incomplets. Si une fiche `HDJ_revisionato.xlsx` existe, elle sert à la reprise et au suivi.

Le chemin de `Suivi_HDJ.xlsx` s’affiche dans la console à la fin de l’export.

### Prérequis

Utiliser une version de `redsan` qui prend en charge `db_connect("softalmo")`,
un keystore D2IM configuré et les paquets `DBI`, `odbc`, `base64enc`, `xml2`,
`openxlsx` et `zip`. Le script peut être ouvert sans changer le répertoire
courant de R.

Pour un appel depuis un autre script, charger `R/charger_hdj.R` avec
`source()` et utiliser `esporta_hdj_pilota()` ou `esporta_hdj_coorte()` avec
une connexion Softalmo ouverte, un vecteur d’IEP, une table de référence
(`IEP`, `data_sejour`) et le dossier de destination. L’appelant ferme la
connexion avec `DBI::dbDisconnect()`.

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

Depuis le dossier `scripts/exporter-dossiers-hdj-ophtalmologie`, exécuter `Rscript tests/exemple_synthetique.R`. L’exemple utilise des IEP fictifs et une connexion simulée. Il crée ses fichiers dans le dossier temporaire de R et vérifie l’export, la reprise et le suivi.
