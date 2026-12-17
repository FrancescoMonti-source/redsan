# ICCA source access and database map

This note records what has been verified empirically about the ICCA reporting database used by `redsan`. It distinguishes database facts from interpretations inferred from observed data.

## Access path

`redsan` accesses ICCA through DBI and ODBC. It selects the first registered
driver in the following order.

1. `FreeTDS`
2. `ODBC Driver 18 for SQL Server`
3. `ODBC Driver 17 for SQL Server`
4. `SQL Server Native Client 11.0`
5. `SQL Server`

To select a registered driver explicitly, call
`db_connect("icca", instance = "ped", driver = "SQL Server")` and pass the
connection to the ICCA functions. Driver 18 encrypts connections and validates
the server certificate by default. See the [Microsoft driver documentation](https://learn.microsoft.com/en-us/sql/connect/odbc/major-version-differences).

The high-level pseudonymized path starts from an EDSaN EVTID:

```text
EVTID
  -> EDSaN CT
  -> IEP (transient)
  -> CISReportingDB.dbo.D_Encounter.encounterNumber
  -> ICCA internal keys
  -> target ICCA object
  -> EVTID reattached to the result
```

The real IEP is used as a transient lookup key. Use `icca_query()` for
read-only SQL and `icca_get()` for retrieval by EVTID.

## Database, schemas, tables, and views

`CISReportingDB` is the SQL Server database. A schema is a namespace inside the database, analogous to `package::function` namespaces in R: two objects can have the same object name if they live in different schemas.

The catalog examined contained 542 user tables/views:

```text
schema   tables   views
CUS          10       0
dbo         299      88
DAR           0     145
-----------------------
total       309     233
```

These counts are an empirical snapshot. `icca_catalog()` reads live SQL Server metadata and is the runtime source of truth.

`dbo` therefore contains the physical relational model plus some views. `DAR` contains reporting views. `CUS` contains additional tables; its precise semantic role has not been established from official documentation.

A view is best understood here as a saved SQL transformation, analogous to a saved R pipeline. It does not normally represent another independent copy of the same data.

## The Pt -> Patient reporting pattern

For several important clinical domains the following pattern was verified from the SQL view definitions:

```text
dbo.PtAssessment
      -> DAR.PtAssessment
      -> DAR.PatientAssessment

dbo.PtMedication
      -> DAR.PtMedication
      -> DAR.PatientMedication

dbo.PtLabResult
      -> DAR.PtLabResult
      -> DAR.PatientLabResult

dbo.PtVentilation
      -> DAR.PtVentilation
      -> DAR.PatientVentilation
```

The `DAR.Pt*` views enrich the underlying `dbo.Pt*` rows with ICCA dictionaries and labels. For example, numeric intervention/attribute identifiers become readable labels.

The `DAR.Patient*` views then start from the corresponding `DAR.Pt*` view and add encounter/patient and care-context information such as unit, bed, care provider, census period, and document context. They use a mixture of inner and left joins.

For the validated encounter (`encounterId = 3`):

```text
PtAssessment       5423 rows
PatientAssessment  5423 rows
PtMedication       3360 rows
PatientMedication  3360 rows
```

Direct checks found zero `PtAssessment` rows and zero `PtMedication` rows missing from the corresponding `Patient*` views for this encounter. This demonstrates lossless enrichment for this tested encounter, not a formal global guarantee.

## Assessment and medication row structure

`PtAssessment` and `PtMedication` are long-form structures. A database row is not necessarily one complete clinical observation or one medication administration.

For the validated encounter, `cisPtInterventionId` behaved consistently as an intervention-instance grouping key:

```text
one cisPtInterventionId
  -> one interventionId
  -> one chartTime
  -> one or more attribute/value rows
```

Observed examples included a single SpO2 instance represented by one row, a contact-person intervention represented by four attribute rows, and medication interventions represented by many attribute rows (dose, route, formulation, material, etc.).

Across the full validated encounter:

```text
PtAssessment: 5423 rows -> 3084 distinct cisPtInterventionId
PtMedication: 3360 rows -> 232 distinct cisPtInterventionId
```

No rows lacked `cisPtInterventionId`, and no tested `cisPtInterventionId` mapped to more than one `interventionId` or more than one `chartTime` in either domain.

This is strong empirical evidence for grouping semantics, but it is not presented as vendor-documented meaning.

## Relations available from SQL Server metadata

Two complementary relation systems were extracted from SQL Server itself.

### Foreign keys

Foreign keys describe declared table-to-table column relations in the physical model. The extracted metadata contained 603 foreign-key column rows (602 constraints; one constraint spans two columns). They were all between `dbo` objects.

`dbo.PtAssessment`, for example, has declared links to objects such as:

```text
encounterId     -> dbo.D_Encounter.encounterId
interventionId  -> dbo.D_Intervention.interventionId
attributeId     -> dbo.D_Attribute.attributeId
clinicalUnitId  -> dbo.D_ClinicalUnit.clinicalUnitId
careProviderId  -> dbo.D_CareProvider.careProviderId
bedId           -> dbo.D_Bed.bedId
materialId      -> dbo.D_Material.materialId
siteId          -> dbo.D_Site.siteId
systemId        -> dbo.D_System.systemId
```

The same broad pattern occurs across many clinical tables.

### View dependencies

SQL expression dependencies describe which objects are used to build views. The extracted metadata contained 904 dependency rows and covered all 145 `DAR` views.

For example:

```text
DAR.PatientAssessment
  -> DAR.PtAssessment
  -> DAR.AllEncounter
  -> DAR.PtCensus
  -> DAR.CareProvider
  -> DAR.Material
  -> dbo.D_Bed
  -> dbo.D_ClinicalUnit
  -> dbo.D_Day
  -> dbo.D_Document
  ...
```

and `DAR.PtAssessment` depends on `dbo.PtAssessment` plus dictionary/descriptor objects.

A view dependency tells us which objects are used, but not necessarily the exact join columns. Exact join predicates remain available from the view definition when needed.

### Reading relations in either direction

Each row reads left to right. The object in `from_*` references the object in
`to_*`. Look at `from_type` and `to_type` to distinguish a table from a view,
especially when the objects share a name.

```r
# Which objects does the view use?
icca_relations("DAR.PtAssessment", direction = "depends_on")

# Which objects reference the underlying table?
icca_relations("dbo.PtAssessment", direction = "used_by")
```

Both results include the same row, with the view `DAR.PtAssessment` on the
left and the table `dbo.PtAssessment` on the right. The same convention applies
to foreign keys. The table holding the foreign key is on the left.
`"out"` and `"in"` are aliases for `"depends_on"` and `"used_by"` respectively.

## ICCA is a graph, not a fixed source list

The reporting database contains hundreds of related objects. Only a subset contains `encounterId` directly. This does **not** imply that other clinical objects are unrelated to an encounter: they may be linked through `patientId`, `episodeId`, `systemId`, order/intervention/document identifiers, or longer relation paths.

This describes the structure of the database, not necessarily what `icca_get()` can already traverse automatically. At present, `icca_get()` automatically uses `encounterId` when it is available. Objects exposing only `patientId` or `episodeId` can also be queried by choosing that linkage explicitly. `systemId` and arbitrary multi-step relation paths are not currently used as automatic anchors.

Accordingly, `redsan` should not treat `assessment`, `medication`, and `encounter` as a closed whitelist.

The main interfaces are:

```r
icca_catalog()
icca_describe("DAR.PatientVentilation")
icca_relations("DAR.PatientVentilation")
icca_query(...)
icca_get(evtids, source = "DAR.PatientVentilation")
```

`icca_query()` provides unrestricted read-only access to any readable object. `icca_get()` resolves EVTIDs to ICCA anchor keys and directly retrieves objects exposing a supported linkage. Objects requiring indirect traversal remain accessible through `icca_query()` while their relation paths are investigated.

The short aliases `assessment` and `medication` are conveniences only; they are not a whitelist.

## Exploring ICCA with `icca_catalog()`

`icca_catalog()` is the main orientation tool when the appropriate source is not already known. By default it returns one row per database object and stores that object's column names in a list-column:

```r
catalog <- icca_catalog()
catalog
catalog$columns[[1]]
```

Three column representations are available:

```r
icca_catalog(columns = "nested_names")  # default: one row per object + list-column of names
icca_catalog(columns = "none")          # compact object-level catalog
icca_catalog(columns = "long")          # one row per column + SQL type metadata
```

The long representation includes column-level metadata such as `ordinal_position`, `column_name`, `data_type`, `max_length`, `precision`, `scale`, and `is_nullable`, while retaining object-level information such as schema, object type, number of columns, and direct linkage flags.

`search` is case-insensitive and searches both `schema.object` names and column names. A column match selects the whole object; with `columns = "long"`, all columns of each matching object are returned.

Examples:

```r
# Find objects related to ventilation by object or column name
icca_catalog("vent")

# Find every object containing cisPtInterventionId
icca_catalog("cisPtInterventionId")

# Inspect the full column metadata for the matching objects
icca_catalog("cisPtInterventionId", columns = "long")

# Restrict exploration to DAR views
icca_catalog(schema = "DAR", type = "view")
```

## Exploring an unfamiliar ICCA source

A typical workflow is:

```r
# 1. Search the live catalog
icca_catalog("vent")

# 2. Inspect column structure in detail
icca_catalog("vent", columns = "long")

# 3. Describe one candidate object
icca_describe("DAR.PatientVentilation")

# 4. Inspect declared foreign-key and view-dependency edges
icca_relations("DAR.PatientVentilation")

# 5. Retrieve it for one or more EVTIDs when a supported direct link exists
icca_get("357015848", source = "DAR.PatientVentilation")
```

For a source with no `encounterId`, an explicit broader anchor may be used when appropriate:

```r
icca_get(evtids, source = "schema.object", link = "patientId")
icca_get(evtids, source = "schema.object", link = "episodeId")
```

These linkages have broader semantics than encounter-level linkage and can include data outside the requested stay. They therefore require an explicit choice rather than being guessed automatically.

If the source cannot be linked directly through `encounterId`, `patientId`, or `episodeId`, use `icca_relations()` to inspect the graph and `icca_query()` for manual SQL access. Automatic arbitrary graph traversal is not yet implemented.

## What remains unknown

The structural map is now substantially understood, but several semantic questions remain intentionally open:

- the official business meaning of many individual ICCA objects;
- the precise vendor-defined semantics of internal identifiers such as `ongoingId`, `descriptorId`, `valueInstanceId`, and some order/intervention identifiers;
- whether the observed lossless `Pt* -> Patient*` enrichment holds globally or only for the encounters tested;
- how best to choose or traverse indirect relation paths when an object does not expose a direct `D_Encounter` anchor;
- the intended semantic role of the `CUS` schema;
- which of multiple overlapping reporting views is preferable for a given clinical analysis.

No useful object descriptions were found in SQL Server extended properties, so semantic understanding must come from view definitions, relations, observed values, and external/vendor documentation when available.
