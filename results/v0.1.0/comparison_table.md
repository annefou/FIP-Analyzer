# FIP Side-by-Side Comparison

Comparing 3 FAIR Implementation Profiles:

- **Astro** — FIESTA Astro FIP — created 2025-10-29T20:50:19+00:00
- **Bio** — FIESTA Bio FIP — created 2025-08-29T14:58:19+00:00
- **EO** — FIESTA EO FIP — created 2026-01-26T10:58:40+00:00


## F1 - Globally unique and persistent identifiers

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| F1 | Data | • DOI | • URI | • DOI |
| F1 | Metadata | • DOI | • URI | • DOI |

## F2 - Data described with rich metadata

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| F2 | Data | • Observation Data Model Core Components and its Implementation in the Table Access Protocol | — | • NetCDF CF-1.11<br>• RO-Crate |
| F2 | Metadata | • Observation Data Model Core Components and its Implementation in the Table Access Protocol | — | • NetCDF CF-1.11<br>• RO-Crate |

## F3 - Metadata include identifier of data

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| F3 | Data | • Flexible Image Transport System | — | • DOI |
| F3 | Metadata | • Flexible Image Transport System | — | • DOI |

## F4 - Metadata registered in searchable resource

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| F4 | Data | • Zenodo | • Image Data Resource | • NIRD-RDA<br>• Zenodo |
| F4 | Metadata | • IVOA Registry of Registries | • Image Data Resource | • Zenodo |

## A1 - Retrievable by identifier using standard protocol

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|

## A1.1 - Protocol is open, free, universally implementable

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| A1.1 | Data | • HTTPS | • HTTP | • HTTPS |
| A1.1 | Metadata | • HTTPS | • HTTP | • HTTPS |

## A1.2 - Protocol allows authentication/authorization

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| A1.2 | Data | • Open Data | — | • Open Data |
| A1.2 | Metadata | • Open Data | — | • Open Data |

## A2 - Metadata accessible even when data unavailable

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| A2 | Data | • Strasbourg Astronomy Data Centre Policy | — | • ZMPP |
| A2 | Metadata | • Strasbourg Astronomy Data Centre Policy | — | • ZMPP |

## I1 - Knowledge representation language used

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| I1 | Data | • Flexible Image Transport System | — | • NetCDF |
| I1 | Metadata | • eXtensible Markup Language (XML)<br>• RDF | • JSON | • JSON-LD |

## I2 - FAIR vocabularies used

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| I2 | Data | • IVOA Vocabulary: Unified Astronomy Thesaurus | — | • NetCDF CF-1.11 |
| I2 | Metadata | • IVOA Vocabulary: Unified Astronomy Thesaurus | • National Center for Biotechnology Information Taxonomy | • RO-Crate |

## I3 - Qualified references to other data

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| I3 | Data | • MMODA Astrophysical Workflow Ontology<br>• Ontology of Astronomical Object Types | — | • DataCite Metadata Scheme |
| I3 | Metadata | • MMODA Astrophysical Workflow Ontology<br>• Ontology of Astronomical Object Types | • Biological Imaging methods Ontology<br>• Cellular Microscopy Phenotype Ontology<br>• Experimental Factor Ontology<br>• SNOMED CT ontology | • RO-Crate |

## R1 - Richly described with accurate attributes

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|

## R1.1 - Clear and accessible data usage license

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| R1.1 | Data | • CC BY 4.0 | • CC BY 4.0<br>• CC0 1.0 | • CC BY 4.0 |
| R1.1 | Metadata | • CC BY 4.0 | • CC BY 4.0<br>• CC0 1.0 | • CC BY 4.0 |

## R1.2 - Detailed provenance

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
| R1.2 | Data | • PROV-O | — | • NetCDF CF-1.11 |
| R1.2 | Metadata | • PROV-O | — | • RO-Crate |

## R1.3 - Meet domain-relevant community standards

| Principle | Axis | Astro | Bio | EO |
|---|---|---|---|---|
