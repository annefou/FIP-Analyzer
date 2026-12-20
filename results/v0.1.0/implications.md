# Galaxy-tool implications

For each FAIR principle and axis, the choices by **Astro, Bio, EO** fall into one of four categories below.

## ✅ Consensus

- **R1.1 Data** (R1.1 - Clear and accessible data usage license) → shared: **CC BY 4.0**. **Astro**: CC BY 4.0 | **Bio**: CC BY 4.0, CC0 1.0 | **EO**: CC BY 4.0
- **R1.1 Metadata** (R1.1 - Clear and accessible data usage license) → shared: **CC BY 4.0**. **Astro**: CC BY 4.0 | **Bio**: CC BY 4.0, CC0 1.0 | **EO**: CC BY 4.0

## 💡 Recommended primary standard + community extensions

Galaxy tools should support the primary standard below. Communities that chose differently — or haven't chosen yet — extend the tool when they want to use it.

- **F1 Data** (F1 - Globally unique and persistent identifiers) → **Astro**: DOI | **Bio**: URI | **EO**: DOI. recommend supporting **DOI** (used by **Astro, EO**); **Bio** extend tools to support their choice.
- **F1 Metadata** (F1 - Globally unique and persistent identifiers) → **Astro**: DOI | **Bio**: URI | **EO**: DOI. recommend supporting **DOI** (used by **Astro, EO**); **Bio** extend tools to support their choice.
- **F4 Data** (F4 - Metadata registered in searchable resource) → **Astro**: Zenodo | **Bio**: Image Data Resource | **EO**: NIRD-RDA, Zenodo. recommend supporting **Zenodo** (used by **Astro, EO**); **Bio** extend tools to support their choice.
- **A1.1 Data** (A1.1 - Protocol is open, free, universally implementable) → **Astro**: HTTPS | **Bio**: HTTP | **EO**: HTTPS. recommend supporting **HTTPS** (used by **Astro, EO**); **Bio** extend tools to support their choice.
- **A1.1 Metadata** (A1.1 - Protocol is open, free, universally implementable) → **Astro**: HTTPS | **Bio**: HTTP | **EO**: HTTPS. recommend supporting **HTTPS** (used by **Astro, EO**); **Bio** extend tools to support their choice.
- **A1.2 Data** (A1.2 - Protocol allows authentication/authorization) → **Astro**: Open Data | **Bio**: — | **EO**: Open Data. recommend supporting **Open Data** (used by **Astro, EO**); **Bio** extend when interested.
- **A1.2 Metadata** (A1.2 - Protocol allows authentication/authorization) → **Astro**: Open Data | **Bio**: — | **EO**: Open Data. recommend supporting **Open Data** (used by **Astro, EO**); **Bio** extend when interested.

## ⚠️ Domain-specific — build tools pluggable

Choices look genuinely domain-specific. Build tools with a pluggable layer; each community plugs in their own choice.

- **F2 Data** (F2 - Data described with rich metadata) → **Astro**: Observation Data Model Core Components and its Implementation in the Table Access Protocol | **Bio**: — | **EO**: NetCDF CF-1.11, RO-Crate.
- **F2 Metadata** (F2 - Data described with rich metadata) → **Astro**: Observation Data Model Core Components and its Implementation in the Table Access Protocol | **Bio**: — | **EO**: NetCDF CF-1.11, RO-Crate.
- **F3 Data** (F3 - Metadata include identifier of data) → **Astro**: Flexible Image Transport System | **Bio**: — | **EO**: DOI.
- **F3 Metadata** (F3 - Metadata include identifier of data) → **Astro**: Flexible Image Transport System | **Bio**: — | **EO**: DOI.
- **F4 Metadata** (F4 - Metadata registered in searchable resource) → **Astro**: IVOA Registry of Registries | **Bio**: Image Data Resource | **EO**: Zenodo.
- **A2 Data** (A2 - Metadata accessible even when data unavailable) → **Astro**: Strasbourg Astronomy Data Centre Policy | **Bio**: — | **EO**: ZMPP.
- **A2 Metadata** (A2 - Metadata accessible even when data unavailable) → **Astro**: Strasbourg Astronomy Data Centre Policy | **Bio**: — | **EO**: ZMPP.
- **I1 Data** (I1 - Knowledge representation language used) → **Astro**: Flexible Image Transport System | **Bio**: — | **EO**: NetCDF.
- **I1 Metadata** (I1 - Knowledge representation language used) → **Astro**: eXtensible Markup Language (XML), RDF | **Bio**: JSON | **EO**: JSON-LD.
- **I2 Data** (I2 - FAIR vocabularies used) → **Astro**: IVOA Vocabulary: Unified Astronomy Thesaurus | **Bio**: — | **EO**: NetCDF CF-1.11.
- **I2 Metadata** (I2 - FAIR vocabularies used) → **Astro**: IVOA Vocabulary: Unified Astronomy Thesaurus | **Bio**: National Center for Biotechnology Information Taxonomy | **EO**: RO-Crate.
- **I3 Data** (I3 - Qualified references to other data) → **Astro**: MMODA Astrophysical Workflow Ontology, Ontology of Astronomical Object Types | **Bio**: — | **EO**: DataCite Metadata Scheme.
- **I3 Metadata** (I3 - Qualified references to other data) → **Astro**: MMODA Astrophysical Workflow Ontology, Ontology of Astronomical Object Types | **Bio**: Biological Imaging methods Ontology, Cellular Microscopy Phenotype Ontology, Experimental Factor Ontology, SNOMED CT ontology | **EO**: RO-Crate.
- **R1.2 Data** (R1.2 - Detailed provenance) → **Astro**: PROV-O | **Bio**: — | **EO**: NetCDF CF-1.11.
- **R1.2 Metadata** (R1.2 - Detailed provenance) → **Astro**: PROV-O | **Bio**: — | **EO**: RO-Crate.

## ❓ Joint decisions needed

- **A1 Data** — A1 - Retrievable by identifier using standard protocol
- **A1 Metadata** — A1 - Retrievable by identifier using standard protocol
- **R1 Data** — R1 - Richly described with accurate attributes
- **R1 Metadata** — R1 - Richly described with accurate attributes
- **R1.3 Data** — R1.3 - Meet domain-relevant community standards
- **R1.3 Metadata** — R1.3 - Meet domain-relevant community standards
