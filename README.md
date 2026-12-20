# FIP-Analyzer

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25456824.svg)](https://doi.org/10.5281/zenodo.25456824)

Tools to read and compare FAIR Implementation Profiles (FIPs) published as
nanopublications.

**Live comparison of the FIESTA FIPs:** https://annefou.github.io/FIP-Analyzer/

## What it does

- `fip_reader.py` reads one FIP: it takes the FIP's header nanopub, fetches its
  declarations from the nanopub network, and lists the FAIR Supporting
  Resources the community declared for each FAIR principle, for data and for
  metadata. Resource names come from each resource's own nanopub, or from
  DataCite for FAIRsharing records.
- `fip_compare.py` compares two or more FIPs and writes a dashboard
  (`index.html`) plus a side-by-side table, an overlap analysis, a coverage
  matrix and a list of implications. Each principle/axis cell is sorted into one
  of four groups:
  - **Consensus**: every community shares a resource.
  - **Recommended primary standard + extensions**: some communities already
    agree; the others can extend tools to their own choice.
  - **Domain-specific**: communities chose differently, so tools should be
    pluggable.
  - **Joint decisions needed**: no community declared anything.

## The FIESTA comparison

The three `.trig` files are the header nanopubs of the FIESTA FIPs:

| FIP | Nanopub |
|---|---|
| FIESTA Astro FIP | [RA0nlMrl…](https://w3id.org/np/RA0nlMrlMJFm_NqQvPuES73-0rNa8A35VXlHWLMtWrRuY) |
| FIESTA Bio FIP | [RAiEW_g7…](https://w3id.org/np/RAiEW_g7wsXXMJINFJ3Qx7h2avPu1rx4yp1SE7Mw8jFkU) |
| FIESTA EO FIP | [RAQXwdUr…](https://w3id.org/np/RAQXwdUrfZ40k2MdeDv9fokzyh35UKuN3w17G2yO4Wm8A) |

A GitHub Actions workflow rebuilds the website from the nanopub network on every
push to `main`, so it shows the declarations as they are now. The output of each
release is committed under `results/<version>/` and archived on Zenodo: cite
that for a fixed record.

## Usage

```bash
pip install -r requirements.txt

# One FIP, fetching its declarations
python fip_reader.py RAiEW_g7wsXXMJINFJ3Qx7h2avPu1rx4yp1SE7Mw8jFkU.trig --fetch

# Compare the three FIESTA FIPs (writes fip_comparison_output/)
python fip_compare.py \
  RA0nlMrlMJFm_NqQvPuES73-0rNa8A35VXlHWLMtWrRuY.trig \
  RAiEW_g7wsXXMJINFJ3Qx7h2avPu1rx4yp1SE7Mw8jFkU.trig \
  RAQXwdUrfZ40k2MdeDv9fokzyh35UKuN3w17G2yO4Wm8A.trig
```

## Related

[fip-mcp](https://github.com/ScienceLiveHub/fip-mcp)
([doi:10.5281/zenodo.24155500](https://doi.org/10.5281/zenodo.24155500)) is an
MCP server that gives AI agents the same FIP knowledge: compare FIPs and R-FIPs,
recommend resources, and check work against a FIP. Both tools give the same
results for the FIESTA FIPs.

## Citation and funding

Cite the archived release: [doi:10.5281/zenodo.25456824](https://doi.org/10.5281/zenodo.25456824)
(concept DOI, always the latest version; v0.1.0 is
[10.5281/zenodo.25456825](https://doi.org/10.5281/zenodo.25456825)). See `CITATION.cff`. Developed in the OSCARS-FIESTA
project (EU Horizon Europe grant 101129751).

## Licence

MIT
