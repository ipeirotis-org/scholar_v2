# Honor rolls: getting society fellows into the dataset

Fellows of the learned societies are the people a committee most wants to compare against. Two routes bring
them into `gs_data` (Google Scholar profiles), both without asking anyone to search for them first:

1. **Wikidata honors** (`gs_crawler/honors.py`): for academies, the large science societies and the major
   prizes, Wikidata records both the honor and the person's Google Scholar ID. The refresh scheduler crawls
   those people before the other unprofiled Wikidata authors. Nothing to do by hand.
2. **Society rolls** (this directory): the business-school societies are almost absent from Wikidata (no
   INFORMS, Academy of Management, AIS, AFA or POMS honor has even 5 holders with a Scholar ID there), so
   their lists are read from the societies' own pages and matched to Scholar IDs by name.

## Steps for a society roll

| Step | Script | Output |
|------|--------|--------|
| 1. Read the roll | `fetch_informs.py` (one script per society where the page needs one) | `data/<roll>.csv`: `name, year, deceased, affiliation, source_url` |
| 2. Match names to Scholar IDs we already know | `match_roll.py data/<roll>.csv --honor <slug> --keywords "..."` | `data/<roll>_resolved.csv` (high-confidence IDs filled in), `data/<roll>_candidates.csv` (everything, for review; not committed) |
| 3. Review by hand (optional) | edit `_resolved.csv`: set `scholar_id`, `match_source`, `review` = `hand`, `note` | rows marked `hand` survive a re-run of step 2 |
| 4. Load and queue | `queue_roll.py data/<roll>_resolved.csv` (dry run), then `--apply` | `gs_data.honor_rolls`; unprofiled people into `gs_data.refresh_queue` |

The scripts call `bq`, so activate the service account first (CLAUDE.md, "How to Authenticate").

**Matching.** Candidates come from three pools: profiled authors, people with a Scholar ID on Wikidata, and
unprofiled co-authors listed on profiled authors' pages. A name alone is wrong about one time in ten (24 of
the 241 INFORMS Fellows with a candidate pointed at a namesake: a pediatrician, a physicist, a philosopher),
so `match_roll.py` accepts a match only when it is the single candidate and something else agrees: the
institution on the roll, a field keyword, a shared middle initial, or a rare surname. Everything else is left
for review. On the hand-reviewed INFORMS roll the automatic tier picked the same person in 145 of 146 cases
(the other is a biomedical engineer with the same name) and left 95 names for review, 74 of which the
hand review matched.

**Queue.** `queue_roll.py` queues people with a Scholar ID who are not marked deceased (by the society or by
Wikidata), have no profile yet, were not retired, and are not already waiting. The daily refresh run takes
queued authors first with its whole budget (`MAX_SEARCHES_PER_RUN`, about 3 searches per new profile): at
two runs a day of 480 searches, 650 queued people hold regular refreshes back for about two days.

**Names without a Scholar ID** stay in `gs_data.honor_rolls` with `scholar_id` NULL. Finding them takes a
Google Scholar search through SerpApi, one paid search per name (`author_search/gs_search_client.py`), and a
check that the profile found is the right person. Not built yet.

## Rolls loaded (2027-01-02)

Read from the societies' pages on 2027-01-02: 17 rolls, 3,421 entries, 3,125 different names. Of the living,
369 people already had a profile, 658 are queued and 1,603 names have no Scholar ID yet. "Queued" counts
living people with a Scholar ID and no profile who are in the crawl queue, whichever roll put them there.

| Roll (`honor`) | Source | On roll | Deceased | Living, profiled | Queued | Living, no Scholar ID yet |
|---|---|---|---|---|---|---|
| `econometric_society_fellow` | econometricsociety.org, current + in memoriam | 1,280 | 373 | 219 | 275 | 409 |
| `informs_fellow` | informs.org, alphabetical list + class pages 2025, 2026 | 469 | 70 | 59 | 153 | 187 |
| `aom_fellow` | aom.org, active Fellows as of 2025-08-13 + the 2024-2026 induction posts | 232 | not listed | 29 | 70 | 133 |
| `aib_fellow` | aib.world, fellows + deceased fellows; years from AIB's history PDF and cohort posts | 210 | 67 | 6 | 19 | 118 |
| `aea_distinguished_fellow` | aeaweb.org | 206 | 1 | 31 | 22 | 138 |
| `ais_fellow` | aisnet.org | 174 | not marked | 8 | 51 | 115 |
| `accounting_hall_of_fame_member` | aaahq.org | 128 | not marked | 4 | 1 | 123 |
| `dsi_fellow` | decisionsciences.org | 125 | not marked | 1 | 8 | 116 |
| `aaa_outstanding_educator` | aaahq.org | 94 | 1 | 3 | 3 | 87 |
| `ama_fellow` | ama.org | 83 | 2 | 6 | 25 | 50 |
| `afa_fellow` | afajof.org | 78 | 18 | 21 | 10 | 29 |
| `fma_fellow` | Financial Management Association fellow program | 72 | 14 | 15 | 19 | 24 |
| `ais_leo_award` | aisnet.org | 69 | not marked | 4 | 17 | 48 |
| `msom_distinguished_fellow` | informs.org and the MSOM society page | 56 | 0 | 15 | 12 | 29 |
| `poms_fellow` | poms.org + the society's fellows PDF | 54 | 1 | 6 | 13 | 34 |
| `acr_fellow` | ACR's public "Fellow Award Process & Info" document (January 2025) | 48 | 0 | 7 | 10 | 31 |
| `isms_fellow` | INFORMS Society for Marketing Science pages | 43 | 0 | 4 | 12 | 26 |

Notes on the sources:

- INFORMS was matched automatically and then reviewed by hand; the other rolls carry the automatic
  high-confidence matches (`review` = `auto`), less two namesakes caught on a read-through (a psychologist
  for the Academy of Management's Nancy Adler, a researcher whose first paper is from 1990 for a 1981
  Decision Sciences fellow). Expect about one wrong person in a hundred `auto` rows. One check once the queue is crawled: a
  profile whose first paper is later than the year of the honor is a namesake (none among the profiled
  matches today).
- Rolls that do not mark deceased members (AEA from 1965, Accounting Hall of Fame from 1950, AIS, Decision
  Sciences from 1977) rely on Wikidata's death dates to keep the dead out of the queue. The Accounting Hall
  of Fame also prints full legal names ("Robert Samuel Kaplan"), which is why so few matched.
- Academy of Management: the society publishes only its active Fellows, without middle initials, years or
  institutions; deceased and inactive Fellows are missing.
- Strategic Management Society: not loaded. Its site refused automated requests for the fellows pages.
- The Society for Financial Studies has no fellows programme.
- FMA: the page lists an entry "Joe Henrich" that may not be a finance fellow; it has no Scholar ID here.
- MSOM: informs.org prints "Warren J. Hahn" under 2005 where the society's own page has Warren Hausman; the
  society's page was followed.
- Not read yet: NBER research associates, Sloan Research Fellows beyond the ones Wikidata records.
