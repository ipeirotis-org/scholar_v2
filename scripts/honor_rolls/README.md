# Honor rolls: getting society fellows into the dataset

Fellows of the learned societies are the people a committee most wants to compare against. Two routes bring
them into `gs_data` (Google Scholar profiles), both without asking anyone to search for them first:

1. **Wikidata honors** (`gs_crawler/honors.py`): for academies, the large science societies and the major
   prizes, Wikidata records both the honor and the person's Google Scholar ID. The refresh scheduler crawls
   those people before the other unprofiled Wikidata authors. Nothing to do by hand.
2. **Society rolls** (this directory): the business-school societies are almost absent from Wikidata (no
   INFORMS, Academy of Management, AIS, AFA or POMS honor has even 5 holders with a Scholar ID there), so
   their lists are read from the societies' own pages and matched to Scholar IDs by name.

Every honor, from either route, has one row in the registry `gs_crawler/honors_registry.csv`, and the
**coverage ledger** (`gs_crawler/honor_coverage.py`, on the `/data` page) counts for each how much of its
roll is in the dataset. See "Registry and coverage ledger" below.

## Steps for a society roll

| Step | Script | Output |
|------|--------|--------|
| 0. Register the honor | add a row to `gs_crawler/honors_registry.csv`: slug, name, kind, field, `roster` = `society`, `source_url` | the ledger counts the roll; `queue_roll.py` refuses a roll without a row |
| 1. Read the roll | `fetch_informs.py` (one script per society where the page needs one) | `data/<roll>.csv`: `name, year, deceased, affiliation, source_url` |
| 2. Match names to Scholar IDs we already know | `match_roll.py data/<roll>.csv --honor <slug>` | `data/<roll>_resolved.csv` (high-confidence IDs filled in), `data/<roll>_candidates.csv` (everything, for review; not committed) |
| 3. Look up the rest on Google Scholar | `lookup_roll.py data/<roll>_resolved.csv` (`--dry-run` counts the paid searches first) | `_resolved.csv` updated in place (`review` = `lookup`, or a note "searched ..."), `data/<roll>_lookups.csv` (for review; not committed) |
| 4. Review by hand (optional) | edit `_resolved.csv`: set `scholar_id`, `match_source`, `review` = `hand`, `note` | rows marked `hand`, `lookup` or `gone` survive a re-run of step 2 |
| 5. Load and queue | `queue_roll.py data/<roll>_resolved.csv` (dry run), then `--apply` | `gs_data.honor_rolls`; unprofiled people into `gs_data.refresh_queue` |
| 6. After the crawl | `lookup_roll.py data/<roll>_resolved.csv` again, then step 5 | IDs whose profile is gone (`gs_data.retired_profiles`) are cleared and the names searched; new IDs are queued |

Field words for steps 2 and 3 are in `keywords.json`, one entry per honor.

The scripts call `bq`, so activate the service account first (CLAUDE.md, "How to Authenticate").

**Matching.** Candidates come from three pools: profiled authors, people with a Scholar ID on Wikidata, and
unprofiled co-authors listed on profiled authors' pages. A name alone is wrong about one time in ten (24 of
the 241 INFORMS Fellows with a candidate pointed at a namesake: a pediatrician, a physicist, a philosopher),
so `match_roll.py` accepts a match only when it is the single candidate and something else agrees: the
institution on the roll, a field keyword, a shared middle initial, or a rare surname. Given names have to
be compatible word by word: "Bill" is "William" and "E. Burton" is "Burton", but "John Robert" is not
"James Robert" (tests: `gs_crawler/tests/test_honor_rolls.py`). Everything else is left
for review. On the hand-reviewed INFORMS roll the automatic tier picked the same person in 145 of 146 cases
(the other is a biomedical engineer with the same name) and left 95 names for review, 74 of which the
hand review matched.

**Queue.** `queue_roll.py` queues people with a Scholar ID who are not marked deceased (by the society or by
Wikidata), have no profile yet, were not retired, and are not already waiting. The daily refresh run takes
queued authors first with its whole budget (`MAX_SEARCHES_PER_RUN`, about 3 searches per new profile): at
two runs a day of 480 searches, 1,140 queued people hold regular refreshes back for about four days.

**Lookup.** A name the system has never seen takes a Google Scholar search through SerpApi, one paid search
per name: the result page shows the profiles under that name and the papers, with links from each paper to
its authors' profiles. `lookup_roll.py` accepts a profile when its name fits (the full given name, or two
initials, or a rare surname), it has at least 500 citations, and at least two of the papers listed under it
are in the society's field (a field word in the title or journal) while no namesake's are. Among namesakes
with profiles of their own it asks for four such papers: field words are broad, and a sociologist's two
papers once passed for an economist's. Failing that, a lone profile is accepted when its institution or
description agrees, as in step 2; a profile that describes itself as something else ("Professor of
Linguistics") never is. Names with no certain match stay in `gs_data.honor_rolls` with `scholar_id` NULL and
a note that they were searched, so they are not paid for twice; many senior fellows have no Google Scholar
profile. On the 17 rolls (1,612 searches, 2027-01-02) the rule accepted 718 roll entries, and a read of
the review tier added 93 by hand, mostly people with two profiles of their own or a namesake in another
field. Reading the weaker matches while the rule was being set caught five wrong people: the rule now
leaves three of them for review (a sociologist, a linguist, a public-health researcher) and two are
rejected by hand (an anthropologist, a namesake at another university). A hand rejection that names the
rejected ID in its note keeps that ID from being proposed again.

**One profile, one person.** A paper's author link can point at the wrong profile: Google Scholar links
David Romer's textbook to Paul Romer's profile, and a hand review took that link for David Romer's own, so
for a while both economists carried one ID (found in the review of the pull request; David Romer has no
profile). `queue_roll.py` now refuses a roll in which one Scholar ID stands under two different people,
`lookup_roll.py` does not give a row an ID that another row holds under another name, and a test reads
all the committed rolls for such pairs. Rolls spell a name differently now and then ("Darrell Duffie",
"Darell Duffie"), so two entries count as one person when the surnames are nearly the same and the given
names agree, share a word or nearly do (`match_roll.one_person`). For the 779 entries whose profile was
already crawled on 2027-01-02, the profile's own name was compared with the roll's: none belongs to
someone else.

**IDs that have gone stale.** An ID from Wikidata or a co-author list can point at a profile its owner has
since deleted, made private or replaced: the crawl then fails with "profile not found" and the ID appears
in `gs_data.retired_profiles`. Each run of `lookup_roll.py` clears such IDs from the roll, marks the rows
`review` = `gone` with the old ID in the note (so it is not proposed again), and searches the names like
any other, except that a cached search is not used: it dates from before the profile went, and a
replacement profile would not be in it. `match_roll.py` leaves retired IDs out of its pools. On 2027-01-02, 33 roll entries held a
stale ID (26 from that day's crawl of the queue, 7 retired by earlier crawls). The 30 entries not marked
deceased were searched: 10 have a current profile (Annamaria Lusardi, Christine Shoemaker, Alice E. Smith,
Erica Field, ...), and for the other 20 none could be found (Hal Varian, Paul Krugman, Dorit Hochbaum,
Julie Swann, Ravi Bapna, ...).

## Registry and coverage ledger

A comparison with "the fellows in the dataset" is only as good as the part of the roll that is missing, and
the missing part is not random: the fellows without a Scholar ID are the senior ones. So the whole roll is
kept, and counted.

- `gs_crawler/honors_registry.csv` lists the honors (87 on 2027-01-02). Columns: `honor` (slug; for a society
  roll, the `honor` of its rows here), `name`, `kind` (`academy`, `fellowship`, `prize`, `early_career`),
  `field` (one or more of the 11 field groups separated by `|`, or `All fields`), `roster` (`wikidata`: the
  holders Wikidata records for the items in `wikidata`; `society`: the roll in `gs_data.honor_rolls`),
  `wikidata` (items, `|`-separated; also given for a society roll when Wikidata has the honor, as a
  cross-check and for crawl order), `source_url`, and the awarding body's own count: `official_count`,
  `official_scope` (`living` or `all_time`), `official_as_of`, `official_source`, plus a `note` shown on the
  page. `gs_crawler/honors_registry.py` validates the file; its tests fail on a bad row.
- The ledger reports per honor: people on the roll, living, living with a Scholar ID, in the dataset, and
  coverage (living holders in the dataset over the living on the roll, or over the official count of living
  members when that is larger). A roll that does not mark deaths overstates the living; say so in `note`.
- An official count is entered only from the awarding body's own page or document, with the date it refers
  to. A count of everyone ever elected goes in with scope `all_time`: it then measures how complete the
  roster is, and is not used as the denominator of coverage.

## Finding honors the registry lacks (discovery report)

The registry started from one list (national academies, computer science, the business school), and the ledger
only measures the rolls the registry names. `gs_crawler/honor_discovery.py` looks for the rest, monthly, at the
end of the `wikidata` run (`CRAWL_MODE=honor_discovery` runs it alone).

```bash
python3 -m gs_crawler.honor_discovery --out report.md
```

writes the report for reading (add `--store` to also replace `gs_data.honor_candidates`). It has three parts:

- **Candidates from Wikidata.** Every award and membership that 10 or more people with a Scholar ID hold on
  Wikidata, less the honors of the registry and the ones rejected before. For each: everyone Wikidata lists,
  those with a Scholar ID, those in the dataset, the living holders with no tracked honor (the people the honor
  would add), and those of them not crawled. Orders, honorary degrees, grants, early-career awards, plain
  memberships and honors that would add few people (under 10, or under 20 for a prize) are set apart with the
  reason; an item that looks like a second Wikidata item of a tracked honor is listed on its own.
- **Per field.** How many of the field's top authors (90th PiP percentile and up) hold a tracked honor, hold
  only a candidate one, and are on Wikidata at all; and the untracked honors most of them hold.
- **Leads on file.** Honors found by a web search, from `gs_crawler/honors_reviewed.csv`.

**Deciding.** Nothing enters the registry by itself.

| Decision | What to do |
|----------|------------|
| Accept an honor whose roster Wikidata holds | add a row to `honors_registry.csv` with `roster` = `wikidata` and the item(s) from the report's link (`item` in `gs_data.honor_candidates`); the next `honors` run loads its holders and the scheduler crawls them first |
| Accept an honor whose roll is on the body's page | add a row with `roster` = `society` and the page, then read the roll with the steps above |
| It is a second item of a tracked honor | add the item to that row's `wikidata` column (`|`-separated) |
| Reject | add a row to `honors_reviewed.csv` with `status` = `rejected` and the reason in `note` |

An accepted lead is deleted from `honors_reviewed.csv` (its tests refuse an honor that is in both files).

**`honors_reviewed.csv`.** Columns: `name`, `body`, `field` (as in the registry), `kind` (may be empty for a
rejection), `status` (`lead` or `rejected`), `wikidata` (items, `|`-separated, when known), `roster_url`,
`roster_form` (single page, paginated directory, PDF, one page per year, searchable directory only),
`holders` (the body's own count, when it states one), `note` (for a rejection: the reason; for a lead: what the
selection rule is and whether the roll was actually read), `reviewed_on`.

**The web search, per field.** Wikidata holds little of most society fellowships, so a field with few top
authors on Wikidata needs a search. Prompt for a Claude session with web search (one field at a time):

> For the field *<field group>*, list the honors that mark senior researchers and that are not in the registry
> below: fellowships of the field's learned societies chosen by election or nomination, academies of the field,
> and career prizes with at least 30 laureates. Leave out early-career awards, best-paper awards, grants, and
> grades of membership obtained by application or seniority. For each give: the awarding body, how holders are
> chosen, the address of the page that lists all holders, the form of that list (one page, paginated, PDF, one
> page per year, search form only), the number of holders the body states, and whether you opened the page and
> saw names. Do not report a roll you could not open as read. Registry: *<paste the `name` column of
> `honors_registry.csv` and of `honors_reviewed.csv`>*.

Enter what it finds as `lead` rows, with the date. On 2027-01-02 two such searches over eight fields gave 50
leads. Sites that refused automated reads then (open them in a browser): aiaa.org, aiche.org, mrs.org,
chemistryviews.org, aas.org, ametsoc.org, lamont.columbia.edu, psychonomic.org, aannet.org, www.icahdq.org
(link.icahdq.org answers); pages that came back without their list: acs.org, cae-acg.ca, crafoordprize.se,
tylerprize.org, ascb.org.

**Reading the numbers.** A prize's laureates mostly hold a tracked honor already: of the 19 prizes among the
leads whose Wikidata items are known, none would add more than 9 people (2027-01-02). Fellowship rolls are
where the new people are, and Wikidata holds a small part of most of them (15 of the AIAA Fellows with a
Scholar ID, of about 2,100 elected), so those rolls have to be read from the body's page.

## Rolls loaded (2027-01-02)

Read from the societies' pages on 2027-01-02: 17 rolls, 3,421 entries, 3,125 different names, 536 of them
deceased. Of the living, 1,793 names are tied to a Scholar ID (1,701 different profiles; 737 of those IDs
came from the Google Scholar lookup) and 796 names have none: searched, and either no profile exists or
none could be told apart from a namesake. When the rolls were first loaded, 564 of these people had a
profile and 1,139 went into the crawl queue; by the end of 2027-01-02 the queue had been crawled, and 1,692
of the 1,701 were profiled (the other 9 are recorded as dead on Wikidata, and are not crawled). Counts
below are roll entries, so a person on two rolls counts twice.

| Roll (`honor`) | Source | On roll | Deceased | Living, with a Scholar ID | of which from the lookup | Living, none found |
|---|---|---|---|---|---|---|
| `econometric_society_fellow` | econometricsociety.org, current + in memoriam | 1,280 | 373 | 730 | 240 | 177 |
| `informs_fellow` | informs.org, alphabetical list + class pages 2025, 2026 | 469 | 70 | 268 | 64 | 131 |
| `aom_fellow` | aom.org, active Fellows as of 2025-08-13 + the 2024-2026 induction posts | 232 | not listed | 204 | 106 | 28 |
| `aib_fellow` | aib.world, fellows + deceased fellows; years from AIB's history PDF and cohort posts | 210 | 67 | 118 | 93 | 25 |
| `aea_distinguished_fellow` | aeaweb.org | 206 | 1 | 73 | 11 | 132 |
| `ais_fellow` | aisnet.org | 174 | not marked | 140 | 84 | 34 |
| `accounting_hall_of_fame_member` | aaahq.org | 128 | not marked | 9 | 4 | 119 |
| `dsi_fellow` | decisionsciences.org | 125 | not marked | 39 | 30 | 86 |
| `aaa_outstanding_educator` | aaahq.org | 94 | 1 | 28 | 23 | 65 |
| `ama_fellow` | ama.org | 83 | 2 | 65 | 34 | 16 |
| `afa_fellow` | afajof.org | 78 | 18 | 47 | 16 | 13 |
| `fma_fellow` | Financial Management Association fellow program | 72 | 14 | 50 | 16 | 8 |
| `ais_leo_award` | aisnet.org | 69 | not marked | 54 | 33 | 15 |
| `msom_distinguished_fellow` | informs.org and the MSOM society page | 56 | 0 | 44 | 17 | 12 |
| `poms_fellow` | poms.org + the society's fellows PDF | 54 | 1 | 35 | 16 | 18 |
| `acr_fellow` | ACR's public "Fellow Award Process & Info" document (January 2025) | 48 | 0 | 33 | 15 | 15 |
| `isms_fellow` | INFORMS Society for Marketing Science pages | 43 | 0 | 35 | 19 | 8 |

Notes on the sources:

- INFORMS was matched automatically and then reviewed by hand; the other rolls carry the automatic
  high-confidence matches (`review` = `auto`), less three namesakes caught on a read-through (a psychologist
  for the Academy of Management's Nancy Adler, a researcher whose first paper is from 1990 for a 1981
  Decision Sciences fellow, a research-computing director for the Academy's Robert Freeman). Expect about
  one wrong person in a hundred `auto` and `lookup` rows. One check once the queue is crawled: a profile
  whose first paper is later than the year of the honor, or whose field is far from the society's, is a
  namesake (none among the profiled matches on 2027-01-02).
- The people least likely to be found are the oldest: 113 of the 123 living Accounting Hall of Fame names
  and 122 of the 138 AEA Distinguished Fellows without an ID returned no profile at all. Both rolls go back
  to the 1950s and 1960s and do not mark the dead, so most of these names belong to people who died before
  Google Scholar profiles existed.
- Rolls that do not mark deceased members (AEA from 1965, Accounting Hall of Fame from 1950, AIS, Decision
  Sciences from 1977) rely on Wikidata's death dates to keep the dead out of the queue. The Accounting Hall
  of Fame also prints full legal names ("Robert Samuel Kaplan"), which is why so few matched.
- Academy of Management: the society publishes only its active Fellows, without middle initials, years or
  institutions; deceased and inactive Fellows are missing.
- Strategic Management Society: not loaded. Its site refused automated requests for the fellows pages.
- The Society for Financial Studies has no fellows programme.
- FMA: the page lists an entry "Joe Henrich" that may not be a finance fellow. Google Scholar's only profile
  under the name is the Harvard anthropologist; rejected by hand, no Scholar ID here.
- MSOM: informs.org prints "Warren J. Hahn" under 2005 where the society's own page has Warren Hausman; the
  society's page was followed.
- Not read yet: NBER research associates, Sloan Research Fellows beyond the ones Wikidata records.
