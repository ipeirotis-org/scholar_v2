"""Shared fixtures for gs_crawler tests: SerpApi-shaped author pages."""

from types import SimpleNamespace

import pytest


def make_article(i, year="2015", cites=10, author_id="TESTAAAAAAAJ"):
    return {
        "title": f"Paper {i}",
        "citation_id": f"{author_id}:pub{i:04d}",
        "authors": "A Author, B Author",
        "publication": f"Journal of Tests {i}, 1-10, {year}",
        "cited_by": {"value": cites} if cites else {"value": None},
        "year": year,
    }


def make_page(n_articles, offset=0, first=True, author_id="TESTAAAAAAAJ"):
    page = {
        "search_metadata": {"status": "Success"},
        "search_parameters": {"engine": "google_scholar_author", "author_id": author_id, "start": offset},
        "articles": [make_article(offset + i, author_id=author_id) for i in range(n_articles)],
    }
    if first:
        page["author"] = {
            "name": "Test Author",
            "affiliations": "Test University",
            "email": "Verified email at test.edu",
            "interests": [{"title": "Testing"}, {"title": "Data"}],
        }
        page["cited_by"] = {
            "table": [
                {"citations": {"all": 1200, "since_2021": 500}},
                {"h_index": {"all": 15, "since_2021": 10}},
                {"i10_index": {"all": 20, "since_2021": 12}},
            ],
            "graph": [{"year": 2023, "citations": 100}, {"year": 2024, "citations": 120}],
        }
        page["co_authors"] = [
            {"name": "Co Author", "author_id": "COAUTHAAAAJ", "affiliations": "Elsewhere"},
            {"name": "No Id"},
        ]
    else:
        page["author"] = {"name": "Test Author"}
    return page


@pytest.fixture
def serpapi_key(monkeypatch):
    import gs_crawler.serpapi_client as client
    monkeypatch.setattr(client, "_api_key", "test-key")
    monkeypatch.setattr(client.time, "sleep", lambda s: None)


@pytest.fixture(autouse=True)
def no_real_export(monkeypatch):
    """The export rewrites a public file: no test may reach BigQuery or Cloud Storage through it.
    Tests of export.run pass their own clients."""
    from gs_crawler import export

    def refuse(*args, **kwargs):
        raise AssertionError("export.run needs explicit clients in tests")

    # Stand-ins for the two modules as export.py sees them; other modules keep the real ones.
    monkeypatch.setattr(export, "bigquery", SimpleNamespace(Client=refuse))
    monkeypatch.setattr(export, "storage", SimpleNamespace(Client=refuse))


@pytest.fixture(autouse=True)
def no_real_dataset_stats(monkeypatch):
    """Dataset stats writes a shared Firestore document: tests of dataset_stats.run pass explicit clients."""
    from gs_crawler import dataset_stats

    def refuse(*args, **kwargs):
        raise AssertionError("dataset_stats.run needs explicit clients in tests")

    monkeypatch.setattr(
        dataset_stats,
        "bigquery",
        SimpleNamespace(
            Client=refuse,
            QueryJobConfig=dataset_stats.bigquery.QueryJobConfig,
            ScalarQueryParameter=dataset_stats.bigquery.ScalarQueryParameter,
        ),
    )
    monkeypatch.setattr(dataset_stats, "firestore", SimpleNamespace(Client=refuse))
    # The honor coverage ledger has its own tests; here it is off unless a test puts one in.
    monkeypatch.setattr(dataset_stats, "honor_coverage", SimpleNamespace(run=lambda client=None: None))


@pytest.fixture(autouse=True)
def no_real_honors(monkeypatch):
    """The honors reload queries Wikidata and replaces a BigQuery table: tests of honors.run and
    honors.fetch pass their own session and client."""
    from gs_crawler import honors

    def refuse(*args, **kwargs):
        raise AssertionError("honors needs an explicit session and client in tests")

    monkeypatch.setattr(honors, "requests", SimpleNamespace(
        Session=refuse, RequestException=honors.requests.RequestException))
    monkeypatch.setattr(honors, "bigquery", SimpleNamespace(
        Client=refuse, LoadJobConfig=honors.bigquery.LoadJobConfig))
    monkeypatch.setattr(honors.time, "sleep", lambda s: None)


@pytest.fixture(autouse=True)
def no_real_honor_coverage(monkeypatch):
    """The ledger queries BigQuery and appends to a table: its tests pass their own client."""
    from gs_crawler import honor_coverage

    def refuse(*args, **kwargs):
        raise AssertionError("honor_coverage needs an explicit client in tests")

    monkeypatch.setattr(honor_coverage, "bigquery", SimpleNamespace(
        Client=refuse, LoadJobConfig=honor_coverage.bigquery.LoadJobConfig))


@pytest.fixture(autouse=True)
def no_real_honor_discovery(monkeypatch):
    """The discovery report queries Wikidata and BigQuery and replaces a table: its tests pass their own
    session and client."""
    from gs_crawler import honor_discovery

    def refuse(*args, **kwargs):
        raise AssertionError("honor_discovery needs an explicit session and client in tests")

    monkeypatch.setattr(honor_discovery, "requests", SimpleNamespace(
        Session=refuse, RequestException=honor_discovery.requests.RequestException))
    monkeypatch.setattr(honor_discovery, "bigquery", SimpleNamespace(
        Client=refuse, LoadJobConfig=honor_discovery.bigquery.LoadJobConfig,
        SchemaField=honor_discovery.bigquery.SchemaField))
    monkeypatch.setattr(honor_discovery.time, "sleep", lambda s: None)
