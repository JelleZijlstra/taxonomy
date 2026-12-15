import configparser
import functools
import json
import os
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import NamedTuple


class Options(NamedTuple):
    new_path: Path = Path()
    downloads_path: Path = Path()
    library_path: Path = Path()
    data_path: Path = Path()
    parserdata_path: Path = Path()
    db_filename: Path = Path()
    urlcache_filename: Path = Path()
    derived_data_filename: Path = Path()
    search_db_filename: Path = Path()
    jstor_db_filename: Path = Path()
    geonames_db_filename: Path = Path()
    photos_path: Path = Path()
    pdf_text_path: Path = Path()
    item_file_path: Path = Path()
    launcher_path: Path = Path()
    library_state_path: Path = Path()
    library_bucket: str = ""
    library_region: str = "us-east-1"
    library_read_profile: str = "hesperomys-library-read"
    library_archive_profile: str = "hesperomys-library-archive"
    library_share_profile: str = "hesperomys-library-share"
    library_dropbox_credentials: Path = Path()
    library_cache_bytes: int = 300_000_000_000
    library_min_free_bytes: int = 30 * 1024**3

    db_server: str = ""
    db_username: str = ""
    db_password: str = ""
    db_name: str = ""
    use_sqlite: bool = True

    googlekey: str = ""
    googlecus: str = ""
    crossrefid: str = ""
    orcid_client_id: str = ""
    orcid_client_secret: str = ""

    paleobiodb_cookie: Mapping[str, str] = {}

    taxonomy_repo: Path = Path()
    hesperomys_repo: Path = Path()
    pem_file: Path = Path()
    hesperomys_host: str = ""

    aws_key: str = ""
    aws_secret_key: str = ""
    aws_cloudsearch_domain: str = ""
    aws_cloudsearch_document_endpoint: str = ""
    aws_cloudsearch_search_endpoint: str = ""

    mdd_sheet: str = ""
    mdd_worksheet_gid: int = 0
    mdd_higher_worksheet_gid: int = 0
    mdd_species_worksheet_gid: int = 0
    mdd_higher_taxa_worksheet_gid: int = 0
    mdd_journals_worksheet_gid: int = 0
    book_sheet: str = ""
    book_sheet_gid: int = 0

    bhl_api_key: str = ""
    zotero_key: str = ""
    openai_key: str = ""

    geojson_path: Path = Path()
    generated_geojson_path: Path = Path()

    @property
    def burst_path(self) -> Path:
        return self.new_path / "Burst"


def error(message: str) -> None:
    print(message, file=sys.stderr)


def parse_path(section: Mapping[str, str], key: str, base_path: Path) -> Path:
    if key not in section:
        return base_path
    else:
        raw_path = section[key]
        path = Path(raw_path).expanduser()
        if not path.is_absolute():
            path = base_path / path
        return path


def parse_optional_path(section: Mapping[str, str], key: str, base_path: Path) -> Path:
    if key not in section:
        return Path()
    return parse_path(section, key, base_path)


_network_available: bool | None = None
_available_lint_resources: frozenset[str] | None = None


def set_network_available(*, value: bool) -> None:
    global _available_lint_resources, _network_available
    _network_available = value
    if _available_lint_resources is not None:
        resources = set(_available_lint_resources)
        if value:
            resources.add("network")
        else:
            resources.discard("network")
        _available_lint_resources = frozenset(resources)


def is_network_available() -> bool:
    if _network_available is not None:
        return _network_available
    return _is_network_available_from_env()


def set_available_lint_resources(resources: Iterable[str]) -> None:
    """Set the resources available to model lints in this process."""
    global _available_lint_resources, _network_available
    _available_lint_resources = frozenset(resources)
    _network_available = "network" in _available_lint_resources


def get_available_lint_resources() -> frozenset[str]:
    if _available_lint_resources is not None:
        return _available_lint_resources
    resources = set()
    if is_network_available():
        resources.add("network")
    if not os.environ.get("TAXONOMY_NO_SLOW_LINTS"):
        resources.add("slow")
    return frozenset(resources)


@functools.cache
def _is_network_available_from_env() -> bool:
    return not bool(os.environ.get("TAXONOMY_NO_NETWORK"))


@functools.cache
def parse_config_file(filename: Path) -> Options:
    parser = configparser.ConfigParser()
    parser.read(filename)
    try:
        section = parser["taxonomy"]
    except KeyError:
        error(f'config file {filename} missing required section "taxonomy"')
        return Options()
    else:
        base_path = filename.parent
        db_filename = parse_path(section, "db_filename", base_path)
        if "TAXONOMY_DB_FILENAME" in os.environ:
            db_filename = db_filename.parent / os.environ["TAXONOMY_DB_FILENAME"]
        return Options(
            new_path=parse_path(section, "new_path", base_path),
            downloads_path=parse_path(section, "downloads_path", base_path),
            library_path=parse_optional_path(section, "library_path", base_path),
            data_path=parse_path(section, "data_path", base_path),
            parserdata_path=parse_path(section, "parserdata_path", base_path),
            derived_data_filename=parse_path(
                section, "derived_data_filename", base_path
            ),
            photos_path=parse_path(section, "photos_path", base_path),
            pdf_text_path=parse_path(section, "pdf_text_path", base_path),
            item_file_path=parse_optional_path(section, "item_file_path", base_path),
            launcher_path=parse_optional_path(section, "launcher_path", base_path),
            library_state_path=parse_optional_path(
                section, "library_state_path", base_path
            ),
            library_bucket=section.get("library_bucket", ""),
            library_region=section.get("library_region", "us-east-1"),
            library_read_profile=section.get(
                "library_read_profile", "hesperomys-library-read"
            ),
            library_archive_profile=section.get(
                "library_archive_profile", "hesperomys-library-archive"
            ),
            library_share_profile=section.get(
                "library_share_profile", "hesperomys-library-share"
            ),
            library_dropbox_credentials=parse_optional_path(
                section, "library_dropbox_credentials", base_path
            ),
            library_cache_bytes=int(section.get("library_cache_bytes", "300000000000")),
            library_min_free_bytes=int(
                section.get("library_min_free_bytes", str(30 * 1024**3))
            ),
            db_filename=db_filename,
            urlcache_filename=parse_path(section, "urlcache_filename", base_path),
            search_db_filename=parse_path(section, "search_db_filename", base_path),
            jstor_db_filename=parse_path(section, "jstor_db_filename", base_path),
            geonames_db_filename=parse_optional_path(
                section, "geonames_db_filename", base_path
            ),
            db_server=section.get("db_server", ""),
            db_username=section.get("db_username", ""),
            db_password=section.get("db_password", ""),
            db_name=section.get("db_name", ""),
            use_sqlite=section.getboolean("use_sqlite") or False,
            googlekey=section.get("googlekey", ""),
            googlecus=section.get("googlecus", ""),
            crossrefid=section.get("crossrefid", ""),
            orcid_client_id=section.get("orcid_client_id", ""),
            orcid_client_secret=section.get("orcid_client_secret", ""),
            paleobiodb_cookie=(
                json.loads(section["paleobiodb_cookie"])
                if "paleobiodb_cookie" in section
                else {}
            ),
            taxonomy_repo=parse_path(section, "taxonomy_repo", base_path),
            hesperomys_repo=parse_path(section, "hesperomys_repo", base_path),
            pem_file=parse_path(section, "pem_file", base_path),
            hesperomys_host=section.get("hesperomys_host", ""),
            aws_key=section.get("aws_key", ""),
            aws_secret_key=section.get("aws_secret_key", ""),
            aws_cloudsearch_domain=section.get("aws_cloudsearch_domain", ""),
            aws_cloudsearch_search_endpoint=section.get(
                "aws_cloudsearch_search_endpoint", ""
            ),
            aws_cloudsearch_document_endpoint=section.get(
                "aws_cloudsearch_document_endpoint", ""
            ),
            mdd_sheet=section.get("mdd_sheet", ""),
            mdd_worksheet_gid=int(section.get("mdd_worksheet_gid", "0")),
            mdd_journals_worksheet_gid=int(
                section.get("mdd_journals_worksheet_gid", "0")
            ),
            mdd_species_worksheet_gid=int(
                section.get("mdd_species_worksheet_gid", "0")
            ),
            mdd_higher_worksheet_gid=int(section.get("mdd_higher_worksheet_gid", "0")),
            mdd_higher_taxa_worksheet_gid=int(
                section.get("mdd_higher_taxa_worksheet_gid", "0")
            ),
            bhl_api_key=section.get("bhl_api_key", ""),
            zotero_key=section.get("zotero_key", ""),
            geojson_path=parse_path(section, "geojson_path", base_path),
            generated_geojson_path=parse_optional_path(
                section, "generated_geojson_path", base_path
            ),
            openai_key=section.get("openai_key", ""),
            book_sheet=section.get("book_sheet", ""),
            book_sheet_gid=int(section.get("book_sheet_gid", "0")),
        )


def get_options() -> Options:
    if "TAXONOMY_CONFIG_FILE" in os.environ:
        config_file = Path(os.environ["TAXONOMY_CONFIG_FILE"])
    else:
        config_file = Path(__file__).parent.parent / "taxonomy.ini"
    return parse_config_file(config_file)
