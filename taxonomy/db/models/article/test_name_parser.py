from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .name_parser import NameParser


def check(
    raw_name: str,
    *,
    base_name: Mapping[str, Any] = {},
    authorship: tuple[str | list[str] | None, str | None] = (None, None),
    modifier: str = "",
    extension: str = "pdf",
    expect_errors: bool = False,
) -> None:
    data_path = Path(__file__).parent / "parserdata"
    parser = NameParser(raw_name, data_path)
    assert expect_errors == bool(parser.error_description)
    assert parser.extension == extension
    assert parser.raw_name == raw_name
    assert parser.modifier == modifier
    assert parser.authorship == authorship
    assert parser.base_name == base_name


def test_nov() -> None:
    check("Thomasomys 4nov.pdf", base_name={"nov": (4, "Thomasomys")})


def test_nov_with_additional_subjects() -> None:
    check(
        "Vesperus melanopterus nov, Kerivoula picta Sumatra.pdf",
        base_name={
            "nov": ["Vesperus melanopterus"],
            "normal": {
                "names": ["Kerivoula picta"],
                "geography": [(("", "Sumatra"), "")],
            },
        },
    )
    check(
        "Chiroptera 10nov, Zyzomys.pdf",
        base_name={"nov": (10, "Chiroptera"), "normal": {"names": ["Zyzomys"]}},
    )


def test_find_term_prefers_longest_match() -> None:
    assert NameParser.find_term(
        "San Luis Potosi-notes", {"San Luis", "San Luis Potosi"}
    ) == ("-notes", "San Luis Potosi")
    assert NameParser.find_term("Seine-et-Marne 1", {"Seine", "Seine-et-Marne"}) == (
        " 1",
        "Seine-et-Marne",
    )


def test_complete_geographic_phrases() -> None:
    for place in ("Seine-et-Marne", "Netherlands Antilles", "Norfolk Island"):
        check(
            f"Tetrapoda {place}-review.pdf",
            base_name={
                "normal": {
                    "names": ["Tetrapoda"],
                    "geography": [(("", place), "")],
                    "topic": ["review"],
                }
            },
        )


def test_hyphenated_place_keeps_installment_warning() -> None:
    parser = NameParser(
        "Tetrapoda Seine-et-Marne 1 (Sinety 1854).pdf",
        Path(__file__).parent / "parserdata",
    )
    assert len(parser.get_errors()) == 1
    assert "Bare number '1'" in parser.get_errors()[0]
    check(
        "Tetrapoda Seine-et-Marne (Sinety 1854) (1).pdf",
        authorship=("Sinety", "1854"),
        modifier="1",
        base_name={
            "normal": {
                "names": ["Tetrapoda"],
                "geography": [(("", "Seine-et-Marne"), "")],
            }
        },
    )


def test_full_issue() -> None:
    check("Lemur News 12.pdf", base_name={"fullissue": ["Lemur News", "12"]})
    check("Lemur News 12(3).pdf", base_name={"fullissue": ["Lemur News", "12(3)"]})


def test_authorship_prevents_full_issue_parse() -> None:
    check(
        "Arvicola incertus 1 (Gerbe 1854)",
        authorship=("Gerbe", "1854"),
        extension="",
        base_name={"normal": {"names": ["Arvicola incertus 1"]}},
        expect_errors=True,
    )
    check(
        "Arvicola incertus (Gerbe 1854) (1)",
        authorship=("Gerbe", "1854"),
        modifier="1",
        extension="",
        base_name={"normal": {"names": ["Arvicola incertus"]}},
    )
    check(
        "Mammalia Beijing Zhoukoudian 1 (Yang 1934).pdf",
        authorship=("Yang", "1934"),
        base_name={
            "normal": {
                "names": ["Mammalia"],
                "geography": [(("", "Beijing"), "Zhoukoudian 1")],
            }
        },
    )


def test_bare_geographic_number() -> None:
    data_path = Path(__file__).parent / "parserdata"
    for name in (
        "Aves Solomon Is 3 (Ogilvie-Grant 1889)",
        "Aves Solomon Is 3-review.pdf",
        "Aves Solomon Is 3 Pleistocene.pdf",
        "Aves France, Solomon Is 3.pdf",
        "Mammalia Hungary Beremend 16, France 3.pdf",
    ):
        parser = NameParser(name, data_path)
        assert any(
            "Bare number '3' as geographic detail" in error
            for error in parser.get_errors()
        ), name
    check(
        "Aves Solomon Is (Ogilvie-Grant 1889) (3)",
        authorship=("Ogilvie-Grant", "1889"),
        modifier="3",
        extension="",
        base_name={
            "normal": {"names": ["Aves"], "geography": [(("", "Solomon Is"), "")]}
        },
    )


def test_numbered_locality_list_is_not_series_numbering() -> None:
    check(
        "Mammalia Hungary Beremend 16, 17, 18 E Pleistocene.pdf",
        base_name={
            "normal": {
                "names": ["Mammalia"],
                "geography": [
                    (("", "Hungary"), "Beremend 16"),
                    (("", "Hungary"), "17"),
                    (("", "Hungary"), "18"),
                ],
                "times": [("E", "Pleistocene")],
            }
        },
    )


def test_dash_prevents_full_issue_parse() -> None:
    check(
        "Chiroptera South America-plate 9.pdf",
        base_name={
            "normal": {
                "names": ["Chiroptera"],
                "geography": [(("", "South America"), "")],
                "topic": ["plate 9"],
            }
        },
    )
    check(
        "Mammalia fossil-BMNH 5 (Lydekker 1887).pdf",
        authorship=("Lydekker", "1887"),
        base_name={"normal": {"names": ["Mammalia"], "topic": ["BMNH 5"]}},
    )


def test_modifier() -> None:
    check(
        "Octodontoidea (Verzi et al. 2016).pdf",
        authorship=(["Verzi"], "2016"),
        base_name={"normal": {"names": ["Octodontoidea"]}},
    )


def test_normal() -> None:
    check(
        "Rhagomys longilingua Peru.pdf",
        base_name={
            "normal": {
                "names": ["Rhagomys longilingua"],
                "geography": [(("", "Peru"), "")],
            }
        },
    )
    check(
        "Micromammalia Slovenia Pleistocene.pdf",
        base_name={
            "normal": {
                "names": ["Micromammalia"],
                "geography": [(("", "Slovenia"), "")],
                "times": [(None, "Pleistocene")],
            }
        },
    )
    check(
        "Croatia Podumci 1 E Pleistocene.pdf",
        base_name={
            "normal": {
                "geography": [(("", "Croatia"), "Podumci 1")],
                "times": [("E", "Pleistocene")],
            }
        },
    )
    check(
        "Chiroptera, Lipotyphla, Marsupialia Austria Korneuburg Miocene.pdf",
        base_name={
            "normal": {
                "names": ["Chiroptera", "Lipotyphla", "Marsupialia"],
                "geography": [(("", "Austria"), "Korneuburg")],
                "times": [(None, "Miocene")],
            }
        },
    )
    check(
        "Gomphotheriidae Mongolia Valley of Lakes E-M Miocene.pdf",
        base_name={
            "normal": {
                "names": ["Gomphotheriidae"],
                "geography": [(("", "Mongolia"), "Valley of Lakes")],
                "times": [("E", "Miocene"), ("M", "Miocene")],
            }
        },
    )
