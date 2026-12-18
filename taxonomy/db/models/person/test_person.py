from unittest.mock import Mock

import pytest

from taxonomy import parsing
from taxonomy.db.constants import NamingConvention, PersonType
from taxonomy.db.models.article.citations import format_authors
from taxonomy.db.models.tags import PersonTag
from taxonomy.refmatch.matcher import person_author_aliases

from .person import Person


def test_given_names_preserve_medial_initial() -> None:
    assert parsing.matches_grammar("Edward A. Wood", parsing.given_names_pattern)
    person = Person.virtual(
        family_name="Tayler",
        given_names="Edward A. Wood",
        naming_convention=NamingConvention.english,
        type=PersonType.unchecked,
        initials=None,
        suffix=None,
        tussenvoegsel=None,
    )
    assert person.get_full_name() == "Edward A. Wood Tayler"
    assert person.get_initials() == "E.A.W."
    assert not parsing.matches_grammar("Edward . Wood", parsing.given_names_pattern)
    assert not parsing.matches_grammar("Edward A.  Wood", parsing.given_names_pattern)


def _vietnamese_person() -> Person:
    return Person.virtual(
        family_name="Nguyen",
        given_names="Son",
        tussenvoegsel="Truong",
        naming_convention=NamingConvention.vietnamese,
        type=PersonType.checked,
        tags=(),
    )


def test_vietnamese_name_components() -> None:
    person = _vietnamese_person()

    assert person.get_full_name() == "Nguyen Truong Son"
    assert person.get_full_name(family_first=True) == "Nguyen, Truong Son"
    assert person.get_initials() == "T.S."
    assert person.taxonomic_authority() == "Nguyen"


def test_vietnamese_native_spelling() -> None:
    assert parsing.matches_grammar("Trần", parsing.vietnamese_family_name_pattern)
    assert parsing.matches_grammar("Anh Đức", parsing.vietnamese_given_names_pattern)
    assert parsing.matches_grammar("Ứng", parsing.vietnamese_family_name_pattern)
    assert parsing.matches_grammar("Ánh", parsing.vietnamese_given_names_pattern)
    assert not parsing.matches_grammar("đức", parsing.vietnamese_given_names_pattern)
    assert not parsing.matches_grammar("ĐỨC", parsing.vietnamese_given_names_pattern)


def test_vietnamese_citation_uses_middle_initial() -> None:
    article = Mock()
    article.get_authors.return_value = [_vietnamese_person()]

    assert format_authors(article) == "Nguyen, T.S."


def test_vietnamese_publication_alias_controls_citation_name() -> None:
    canonical = Person.virtual(
        family_name="Vuong",
        given_names="Tu",
        tussenvoegsel="Tan",
        naming_convention=NamingConvention.vietnamese,
        type=PersonType.checked,
        tags=(),
    )
    publication_alias = Person.virtual(
        family_name="Tu",
        given_names="Vuong Tan",
        naming_convention=NamingConvention.general,
        type=PersonType.alias,
        target=canonical,
        tags=(),
    )
    article = Mock()
    article.get_authors.return_value = [publication_alias]

    assert (
        canonical.get_full_name() == publication_alias.get_full_name() == "Vuong Tan Tu"
    )
    assert publication_alias.taxonomic_authority() == "Tu"
    assert format_authors(article) == "Tu, V.T."


def test_vietnamese_compound_family_name_is_valid() -> None:
    assert parsing.matches_grammar(
        "Trương Quan", parsing.vietnamese_family_name_pattern
    )


@pytest.mark.parametrize(
    "family_name", ["Méhelÿ", "Kadić", "Kőrösi Csoma", "Nagy", "Kovács", "Nagy-Kovács"]
)
def test_hungarian_family_names(family_name: str) -> None:
    assert parsing.matches_grammar(family_name, parsing.hungarian_family_name_pattern)


@pytest.mark.parametrize(
    "family_name", ["nagy", "Nagy2", "Nagy-", "Nagy  Csoma", "Nagy, Csoma", ""]
)
def test_hungarian_family_names_reject_malformed_names(family_name: str) -> None:
    assert not parsing.matches_grammar(
        family_name, parsing.hungarian_family_name_pattern
    )


@pytest.mark.parametrize(
    "naming_convention",
    [
        NamingConvention.pinyin,
        NamingConvention.chinese,
        NamingConvention.japanese,
        NamingConvention.korean,
        NamingConvention.hungarian,
    ],
)
def test_family_name_first_conventions(naming_convention: NamingConvention) -> None:
    person = Person.virtual(
        family_name="Yang",
        given_names="Zhong-jian",
        naming_convention=naming_convention,
        type=PersonType.checked,
        tags=(),
    )

    assert person.get_full_name() == "Yang Zhong-jian"
    assert person.get_full_name(family_first=True) == "Yang, Zhong-jian"


def test_pinyin_hyphen_preserves_initials() -> None:
    person = Person.virtual(
        family_name="Yang",
        given_names="Zhong-jian",
        naming_convention=NamingConvention.pinyin,
        type=PersonType.checked,
        tags=(),
    )

    assert person.get_initials() == "Z.-j."


@pytest.mark.parametrize("given_names", ["A-fang", "A", "E", "O", "Zhong-jian"])
def test_pinyin_given_names(given_names: str) -> None:
    assert parsing.matches_grammar(given_names, parsing.pinyin_given_names_pattern)
    assert parsing.matches_grammar(
        given_names.lower(), parsing.pinyin_given_names_lowercased_pattern
    )


@pytest.mark.parametrize(
    "given_names", ["B-fang", "A-Fang", "a-fang", "A--fang", "Ch'eng-Chao", "A-fang!"]
)
def test_pinyin_given_names_reject_malformed_names(given_names: str) -> None:
    assert not (
        parsing.matches_grammar(given_names, parsing.pinyin_given_names_pattern)
        and parsing.matches_grammar(
            given_names.lower(), parsing.pinyin_given_names_lowercased_pattern
        )
    )


@pytest.mark.parametrize(
    "given_names",
    ["C'eng-Chao", "Ch'eng-Chao", "Ch'eng-chao", "Cheng-Ch'ao", "Chien C."],
)
def test_chinese_given_names(given_names: str) -> None:
    assert parsing.matches_grammar(given_names, parsing.chinese_given_names_pattern)


@pytest.mark.parametrize(
    "given_names",
    ["'Cheng-Chao", "Ch''eng-Chao", "Cheng-Chao'", "Cheng-'chao", "Cheng--Chao"],
)
def test_chinese_given_names_reject_malformed_names(given_names: str) -> None:
    assert not parsing.matches_grammar(given_names, parsing.chinese_given_names_pattern)


def test_chinese_family_name_with_apostrophe() -> None:
    assert parsing.matches_grammar("K'ung", parsing.chinese_family_name_pattern)
    assert not parsing.matches_grammar(
        "k'ung", parsing.pinyin_family_name_lowercased_pattern
    )


def test_russian_romanization_preserves_latin_surname_override() -> None:
    person = Person.virtual(
        family_name="Егоров",
        given_names="Юрий Ефимович",
        naming_convention=NamingConvention.russian,
        tags=(PersonTag.TransliteratedFamilyName("Yegorov"),),
    )
    article = Mock()
    article.get_authors.return_value = [person]

    assert format_authors(article, romanize=True) == "Yegorov, Yu.E."


def test_ukrainian_uses_ukrainian_romanization() -> None:
    person = Person.virtual(
        family_name="Загороднюк",
        given_names="Ігор Володимирович",
        naming_convention=NamingConvention.ukrainian,
        type=PersonType.checked,
        tags=(),
    )
    article = Mock()
    article.get_authors.return_value = [person]

    assert person.get_transliterated_family_name() == "Zahorodniuk"
    assert person.get_transliterated_initials() == "I.V."
    assert format_authors(article, romanize=True) == "Zahorodniuk, I.V."


def test_bulgarian_authorities_and_published_spelling() -> None:
    person = Person.virtual(
        family_name="Христов",
        given_names="Цветан Димитров",
        naming_convention=NamingConvention.bulgarian,
        type=PersonType.checked,
        tags=(),
    )
    article = Mock()
    article.get_authors.return_value = [person]

    assert Person.join_authors([person], romanize=False) == "Христов"
    assert Person.join_authors([person], romanize=True) == "Hristov"
    assert format_authors(article, romanize=True) == "Hristov, Ts.D."
    assert "hristov" in person_author_aliases(person)

    person.tags = (PersonTag.TransliteratedFamilyName("Christov"),)
    assert format_authors(article, romanize=True) == "Christov, Ts.D."
    assert "christov" in person_author_aliases(person)


def test_bulgarian_grammar_rejects_wrong_alphabet() -> None:
    assert not parsing.matches_grammar("Щерёв", parsing.bulgarian_family_name_pattern)
    assert not parsing.matches_grammar("Марков9", parsing.bulgarian_family_name_pattern)


def test_mononym_retains_stored_value_and_name_formatting() -> None:
    assert NamingConvention(7) is NamingConvention.mononym
    assert NamingConvention(7).name == "mononym"
    mononym = Person.virtual(
        family_name="Philip",
        given_names=None,
        initials=None,
        tussenvoegsel=None,
        suffix="II",
        naming_convention=NamingConvention.mononym,
        type=PersonType.checked,
        tags=(),
    )
    assert mononym.get_full_name() == "Philip II"
    modern = Person.virtual(
        family_name="Cher",
        given_names=None,
        initials=None,
        suffix=None,
        tussenvoegsel=None,
        naming_convention=NamingConvention.mononym,
        type=PersonType.checked,
        tags=(),
    )
    article = Mock()
    article.get_authors.return_value = [modern]
    assert format_authors(article) == "Cher"
