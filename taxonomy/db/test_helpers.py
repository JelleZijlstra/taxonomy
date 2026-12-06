from datetime import date

import pytest

from taxonomy.db import constants, helpers
from taxonomy.db.constants import (
    Group,
    Rank,
    SourceDetailText,
    SpecimenDetailText,
    StringCleanupOption,
)

from .helpers import (
    get_date_object,
    group_of_rank,
    make_roman_numeral,
    parse_roman_numeral,
    romanize_bulgarian,
    romanize_russian,
    romanize_ukrainian,
    trimdoi,
)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("20 July 1944", "1944-07-20"),
        ("Jul. 1944", "1944-07"),
        ("in 1944", "1944"),
        ("24 Sept. 1992", "1992-09-24"),
        ("February 24, 1992", "1992-02-24"),
        ("24.02.1992", "1992-02-24"),
        ("02.1992", "1992-02"),
        ("[FC: 20 July 1944]", "1944-07-20"),
        ("20 July 1944, not 1943 as in original description", "1944-07-20"),
        ("<20 July 1944", "<1944-07-20"),
        ("~July 1944", "~1944-07"),
        ("?20 July 1944", "?1944-07-20"),
        (" 1903 / 1904 ", "1903/1904"),
        ("20 July 1944–3 August 1944", "1944-07-20–1944-08-03"),
        ("1944-07-20", "1944-07-20"),
        ("1944-07", "1944-07"),
        ("~1870", "~1870"),
        ("?1889", "?1889"),
        ("1850–1855", "1850–1855"),
        ("1900/1902/1905", "1900/1902/1905"),
        ("unknown date", None),
        ("on an unknown date", None),
    ],
)
def test_standardize_collection_date(text: str, expected: str | None) -> None:
    assert helpers.standardize_date(text) == expected
    if expected is not None:
        assert helpers.standardize_date(expected) == expected


@pytest.mark.parametrize(
    "text",
    [
        "0000",
        "1900-02-29",
        "1900-13",
        "1900-00",
        "1900-01-00",
        "1900-1-01",
        "31 February 1900",
        "~1900-02-29",
        "?0000",
        "1855–1850",
        "1900-12–1900-01",
        "1850-1855",
        "1850—1855",
        "1900/",
        "/1900",
        "1900//1901",
        "1900–",
        "1900–1901–1902",
        "?~1900",
        "~",
        "?",
        "",
        "1900/unknown date",
    ],
)
def test_invalid_collection_date(text: str) -> None:
    with pytest.raises(ValueError, match=r"Invalid|Reversed"):
        helpers.standardize_date(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1900-02", date(1900, 2, 1)),
        ("20 July 1944", date(1944, 7, 20)),
        ("1903/1904", date(1903, 1, 1)),
        ("1904/1903", date(1903, 1, 1)),
        ("1850–1855", date(1850, 1, 1)),
        ("1900-02-20–1900-03", date(1900, 2, 20)),
        ("~1870", None),
        ("?1889", None),
        ("<1900-02", None),
        ("?1900/1901", None),
        ("invalid", None),
        ("unknown date", None),
    ],
)
def test_earliest_collection_date(text: str, expected: date | None) -> None:
    assert helpers.get_earliest_collection_date(text) == expected


def assert_romanizes(cyrillic: str, latin: str) -> None:
    assert romanize_russian(cyrillic) == latin


def test_interactive_clean_string_is_quiet_when_noninteractive(
    capsys: pytest.CaptureFixture[str],
) -> None:
    text = "Derived from ur- (original) and Spelerpes."

    assert helpers.interactive_clean_string(text, interactive=False) == text
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("fine- to coarse-grained", "fine-\\ to coarse-grained"),
        ("single- or double-rooted", "single-\\ or double-rooted"),
        ("orange- for Orange County", "orange-\\ for Orange County"),
        ("thalasso- from Greek thalassa", "thalasso-\\ from Greek thalassa"),
        ("proto- and metacone", "proto-\\ and metacone"),
        ("ranging from fine- to", "ranging from fine-\\ to"),
    ],
)
def test_interactive_clean_string_preserves_suspended_hyphens(
    text: str, expected: str
) -> None:
    assert helpers.interactive_clean_string(text, interactive=False) == expected


def test_interactive_clean_string_preserves_escaped_hyphen_space() -> None:
    text = "fine-\\ to coarse-grained"

    assert helpers.interactive_clean_string(text, interactive=False) == text


def test_clean_string_normalizes_sex_symbols_when_requested() -> None:
    text = "3 [M] [M], 2 [F][F]; adult[M]; C688[F]"

    assert helpers.clean_string(text) == text
    assert helpers.clean_string(text, normalize_sex_symbols=True) == (
        "3 ♂ ♂, 2 ♀♀; adult♂; C688♀"
    )


def test_clean_string_preserves_bracketed_initials_and_markdown_links() -> None:
    text = "[M]agnus, [F]élicité, and [M](https://example.com)"

    assert helpers.clean_string(text, normalize_sex_symbols=True) == text


def test_clean_string_normalizes_unambiguous_detail_ocr_when_requested() -> None:
    text = "Stones®eld, ®rst, speci®c, Text-®gs, N® 12, and n® A. 13"

    assert helpers.clean_string(text) == text
    assert helpers.clean_string(text, normalize_detail_ocr=True) == (
        "Stonesfield, first, specific, Text-figs, N° 12, and n° A. 13"
    )


def test_clean_string_preserves_ambiguous_registered_sign_uses() -> None:
    text = '2® roi and l"® section'

    assert helpers.clean_string(text, normalize_detail_ocr=True) == text


def test_clean_string_removes_extracted_pdf_line_break_markers() -> None:
    text = "vorweltli¬ chen"

    assert helpers.clean_string(text) == text
    assert helpers.clean_string(text, normalize_detail_ocr=True) == "vorweltlichen"


def test_clean_string_normalizes_unambiguous_mojibake() -> None:
    text = 'Sowerbyâ€™s beaked whale, 226â€"235'

    assert helpers.clean_string(text) == "Sowerby's beaked whale, 226–235"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("at 23*29'00'N, long. 68*54'45\" E", "at 23°29'00'N, long. 68°54'45\" E"),
        ("Latitude 26* S; Longitude 152* E", "Latitude 26° S; Longitude 152° E"),
        ("between 27* and 34* South latitude", "between 27° and 34° South latitude"),
        ("entre 62* 30' y 64° 30' W", "entre 62° 30' y 64° 30' W"),
        ("42*36'29\" [N], 72*32'58\" [W]", "42°36'29\" [N], 72°32'58\" [W]"),
        ("N 01*30,872', E 125*13,516'", "N 01°30,872', E 125°13,516'"),
        ("31°31'N/9*46\"W", "31°31'N/9°46\"W"),
        ("31*8 1/2'S, 140*6 1/3'E", "31°8 1/2'S, 140°6 1/3'E"),
        ('29*28\'12" ± 2"; 147*45\'59" ± 2"', '29°28\'12" ± 2"; 147°45\'59" ± 2"'),
        ('"11* 50\' 10" S', '"11° 50\' 10" S'),
        ("N -20.94472° W -41.045157*;", "N -20.94472° W -41.045157°;"),
        ("22* 54' : 80* 55'", "22° 54' : 80° 55'"),
        ("16°52'39\"S, 67*18'23\"", "16°52'39\"S, 67°18'23\""),
        ("29* 490 S–67* 450 W", "29° 490 S–67° 450 W"),
        ("approximately 1 km N65*W", "approximately 1 km N65°W"),
        ("N. 08*; S. 66*", "N. 08°; S. 66°"),
        ("1* 20' Ν, 127* 31' Ε", "1° 20' Ν, 127° 31' Ε"),
        ("5* östl. Lange", "5° östl. Lange"),
        (
            "Lat. Austr. 6*9', Long. Orient. 39*14'",
            "Lat. Austr. 6°9', Long. Orient. 39°14'",
        ),
        (
            "10 km south by southwest (200*) of the formation",
            "10 km south by southwest (200°) of the formation",
        ),
        ("found as far north as 67*", "found as far north as 67°"),
        ("97* 40' East, 28* 10' North", "97° 40' East, 28° 10' North"),
        ("long. 105*20', lat. 21*50'", "long. 105°20', lat. 21°50'"),
        (
            "16*5'5\" östl. Länge, 48*27'13\" nördl. Breite",
            "16°5'5\" östl. Länge, 48°27'13\" nördl. Breite",
        ),
        ("bearing 97* and 6400 metres", "bearing 97° and 6400 metres"),
        (
            "temperature 13*C; surface 69* F; stored at -70* C",
            "temperature 13°C; surface 69° F; stored at -70° C",
        ),
        (
            "sur la Kemo par 6* 17' de latitude Nord et 17* 15' de longitude Est",
            "sur la Kemo par 6° 17' de latitude Nord et 17° 15' de longitude Est",
        ),
        ("entre 12* et 15* lat. S", "entre 12° et 15° lat. S"),
        ("Africa, a 16* ad 18* Lat. aust.", "Africa, a 16° ad 18° Lat. aust."),
        ("10 km and 260* from Mt Saddleback", "10 km and 260° from Mt Saddleback"),
        (
            "strikes between 125* and 145* with dips 7*–15*",
            "strikes between 125° and 145° with dips 7°–15°",
        ),
        ("02*23\\'99\"N 152*50\\'83*E", "02°23\\'99\"N 152°50\\'83*E"),
    ],
)
def test_clean_string_normalizes_unambiguous_asterisk_degree_signs(
    text: str, expected: str
) -> None:
    assert helpers.clean_string(text) == expected


@pytest.mark.parametrize(
    "text", ["2*3", "type* and note *", "91*N, 181*E", "A1*E", "2*F(x)"]
)
def test_clean_string_preserves_ambiguous_or_invalid_asterisk_uses(text: str) -> None:
    assert helpers.clean_string(text) == text


def test_specimen_detail_text_requests_sex_symbol_normalization() -> None:
    assert helpers.get_string_kind(SpecimenDetailText) is constants.StringKind.markdown
    assert helpers.get_string_cleanup_options(SpecimenDetailText) == frozenset(
        {
            StringCleanupOption.normalize_sex_symbols,
            StringCleanupOption.normalize_detail_ocr,
        }
    )


def test_source_detail_text_requests_detail_ocr_normalization() -> None:
    assert helpers.get_string_kind(SourceDetailText) is constants.StringKind.markdown
    assert helpers.get_string_cleanup_options(SourceDetailText) == frozenset(
        {StringCleanupOption.normalize_detail_ocr}
    )


def test_extract_coordinates_normalizes_typographic_symbols() -> None:
    assert helpers.extract_coordinates("at 31º28′12″ S, 64˚44’24” W") == (
        "31°28'12\"S",
        "64°44'24\"W",
    )


def test_extract_coordinate_pairs() -> None:
    assert helpers.extract_coordinate_pairs(
        "first 31°28'12\"S, 64°44'24\"W; then 31.5°S, 64.5°W"
    ) == [("31°28'12\"S", "64°44'24\"W"), ("31.5°S", "64.5°W")]


def test_extract_coordinate_pairs_accepts_colon_separator() -> None:
    assert helpers.extract_coordinate_pairs("Bukwa (01°17'04.5\"N: 34°47'07.7\"E)") == [
        ("1°17'4.5\"N", "34°47'7.7\"E")
    ]


def test_extract_coordinate_pairs_accepts_prime_as_seconds_marker() -> None:
    assert helpers.extract_coordinate_pairs("lat. 23*29'00'N, long. 68*54'45\" E") == [
        ("23°29'0\"N", "68°54'45\"E")
    ]


def test_extract_coordinate_pairs_preserves_source_order_across_formats() -> None:
    assert helpers.extract_coordinate_pairs(
        "first (−3.44785, −79.61015), then 4°S, 80°W"
    ) == [("3.44785°S", "79.61015°W"), ("4°S", "80°W")]


@pytest.mark.parametrize("text", ["Figures 4.1-4.4, 5.4", "Figs. 3.1–3.3; 5.1"])
def test_extract_coordinate_pairs_ignores_figure_number_ranges(text: str) -> None:
    assert helpers.extract_coordinate_pairs(text) == []


def test_extract_coordinate_pairs_accepts_labeled_spaced_decimals() -> None:
    assert helpers.extract_coordinate_pairs(
        "Latitude 1.2667 S., Longitude 132.2000 E."
    ) == [("1.2667°S", "132.2°E")]


def test_extract_coordinate_pairs_accepts_dotted_degrees_minutes() -> None:
    assert helpers.extract_coordinate_pairs("Medje, 2.25 N – 27.18 E") == [
        ("2°25'N", "27°18'E")
    ]


def test_extract_coordinate_pairs_treats_lone_double_prime_as_minutes() -> None:
    assert helpers.extract_coordinate_pairs(
        'near Haritalyangar (31*32"N, 76*38"E)'
    ) == [("31°32'N", "76°38'E")]


def test_extract_coordinate_pairs_ignores_radiocarbon_uncertainty() -> None:
    assert (
        helpers.extract_coordinate_pairs(
            "radiocarbon date of 23,900 years (-1-4,100, -2,700 years)"
        )
        == []
    )


def test_extract_coordinate_pairs_respects_negative_sign_with_direction() -> None:
    assert helpers.extract_coordinate_pairs("São Bento (38.7115 N, −9.1547 E)") == [
        ("38.7115°N", "9.1547°W")
    ]


def test_extract_coordinate_pairs_accepts_two_prefixed_directions() -> None:
    assert helpers.extract_coordinate_pairs("N46°11' E 95°03'") == [
        ("46°11'N", "95°3'E")
    ]


def test_extract_coordinate_pairs_normalizes_greek_east_direction() -> None:
    assert helpers.extract_coordinate_pairs("N50°52' Ε 20°38'") == [
        ("50°52'N", "20°38'E")
    ]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("site (12.14573, -61.613847)", [("12.14573°N", "61.613847°W")]),
        ("site (–31.1588°, –65.4509°)", [("31.1588°S", "65.4509°W")]),
        ("38°39'40±02\" S, 145°40'52±03\" E", [("38°39'40\"S", "145°40'52\"E")]),
        (
            "43°27'34\" north latitude and 141°35'35\" east longitude",
            [("43°27'34\"N", "141°35'35\"E")],
        ),
        ("N48°5¢, W122°0¢", [("48°5'N", "122°0'W")]),
        ("69°24'28″[N], 145°09'50″[W]", [("69°24'28\"N", "145°9'50\"W")]),
        ("longitude 49°4'E, latitude 12°56'S", [("12°56'S", "49°4'E")]),
        ("10*16'N/61*23'W", [("10°16'N", "61°23'W")]),
        ("near Bamboo Tekri (13.373*N & 92.999*E)", [("13.373°N", "92.999°E")]),
        (
            "22.5 km S San Quintin (30°22'17\"N, −115°51'52\"W)",
            [("30°22'17\"N", "115°51'52\"W")],
        ),
    ],
)
def test_extract_coordinate_pairs_additional_provenance_formats(
    text: str, expected: list[tuple[str, str]]
) -> None:
    assert helpers.extract_coordinate_pairs(text) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("82°47·6'N, 42°13·3'W", ("82°47.6'N", "42°13.3'W")),
        ("latitude 82°47·6'N, longitude 42°13·3'W", ("82°47.6'N", "42°13.3'W")),
        ("24°21' S 133°43' E", ("24°21'S", "133°43'E")),
        ("3° 01' N 12° 22' E", ("3°1'N", "12°22'E")),
        ("(−3.44785*, −79.61015*)", ("3.44785°S", "79.61015°W")),
        ("MIRADOR ca. 0126S/7815W", ("1°26'S", "78°15'W")),
        ("28o 36' LN, 112o 51' LW", ("28°36'N", "112°51'W")),
    ],
)
def test_extract_coordinates_additional_source_variants(
    text: str, expected: tuple[str, str]
) -> None:
    assert helpers.extract_coordinates(text) == expected


def test_extract_coordinates_normalizes_decimal_comma_and_western_o() -> None:
    assert helpers.extract_coordinates("8° 9' 4,49\" N, 61° 46' 45,79\" O") == (
        "8°9'4.49\"N",
        "61°46'45.79\"W",
    )


def test_extract_coordinates_ignores_stray_period_before_seconds_mark() -> None:
    assert helpers.extract_coordinates("27°14'59.93\"S, 57°50'37.16.″W") == (
        "27°14'59.93\"S",
        "57°50'37.16\"W",
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("S1.70190°, E25.13970°", ("1.7019°S", "25.1397°E")),
        ("near S 1.02237*, E 24.42368*", ("1.02237°S", "24.42368°E")),
        ("S 41°57'13.5\", W 66°19'20.3\"", ("41°57'13.5\"S", "66°19'20.3\"W")),
        ("14o48'16.1\" S, 68o44'58.6\"W", ("14°48'16.1\"S", "68°44'58.6\"W")),
        ("52* 00' N – 02* 48' E", ("52°0'N", "2°48'E")),
        ("27°58' N and 89°31' E", ("27°58'N", "89°31'E")),
        ("27°14'59.93″S | 57°50'37.16.″W", ("27°14'59.93\"S", "57°50'37.16\"W")),
        ("c.1°30'N 30°30'E", ("1°30'N", "30°30'E")),
        ("about 0°35' N., 27°50' E", ("0°35'N", "27°50'E")),
        (
            "16*5'5\" östl. Länge, 48°27'13\" nördl. Breite",
            ("48°27'13\"N", "16°5'5\"E"),
        ),
    ],
)
def test_extract_coordinates_source_variants(
    text: str, expected: tuple[str, str]
) -> None:
    assert helpers.extract_coordinates(text) == expected


def test_romanize_russian() -> None:
    assert_romanizes("Евгения Вениаминовна Мартино", "Evgeniya Veniaminovna Martino")
    assert_romanizes("Е.Ё.Э.", "E.E.E.")
    assert_romanizes("Ю.Щ.", "Yu.Shch.")
    assert_romanizes("Е\u0308лкин", "Elkin")
    assert_romanizes("Ye.P. Kryukova", "Ye.P. Kryukova")
    assert_romanizes("Азов", "Azov")
    assert_romanizes("Тамбов", "Tambov")
    assert_romanizes("Барнаул", "Barnaul")
    assert_romanizes("Кубань", "Kuban'")
    assert_romanizes("Владимир", "Vladimir")
    assert_romanizes("Ульяновск", "Ul'yanovsk")
    assert_romanizes("Грозный", "Groznyy")
    assert_romanizes("Волгодонск", "Volgodonsk")
    assert_romanizes("Дзержинский", "Dzerzhinskiy")
    assert_romanizes("Нелидово", "Nelidovo")
    assert_romanizes("Елизово", "Elizovo")
    assert_romanizes("Чапаевск", "Chapaevsk")
    assert_romanizes("Мейеровка", "Meyerovka")
    assert_romanizes("Юрьев", "Yur'ev")
    assert_romanizes("Объезд", "Ob'ezd")
    assert_romanizes("Белкино", "Belkino")
    assert_romanizes("Ёдва", "Edva")
    assert_romanizes("Змииёвка", "Zmiievka")
    assert_romanizes("Айёган", "Ayegan")
    assert_romanizes("Воробьёво", "Vorob'evo")
    assert_romanizes("Кебанъёль", "Keban'el'")
    assert_romanizes("Озёрный", "Ozernyy")
    assert_romanizes("Жуков", "Zhukov")
    assert_romanizes("Лужники", "Luzhniki")
    assert_romanizes("Звенигород", "Zvenigorod")
    assert_romanizes("Вязьма", "Vyaz'ma")
    assert_romanizes("Иркутск", "Irkutsk")
    assert_romanizes("Апатиты", "Apatity")
    assert_romanizes("Тыайа", "Tyaya")
    assert_romanizes("Сайылык", "Sayylyk")
    assert_romanizes("Ойусардах", "Oyusardakh")
    assert_romanizes("Йошкар-Ола", "Yoshkar-Ola")
    assert_romanizes("Бийск", "Biysk")
    assert_romanizes("Киров", "Kirov")
    assert_romanizes("Енисейск", "Eniseysk")
    assert_romanizes("Ломоносов", "Lomonosov")
    assert_romanizes("Нелидово", "Nelidovo")
    assert_romanizes("Менделеев", "Mendeleev")
    assert_romanizes("Каменка", "Kamenka")
    assert_romanizes("Новосибирск", "Novosibirsk")
    assert_romanizes("Кандалакша", "Kandalaksha")
    assert_romanizes("Омск", "Omsk")
    assert_romanizes("Красноярск", "Krasnoyarsk")
    assert_romanizes("Петрозаводск", "Petrozavodsk")
    assert_romanizes("Серпухов", "Serpukhov")
    assert_romanizes("Ростов", "Rostov")
    assert_romanizes("Северобайкальск", "Severobaykal'sk")
    assert_romanizes("Сковородино", "Skovorodino")
    assert_romanizes("Чайковский", "Chaykovskiy")
    assert_romanizes("Тамбов", "Tambov")
    assert_romanizes("Мытищи", "Mytishchi")
    assert_romanizes("Углич", "Uglich")
    assert_romanizes("Дудинка", "Dudinka")
    assert_romanizes("Фурманов", "Furmanov")
    assert_romanizes("Уфа", "Ufa")
    assert_romanizes("Хабаровск", "Khabarovsk")
    assert_romanizes("Прохладный", "Prokhladnyy")
    assert_romanizes("Цимлянск", "Tsimlyansk")
    assert_romanizes("Елец", "Elets")
    assert_romanizes("Чебоксары", "Cheboksary")
    assert_romanizes("Печора", "Pechora")
    assert_romanizes("Шахтёрск", "Shakhtersk")
    assert_romanizes("Мышкин", "Myshkin")
    assert_romanizes("Щёлково", "Shchelkovo")
    assert_romanizes("Ртищево", "Rtishchevo")
    assert_romanizes("Куыркъявр", "Kuyrk'yavr")
    assert_romanizes("Ыгыатта", "Ygyatta")
    assert_romanizes("Тыайа", "Tyaya")
    assert_romanizes("Тыэкан", "Tyekan")
    assert_romanizes("Суык-Су", "Suyk-Su")
    assert_romanizes("Куыркъявр", "Kuyrk'yavr")
    assert_romanizes("Ыттык-Кюёль", "Yttyk-Kyuel'")
    assert_romanizes("Тында", "Tynda")
    assert_romanizes("Тюмень", "Tyumen'")
    assert_romanizes("Улан-Удэ", "Ulan-Ude")
    assert_romanizes("Электрогорск", "Elektrogorsk")
    assert_romanizes("Руэм", "Ruem")
    assert_romanizes("Юбилейный", "Yubileynyy")
    assert_romanizes("Ключевская", "Klyuchevskaya")
    assert_romanizes("Якутск", "Yakutsk")
    assert_romanizes("Брянск", "Bryansk")
    assert_romanizes("Вяртсиля", "Vyartsilya")
    assert_romanizes("Ташчишма", "Tashchishma")


@pytest.mark.parametrize(
    ("cyrillic", "latin"),
    [
        ("Андрій", "Andrii"),
        ("Богдан", "Bohdan"),
        ("Ґалаґан", "Galagan"),
        ("Згурський", "Zghurskyi"),
        ("Єнакієве", "Yenakiieve"),
        ("Гаєвич", "Haievych"),
        ("Їжакевич", "Yizhakevych"),
        ("Мар'їне", "Marine"),
        ("Йосипівка", "Yosypivka"),
        ("Стрий", "Stryi"),
        ("Олексій", "Oleksii"),
        ("Юрій", "Yurii"),
        ("Корюківка", "Koriukivka"),
        ("Ярошенко", "Yaroshenko"),
        ("Костянтин", "Kostiantyn"),
        ("Знам'янка", "Znamianka"),
    ],
)
def test_romanize_ukrainian(cyrillic: str, latin: str) -> None:
    assert romanize_ukrainian(cyrillic) == latin


@pytest.mark.parametrize(
    ("cyrillic", "latin"),
    [
        ("Димитър Ковачев", "Dimitar Kovachev"),
        ("Христо Щерев", "Hristo Shterev"),
        ("Мария-Йорданка", "Maria-Yordanka"),
        ("МАРИЯ ЩЕРЕВ", "MARIA SHTEREV"),
        ("Ч. Ж.", "Ch. Zh."),
        ("Латинка Hristova", "Latinka Hristova"),
    ],
)
def test_romanize_bulgarian(cyrillic: str, latin: str) -> None:
    assert romanize_bulgarian(cyrillic) == latin


def test_trimdoi() -> None:
    assert trimdoi("10.1234/452. ") == "10.1234/452"
    assert trimdoi(" doi:10.1234/567 ") == "10.1234/567"


def test_get_date_object() -> None:
    assert get_date_object("1990-1991") == date(1991, 12, 31)
    assert get_date_object("1991") == date(1991, 12, 31)
    assert get_date_object("1991-02") == date(1991, 2, 28)
    assert get_date_object("1992-02") == date(1992, 2, 29)
    assert get_date_object("1991-02-11") == date(1991, 2, 11)


def test_make_roman_numeral() -> None:
    assert make_roman_numeral(1) == "I"
    assert make_roman_numeral(2) == "II"
    assert make_roman_numeral(4) == "IV"
    assert make_roman_numeral(5) == "V"


def test_parse_roman_numeral() -> None:
    assert parse_roman_numeral("IV") == 4
    assert parse_roman_numeral("III") == 3
    for i in range(1, 100):
        assert parse_roman_numeral(make_roman_numeral(i)) == i


def test_group_of_rank() -> None:
    for rank in Rank:
        if rank is Rank.synonym:
            continue
        group = group_of_rank(rank)
        assert isinstance(group, Group)
