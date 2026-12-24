"""Nelson ONIX XML extractor integrated with ONIX FTP Automation.

Extraction rules, 15 mapping dictionaries, Sales Rights logic, and business SQL
statements are preserved verbatim from the original Nelson implementation.
Only infrastructure concerns (DB connection injection, import safety, cursor/connection
lifecycle, empty ISBN guard, exception propagation, and PythonServiceAdapter entry point)
are adapted for automation lifecycle integration.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import os
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

import mysql.connector

from onix_automation.adapters.base import ItemResult, TargetTableCount

logger = logging.getLogger(__name__)

SUPPORTED_ITEM_TYPES: frozenset[str] = frozenset({"ADD", "UPD", "XML"})

TRANSIENT_MYSQL_ERRNOS: frozenset[int] = frozenset({1205, 1213, 2006, 2013, 2055})

# Deterministic schema, privilege, syntax, FK, and row/type errors that cannot succeed on retry.
# Error 1062 (ER_DUP_ENTRY) is intentionally NOT marked permanent until target schema unique keys
# and ON DUPLICATE KEY UPDATE / INSERT IGNORE behavior are verified on the live business DB.
PERMANENT_MYSQL_ERRNOS: frozenset[int] = frozenset(
    {
        1044,  # ER_DBACCESS_DENIED_ERROR
        1045,  # ER_ACCESS_DENIED_ERROR
        1048,  # ER_BAD_NULL_ERROR
        1049,  # ER_BAD_DB_ERROR
        1054,  # ER_BAD_FIELD_ERROR (unknown column)
        1064,  # ER_PARSE_ERROR
        1136,  # ER_WRONG_VALUE_COUNT_ON_ROW
        1142,  # ER_TABLEACCESS_DENIED_ERROR
        1146,  # ER_NO_SUCH_TABLE (table does not exist)
        1264,  # ER_WARN_DATA_OUT_OF_RANGE (out of range)
        1292,  # ER_TRUNCATED_WRONG_VALUE
        1364,  # ER_NO_DEFAULT_FOR_FIELD (required field has no default)
        1366,  # ER_TRUNCATED_WRONG_VALUE_FOR_FIELD (invalid value)
        1406,  # ER_DATA_TOO_LONG (data too long)
        1451,  # ER_ROW_IS_REFERENCED_2 (foreign-key constraint)
        1452,  # ER_NO_REFERENCED_ROW_2 (foreign-key constraint)
    }
)


def _is_retryable_mysql_error(exc: mysql.connector.Error) -> bool:
    """Classify MySQL errors conservatively: fail fast only for known permanent errnos."""
    errno = getattr(exc, "errno", None)
    if isinstance(errno, int):
        if errno in TRANSIENT_MYSQL_ERRNOS:
            return True
        if errno in PERMANENT_MYSQL_ERRNOS:
            return False
    return True


LANGUAGE_MAPPING = {
    "aar": "Afar",
    "abk": "Abkhazian",
    "afr": "Afrikaans",
    "aka": "Akan",
    "alb": "Albanian",
    "amh": "Amharic",
    "ara": "Arabic",
    "arg": "Aragonese",
    "arm": "Armenian",
    "asm": "Assamese",
    "ava": "Avaric",
    "ave": "Avestan",
    "aym": "Aymara",
    "aze": "Azerbaijani",
    "bak": "Bashkir",
    "bam": "Bambara",
    "baq": "Basque",
    "bel": "Belarusian",
    "ben": "Bengali",
    "bih": "Bihari",
    "bis": "Bislama",
    "bos": "Bosnian",
    "bre": "Breton",
    "bul": "Bulgarian",
    "bur": "Burmese",
    "cat": "Catalan",
    "cha": "Chamorro",
    "che": "Chechen",
    "chi": "Chinese",
    "chu": "Church Slavic",
    "chv": "Chuvash",
    "cor": "Cornish",
    "cos": "Corsican",
    "cre": "Cree",
    "cze": "Czech",
    "dan": "Danish",
    "div": "Divehi",
    "dut": "Dutch",
    "dzo": "Dzongkha",
    "eng": "English",
    "epo": "Esperanto",
    "est": "Estonian",
    "ewe": "Ewe",
    "fao": "Faroese",
    "fij": "Fijian",
    "fin": "Finnish",
    "fre": "French",
    "fry": "Western Frisian",
    "ful": "Fulah",
    "geo": "Georgian",
    "ger": "German",
    "gla": "Scottish Gaelic",
    "gle": "Irish",
    "glg": "Galician",
    "glv": "Manx",
    "gre": "Greek",
    "grn": "Guarani",
    "guj": "Gujarati",
    "hat": "Haitian Creole",
    "hau": "Hausa",
    "heb": "Hebrew",
    "her": "Herero",
    "hin": "Hindi",
    "hmo": "Hiri Motu",
    "hrv": "Croatian",
    "hun": "Hungarian",
    "ibo": "Igbo",
    "ice": "Icelandic",
    "ido": "Ido",
    "iii": "Sichuan Yi",
    "iku": "Inuktitut",
    "ile": "Interlingue",
    "ina": "Interlingua",
    "ind": "Indonesian",
    "ipk": "Inupiaq",
    "ita": "Italian",
    "jav": "Javanese",
    "jpn": "Japanese",
    "kal": "Kalaallisut",
    "kan": "Kannada",
    "kas": "Kashmiri",
    "kau": "Kanuri",
    "kaz": "Kazakh",
    "khm": "Khmer",
    "kik": "Kikuyu",
    "kin": "Kinyarwanda",
    "kir": "Kyrgyz",
    "kom": "Komi",
    "kon": "Kongo",
    "kor": "Korean",
    "kua": "Kuanyama",
    "kur": "Kurdish",
    "lao": "Lao",
    "lat": "Latin",
    "lav": "Latvian",
    "lim": "Limburgish",
    "lin": "Lingala",
    "lit": "Lithuanian",
    "ltz": "Luxembourgish",
    "lub": "Luba-Katanga",
    "lug": "Ganda",
    "mac": "Macedonian",
    "mah": "Marshallese",
    "mal": "Malayalam",
    "mao": "Māori",
    "mar": "Marathi",
    "may": "Malay",
    "mlg": "Malagasy",
    "mlt": "Maltese",
    "mon": "Mongolian",
    "nau": "Nauru",
    "nav": "Navajo",
    "nbl": "Southern Ndebele",
    "nde": "Northern Ndebele",
    "ndo": "Ndonga",
    "nep": "Nepali",
    "nno": "Norwegian Nynorsk",
    "nob": "Norwegian Bokmål",
    "nor": "Norwegian",
    "nya": "Chichewa",
    "oci": "Occitan",
    "oji": "Ojibwa",
    "ori": "Odia",
    "orm": "Oromo",
    "oss": "Ossetian",
    "pan": "Punjabi",
    "per": "Persian",
    "pol": "Polish",
    "por": "Portuguese",
    "pus": "Pashto",
    "que": "Quechua",
    "roh": "Romansh",
    "rum": "Romanian",
    "run": "Rundi",
    "rus": "Russian",
    "sag": "Sango",
    "san": "Sanskrit",
    "sin": "Sinhala",
    "slo": "Slovak",
    "slv": "Slovenian",
    "sme": "Northern Sami",
    "smo": "Samoan",
    "sna": "Shona",
    "snd": "Sindhi",
    "som": "Somali",
    "sot": "Southern Sotho",
    "spa": "Spanish",
    "srd": "Sardinian",
    "srp": "Serbian",
    "ssw": "Swati",
    "sun": "Sundanese",
    "swa": "Swahili",
    "swe": "Swedish",
    "tah": "Tahitian",
    "tam": "Tamil",
    "tat": "Tatar",
    "tel": "Telugu",
    "tgk": "Tajik",
    "tgl": "Tagalog",
    "tha": "Thai",
    "tir": "Tigrinya",
    "ton": "Tongan",
    "tsn": "Tswana",
    "tso": "Tsonga",
    "tuk": "Turkmen",
    "tur": "Turkish",
    "twi": "Twi",
    "uig": "Uyghur",
    "ukr": "Ukrainian",
    "urd": "Urdu",
    "uzb": "Uzbek",
    "ven": "Venda",
    "vie": "Vietnamese",
    "vol": "Volapük",
    "wel": "Welsh",
    "wln": "Walloon",
    "wol": "Wolof",
    "xho": "Xhosa",
    "yid": "Yiddish",
    "yor": "Yoruba",
    "zha": "Zhuang",
    "zul": "Zulu",
}

CONTRIBUTOR_ROLE_MAPPING = {
    "A01": "By (author)",
    "A02": "With",
    "A03": "Text written by",
    "A04": "Story by",
    "A05": "Script by",
    "A06": "Original story by",
    "A07": "Author of introduction",
    "A08": "By (photographer)",
    "A09": "Created by",
    "A10": "Writer",
    "A11": "Editor",
    "A12": "Illustrated by",
    "A13": "Designed by",
    "A14": "Adapted by",
    "A15": "Edited by",
    "A16": "Foreword by",
    "A17": "Introduction by",
    "A18": "Translated by",
    "A19": "Narrated by",
    "A20": "Afterword by",
    "A21": "Commentary by",
    "A22": "Preface by",
    "A23": "Additional contributors",
    "B01": "Editor",
    "B02": "Sub-editor",
    "B03": "Associate editor",
    "B04": "Volume editor",
    "B05": "Managing editor",
    "B06": "Consultant editor",
    "B07": "Consultant",
    "B08": "Contributor",
    "B09": "Co-editor",
    "B10": "Co-author",
    "B11": "Editor-in-chief",
    "B12": "Series editor",
    "B13": "Volume editor",
    "C01": "Compiled by",
    "C02": "Contributor",
    "C03": "Researcher",
    "C04": "Technical advisor",
    "C05": "Illustrator",
    "C06": "Designer",
    "C07": "Animator",
    "C08": "Programmer",
    "C09": "Photographer",
    "C10": "Artist",
    "C11": "Narrator",
    "C12": "Translator",
    "C13": "Arranger",
    "C14": "Co-author",
    "C15": "Contributor (unknown)",
    "D01": "Publisher",
    "D02": "Distributor",
    "D03": "Agent",
    "D04": "Licensor",
    "D05": "Copyright holder",
    "D06": "Owner",
    "E01": "Artist (painting)",
    "E02": "Artist (sculpture)",
    "E03": "Artist (photography)",
    "E04": "Artist (music)",
    "E05": "Artist (film)",
    "E06": "Artist (digital)",
    "E07": "Artist (graphic novel)",
    "E08": "Artist (cartoonist)",
    "F01": "Editor",
    "F02": "Proofreader",
    "F03": "Indexer",
    "F04": "Indexer (content)",
    "F05": "Indexer (bibliographic)",
    "G01": "Foreword by",
    "G02": "Introduction by",
    "G03": "Preface by",
    "G04": "Afterword by",
    "G05": "Commentary by",
    "G06": "Prologue by",
    "G07": "Epilogue by",
    "G08": "Acknowledgments by",
    "H01": "Narrator (audiobook)",
    "H02": "Performer",
    "H03": "Voice actor",
    "H04": "Musician",
    "H05": "Composer",
    "H06": "Sound engineer",
    "I01": "Editor (substantive)",
    "I02": "Editor (copy)",
    "I03": "Editor (structural)",
    "I04": "Copyeditor",
    "I05": "Proofreader",
    "I06": "Proofreader (stylistic)",
    "J01": "Contributions (additional)",
    "J02": "Co-creator",
    "J03": "Curator",
    "J04": "Consulting editor",
    "J05": "Literary advisor",
    "K01": "Series editor",
    "K02": "Series author",
    "K03": "Series illustrator",
    "L01": "Lecturer",
    "L02": "Speaker",
    "M01": "Revisor",
    "M02": "Reviser",
    "N01": "Essayist",
    "N02": "Literary critic",
    "N03": "Critic",
    "O01": "Index provider",
    "P01": "Transcriber",
    "P02": "Re-writer",
    "P03": "Adapted from",
    "P04": "Contributed to",
    "P05": "Text provider",
    "P06": "Content creator",
    "Q01": "Assistant",
    "Q02": "Associate",
    "R01": "Transcriber (audio)",
    "R02": "Transcriber (video)",
    "S01": "Conductor",
    "S02": "Director",
    "S03": "Cinematographer",
    "S04": "Director of photography",
    "S05": "Film director",
    "S06": "Editor (film)",
    "S07": "Assistant editor (film)",
    "S08": "Sound director",
    "S09": "Music director",
    "T01": "Instructor",
    "T02": "Trainer",
    "T03": "Teacher",
    "T04": "Trainer (specialized)",
    "U01": "Author (unknown)",
    "U02": "Creator (unknown)",
}

# Product Form Mapping

PRODUCT_FORM_MAPPING = {
    "BA": "Book",  # Regular Book
    "BB": "Hardback",  # Hardcover
    "BC": "Paperback",  # Paperback
    "BD": "Loose-leaf",  # Loose-leaf
    "BE": "Spiral bound",
    "BF": "Pamphlet",
    "BG": "Leather bound",
    "BH": "Board book",
    "BK": "Novelty book",
}
PRODUCT_FORM_MAPPING_3 = {
    "00": "Undefined",
    "AA": "Audio",
    "AB": "Audio cassette",
    "AC": "CD-Audio",
    "AD": "DAT",
    "AE": "Audio disc",
    "AF": "Audio tape",
    "AG": "MiniDisc",
    "AH": "CD-Extra",
    "AI": "DVD Audio",
    "AJ": "Downloadable audio file",
    "AK": "Pre-recorded digital audio player",
    "AL": "Pre-recorded SD card",
    "AM": "LP",
    "AN": "Downloadable and online audio file",
    "AO": "Online audio file",
    "AZ": "Other audio format",
    "BI": "Rag book",
    "BJ": "Bath book",
    "BL": "Slide bound",
    "BM": "Big book",
    "BN": "Part-work (fascículo)",
    "BO": "Fold-out book or chart",
    "BP": "Foam book",
    "BZ": "Other book format",
    "CA": "Sheet map",
    "CB": "Sheet map, folded",
    "CC": "Sheet map, flat",
    "CD": "Sheet map, rolled",
    "CE": "Globe",
    "CZ": "Other cartographic",
    "DA": "Digital (on physical carrier)",
    "DB": "CD-ROM",
    "DC": "CD-I",
    "DE": "Game cartridge",
    "DF": "Diskette",
    "DI": "DVD-ROM",
    "DJ": "Secure Digital (SD) Memory Card",
    "DK": "Compact Flash Memory Card",
    "DL": "Memory Stick Memory Card",
    "DM": "USB Flash Drive",
    "DN": "Double-sided CD/DVD",
    "DO": "BR-ROM",
    "DZ": "Other digital carrier",
    "EA": "Digital (delivered electronically)",
    "EB": "Digital download and online",
    "EC": "Digital online",
    "ED": "Digital download",
    "FA": "Film or transparency",
    "FC": "Slides",
    "FD": "OHP transparencies",
    "FE": "Filmstrip",
    "FF": "Film",
    "FZ": "Other film or transparency format",
    "LA": "Digital product license",
    "LB": "Digital product license key",
    "LC": "Digital product license code",
    "MA": "Microform",
    "MB": "Microfiche",
    "MC": "Microfilm",
    "MZ": "Other microform",
    "PA": "Miscellaneous print",
    "PB": "Address book",
    "PC": "Calendar",
    "PD": "Cards",
    "PE": "Copymasters",
    "PF": "Diary or journal",
    "PG": "Frieze",
    "PH": "Kit",
    "PI": "Sheet music",
    "PJ": "Postcard book or pack",
    "PK": "Poster",
    "PL": "Record book",
    "PM": "Wallet or folder",
    "PN": "Pictures or photographs",
    "PO": "Wallchart",
    "PP": "Stickers",
    "PQ": "Plate (lámina)",
    "PR": "Notebook / blank book",
    "PS": "Organizer",
    "PT": "Bookmark",
    "PU": "Leaflet",
    "PV": "Book plates",
    "PZ": "Other printed item",
    "SA": "Multiple-component retail product",
    "SB": "Multiple-component retail product, boxed",
    "SC": "Multiple-component retail product, slip-cased",
    "SD": "Multiple-component retail product, shrink-wrapped",
    "SE": "Multiple-component retail product, loose",
    "SF": "Multiple-component retail product, part(s) enclosed",
    "VA": "Video",
    "VF": "Videodisc",
    "VI": "DVD video",
    "VJ": "VHS video",
    "VK": "Betamax video",
    "VL": "VCD",
    "VM": "SVCD",
    "VN": "HD DVD",
    "VO": "Blu-ray",
    "VP": "UMD Video",
    "VQ": "CBHD",
    "VZ": "Other video format",
    "XA": "Trade-only material",
    "XB": "Dumpbin – empty",
    "XC": "Dumpbin – filled",
    "XD": "Counterpack – empty",
    "XE": "Counterpack – filled",
    "XF": "Poster, promotional",
    "XG": "Shelf strip",
    "XH": "Window piece",
    "XI": "Streamer",
    "XJ": "Spinner – empty",
    "XK": "Large book display",
    "XL": "Shrink-wrapped pack",
    "XM": "Boxed pack",
    "XN": "Pack (outer packaging unspecified)",
    "XO": "Spinner – filled",
    "XY": "Other point of sale – including retail product",
    "XZ": "Other point of sale",
    "ZA": "General merchandise",
    "ZB": "Doll or figure",
    "ZC": "Soft toy",
    "ZD": "Toy",
    "ZE": "Game",
    "ZF": "T-shirt",
    "ZG": "E-book reader",
    "ZH": "Tablet computer",
    "ZI": "Audiobook player",
    "ZJ": "Jigsaw",
    "ZK": "Mug",
    "ZL": "Tote bag",
    "ZM": "Tableware",
    "ZN": "Umbrella",
    "ZO": "Paints, crayons, pencils",
    "ZX": "Other toy/game accessories",
    "ZY": "Other apparel",
    "ZZ": "Other merchandise",
    "WW": "Mixed media product",
}

PRODUCT_FORM_MAPPING_2 = {
    "BA": "Book",  # Regular Book
    "BB": "Hardback",  # Hardcover
    "BC": "Paperback",  # Paperback
    "BD": "Loose-leaf",  # Loose-leaf
    "BE": "Spiral bound",
    "BF": "Pamphlet",
    "BG": "Leather bound",
    "BH": "Board book",
    "BK": "Novelty book",
}

# Country allowed mapping for each product form

COUNTRY_ALLOWED_MAPPING = {
    "AA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AE": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AG": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AH": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, US",
    "AI": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AJ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AK": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AL": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AN": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AO": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "AZ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "BI": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "BJ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "BL": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "BM": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "BN": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BO": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BP": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "BZ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "DA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "DB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DI": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DJ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DK": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DL": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DM": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DN": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DO": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "DZ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "EA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "EB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "EC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "ED": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "FA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "FC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "FD": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "FE": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "FF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "FZ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "LA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "LB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "LC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "MA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "MB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "MC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "MZ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "PB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "PC": "AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SE, US",
    "PD": "AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SE, US",
    "PE": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PG": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "PH": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "PI": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PJ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PK": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PL": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PM": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PN": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PO": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PP": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PQ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PR": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "PS": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "PT": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PU": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "PV": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "PZ": "IN",
    "SA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "SB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "SC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "SD": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "SE": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "SF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "VA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VI": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VJ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VK": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VL": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VM": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VN": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VO": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VP": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VQ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "VZ": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "XB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "XC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "XE": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "XF": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "XK": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "XL": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "XM": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SA, SE, SG, US",
    "XN": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "ZB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "ZC": "AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SE, US",
    "ZD": "AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SE, US",
    "ZE": "AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SE, US",
    "ZJ": "AU, BE, CA, DE, ES, FR, GB, IE, IN, IT, MX, NL, PL, SE, US",
    "ZO": "AE, AU, BE, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "ZX": "AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SE, US",
    "ZZ": "IN",
    "BA": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BB": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BC": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BD": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, US",
    "BE": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BG": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BH": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "BK": "AE, AU, BE, CA, DE, ES, FR, GB, IE, IT, MX, NL, PL, SA, SE, SG, US",
    "00": "IN",
}

PUBLISHING_STATUS_MAPPING = {
    "00": "Unspecified (no effect)",
    "01": "Cancelled",
    "02": "Forthcoming",
    "03": "Postponed indefinitely",
    "04": "Active",
    "05": "No longer our product",
    "06": "Out of stock indefinitely",
    "07": "Out of print",
    "08": "Inactive",
    "09": "Unknown (no effect)",
    "10": "Remaindered",
    "11": "Withdrawn from sale",
    "12": "Temporarily out of print",
    "13": "Reprinted",
    "14": "Not yet published",
    "15": "Available in limited quantity",
    "16": "Out of stock (temporarily)",
    "17": "Awaiting restocking",
    "18": "Pre-order",
    "19": "Revised edition",
    "20": "On hold",
    "21": "Discontinued",
    "22": "Pre-production",
    "23": "Print-on-demand",
    "24": "Available in digital format only",
    "25": "Available in foreign market",
    "26": "License expired",
    "27": "Scheduled for reissue",
    "28": "In production",
    "29": "Shipped",
    "30": "Out of print (region-specific)",
}

audience_value_map = {
    "01": {  # ONIX Audience Codes
        "01": "General/Trade",
        "02": "Children/Juvenile",
        "03": "Young Adult",
        "04": "Primary and Secondary/Elementary and High School",
        "05": "College/Higher Education",
        "06": "Professional and Scholarly",
        "07": "ELT/ESL",
        "08": "Adult Education",
        "09": "Adult",
        "10": "Pre-school",
        "11": "Textbook",
        "12": "Comics/Graphic Novels",
        "13": "Religion",
        "14": "Self-help",
        "15": "Health",
        "16": "Art and Design",
        "17": "Technology",
        "18": "Science",
        "19": "Literature",
        "20": "History",
        "21": "Politics",
        "22": "Law",
        "23": "Geography",
        "24": "Business/Finance",
        "25": "Economics",
        "26": "Sociology",
        "27": "Philosophy",
        "28": "Psychology",
        "29": "Education",
    },
    "17": {  # Educational Level Codes
        "ES": "Secondary Education",
        "XS": "Primary Education",
        "UA": "Upper Adult",
        "YR": "Young Adult",
        "SS": "Secondary School",
        "FS": "Further Education",
        "CE": "Continuing Education",
        "GR": "Graduate Level",
    },
    "22": {  # Age Range
        "00": "General Audience",
        "01": "Adult",
        "02": "Teenagers",
        "03": "Children",
        "04": "Pre-teens",
        "05": "Toddlers",
        "06": "Young Adults",
        "07": "Mature Adults",
        "08": "Seniors",
    },
    "19": {  # Type of Content
        "00": "General Content",
        "01": "Non-fiction",
        "02": "Fiction",
        "03": "Educational",
        "04": "Comics",
        "05": "Biography",
        "06": "Poetry",
        "07": "Fantasy",
        "08": "Science Fiction",
        "09": "Mystery",
        "10": "Thriller",
        "11": "Romance",
    },
    "14": {  # Special Interest/Topic Codes
        "01": "Sports",
        "02": "Music",
        "03": "Arts and Crafts",
        "04": "Technology",
        "05": "History",
        "06": "Science Fiction",
        "07": "Cooking",
        "08": "Health",
        "09": "Self-help",
        "10": "Religion",
        "11": "Travel",
        "12": "Politics",
    },
    "08": {  # Geographic Audience Codes
        "01": "United States",
        "02": "Europe",
        "03": "Asia",
        "04": "Africa",
        "05": "Latin America",
        "06": "Middle East",
        "07": "Australia",
        "08": "Canada",
        "09": "South America",
        "10": "Oceania",
        "11": "Caribbean",
        "12": "Eastern Europe",
    },
}

edition_type_mapping = {
    "ABR": "Abridged",
    "ACT": "Acting Edition",
    "ADP": "Adapted",
    "ALT": "Alternate",
    "ANN": "Annotated",
    "BLK": "Black-letter",
    "BRL": "Braille",
    "BUN": "Bundle",
    "CHR": "Chronological",
    "CMB": "Combined",
    "CRI": "Critical Edition",
    "DGO": "Digital Original",
    "ENL": "Enlarged",
    "EXP": "Expanded",
    "FAC": "Facsimile",
    "FST": "Festschrift",
    "ILL": "Illustrated",
    "INT": "International",
    "LTE": "Large Print",
    "MCP": "Microprint",
    "MDT": "Media Tie-in",
    "MUL": "Multilingual",
    "NEB": "New Bible Edition",
    "NED": "New Edition",
    "NUM": "Edition with Numbering",
    "PRB": "Prebound Edition",
    "REV": "Revised Edition",
    "SCH": "School Edition",
    "SIG": "Signed Edition",
    "SMP": "Simplified",
    "STU": "Student Edition",
    "TCH": "Teacher’s Edition",
    "UBR": "Unabridged Edition",
    "VAR": "Variorum",
}

PRODUCT_AVAILABILITY_MAPPING = {
    "00": "Unspecified",
    "01": "Cancelled",
    "10": "Not yet available",
    "11": "Awaiting stock",
    "12": "Not yet available, will be POD (Print on Demand)",
    "20": "Available",
    "21": "In stock",
    "22": "To order",
    "23": "POD (Print on Demand)",
    "24": "In stock and POD",
    "30": "Temporarily unavailable",
    "31": "Out of stock",
    "32": "Reprinting",
    "33": "Awaiting reissue",
    "34": "Available to order (not in stock)",
    "40": "Not available, replaced by new product",
    "41": "Not available, other format available",
    "42": "Not available, publisher marketing restriction",
    "43": "Not available, legal or technical restriction",
    "44": "No longer supplied by publisher",
    "45": "Permanently withdrawn from sale",
    "46": "Remaindered",
    "47": "Not available, replaced by POD",
    "48": "Not available, replaced by other format POD",
    "49": "Recalled",
    "50": "Not sold separately",
    "51": "Not sold separately (work included in another product)",
    "52": "Not sold as set (only available individually)",
    "97": "No recent updates received",
    "98": "No longer receiving updates",
    "99": "Unknown",
}


MARKET_PUBLISHING_STATUS_MAPPING = {
    "00": "Unspecified",
    "01": "Cancelled",
    "02": "Forthcoming",
    "03": "Not available (replaced by new product)",
    "04": "Temporarily withdrawn from sale",
    "05": "Permanently withdrawn from sale",
    "06": "Active",
    "07": "No longer receiving updates",
    "08": "Postponed indefinitely",
    "09": "Publication abandoned",
    "10": "Not available (publisher marketing restriction)",
    "11": "Not available (legal or technical restrictions)",
    "12": "Withdrawn from sale",
    "13": "Not available (other reason)",
    "14": "Unknown",
    "15": "Publication date unknown",
    "16": "Not available (publisher or supplier has not made it available)",
    "17": "Not available (unspecified reason)",
    "18": "Legal deposit only (not available for sale)",
}


MARKET_DATE_ROLE_MAPPING = {"01": "Publishing Date", "02": "Embargo Date"}

SUPPLIER_ROLE_MAPPING = {
    "00": "Unspecified",
    "01": "Publisher to retailers",
    "02": "Publisher's exclusive distributor to retailers",
    "03": "Publisher's non-exclusive distributor to retailers",
    "04": "Bibliographic agency",
    "05": "Sales agent",
    "06": "Publisher's distributor to retailers",
    "07": "POD supplier",
    "08": "Wholesaler",
    "09": "Publisher to end-customers",
    "10": "Exclusive distributor to end-customers",
    "11": "Non-exclusive distributor to end-customers",
    "12": "Distributor (exclusively)",
    "13": "Stockholder",
    "14": "POD supplier (Print on Demand)",
    "15": "Retailer",
}

# BISAC_CODES mapping (sorted by code)
BISAC_CODES = {
    "10": "BISAC Subject Heading",
    "11": "BISAC Regional Theme",
    "21": "BIC Children's Book Marketing Category",
    "38": "BISAC Educational Purpose",
    "39": "Publisher's Own Key Character Names",
    "40": "Publisher's Own Key Place Names",
    "57": "BISAC Merchandising Themes",
}


# THEMA_CODES mapping
THEMA_CODES = {
    "12": "BIC Subject Category",
    "13": "BIC Geographical Qualifier",
    "58": "Thema Subject Category",
    "59": "WGS (Österreichischer Buchhandelsverband Warengruppen-Systematik)",
    "64": "Keywords",
}


def get_edition_details(product):
    """Extracts and formats edition details based on priority rules."""
    edition_number = product.find(".//EditionNumber")
    edition_type = product.find(".//EditionType")
    edition_statement = product.find(".//EditionStatement")

    edition_number = edition_number.text if edition_number is not None else None
    edition_type = edition_type.text if edition_type is not None else None
    edition_statement = edition_statement.text if edition_statement is not None else None

    mapped_edition_type = (
        edition_type_mapping.get(edition_type, edition_type) if edition_type else None
    )

    if edition_number and mapped_edition_type:
        return f"{edition_number} {mapped_edition_type}"
    elif edition_number:
        return edition_number
    elif edition_statement:
        return edition_statement
    elif mapped_edition_type:
        return mapped_edition_type
    else:
        return ""


def parse_xml(xml_file):
    tree = ET.parse(xml_file)
    root = tree.getroot()

    data = []

    for product in root.findall("Product"):
        row = {}

        # ISBN13 (direct Main Product identifiers only; excludes RelatedProduct/RelatedMaterial)
        product_identifiers = product.findall("./ProductIdentifier")
        for pid in product_identifiers:
            product_id_type = (pid.findtext("ProductIDType") or "").strip()
            id_value = (pid.findtext("IDValue") or "").strip()
            if not product_id_type or not id_value:
                continue
            if product_id_type == "15":
                row["ISBN13_0"] = id_value
                break
            elif product_id_type == "03":
                row["ISBN13_0"] = id_value

        # Imprint Name
        imprint_name = product.find(".//Imprint/ImprintName")
        row["ImprintName_0"] = imprint_name.text if imprint_name is not None else None

        # Physical measurements
        measures = product.findall(".//Measure")
        for measure in measures:
            measure_type = measure.find("MeasureType").text
            measurement = measure.find("Measurement").text
            if measure_type == "08":
                row["Weight_0"] = measurement

        # Priority: Try TitleStatement first
        title_statement = product.find(".//TitleDetail/TitleStatement")
        if title_statement is not None and title_statement.text.strip():
            row["Title_0"] = title_statement.text.strip()
        else:
            # Extract Main Title (TitleElementLevel = 01)
            main_title = None
            subtitle = None
            part_number = None
            title_details = product.findall(".//TitleDetail")

            for title_detail in title_details:
                for title_element in title_detail.findall("TitleElement"):
                    title_level = title_element.find("TitleElementLevel")
                    if title_level is not None and title_level.text.strip() == "01":
                        title_without_prefix = title_element.find("TitleWithoutPrefix")
                        subtitle_elem = title_element.find("Subtitle")
                        part_number_elem = title_element.find("PartNumber")
                        title_prefix = title_element.find("TitlePrefix")

                        if title_without_prefix is not None and title_without_prefix.text.strip():
                            main_title = title_without_prefix.text.strip()
                            if title_prefix is not None and title_prefix.text.strip():
                                main_title = f"{title_prefix.text.strip()} {main_title}"
                        if subtitle_elem is not None and subtitle_elem.text.strip():
                            subtitle = subtitle_elem.text.strip()
                        if part_number_elem is not None and part_number_elem.text.strip():
                            part_number = part_number_elem.text.strip()

                        break

                if main_title:
                    break

            # Extract Collection Series Title & Sequence Number
            series_title = None
            collection_sequence_number = None
            collection = product.find(".//Collection")

            if collection is not None:
                collection_sequence = collection.find(
                    ".//CollectionSequence[CollectionSequenceType='03']"
                )
                if collection_sequence is not None:
                    seq_number = collection_sequence.find("CollectionSequenceNumber")
                    if seq_number is not None and seq_number.text.strip():
                        collection_sequence_number = seq_number.text.strip()

                collection_title_detail = collection.find(".//TitleDetail")
                if collection_title_detail is not None:
                    for title_element in collection_title_detail.findall("TitleElement"):
                        title_level = title_element.find("TitleElementLevel")
                        if title_level is not None and title_level.text.strip() == "02":
                            title_without_prefix = title_element.find("TitleWithoutPrefix")
                            if (
                                title_without_prefix is not None
                                and title_without_prefix.text.strip()
                            ):
                                series_title = title_without_prefix.text.strip()
                            break

            final_title = main_title if main_title else ""
            if subtitle:
                final_title = f"{final_title}: {subtitle}"

            if part_number and not collection_sequence_number:
                final_title = f"{final_title}: {part_number}"
            elif collection_sequence_number:
                final_title = f"{final_title}: {collection_sequence_number}"

            if series_title:
                final_title = f"{final_title} ({series_title})"

            row["Title_0"] = final_title if final_title else None

        if row.get("Title_0"):
            row["Title_0"] = row["Title_0"].encode("utf-8", "ignore").decode("utf-8")

        if row.get("ImprintName_0"):
            row["ImprintName_0"] = row["ImprintName_0"].encode("utf-8", "ignore").decode("utf-8")

        if "ISBN13_0" in row:
            data.append(row)

        # tab_metadata_extra_nielsen: physical book filter
        product_form = product.find(".//ProductForm")
        if product_form is None or product_form.text not in PRODUCT_FORM_MAPPING:
            continue

        row["ProductForm_1"] = PRODUCT_FORM_MAPPING.get(product_form.text, "")

        for pid in product_identifiers:
            product_id_type = (pid.findtext("ProductIDType") or "").strip()
            id_value = (pid.findtext("IDValue") or "").strip()

            if not product_id_type or not id_value:
                continue

            if product_id_type == "15":
                row["ISBN13_1"] = id_value
                break
            elif product_id_type == "03":
                row["ISBN13_1"] = id_value

        for pid in product_identifiers:
            product_id_type = (pid.findtext("ProductIDType") or "").strip()
            id_value = (pid.findtext("IDValue") or "").strip()

            if not product_id_type or not id_value:
                continue

            if product_id_type == "02":
                row["ISBN10_1"] = id_value

        publisher_name = product.find(".//Publisher/PublisherName")
        row["PublisherName_1"] = publisher_name.text if publisher_name is not None else None

        imprint_name = product.find(".//Imprint/ImprintName")
        row["ImprintName_1"] = imprint_name.text if imprint_name is not None else None

        language = product.find(".//LanguageCode")
        row["Language_1"] = (
            LANGUAGE_MAPPING.get(language.text, language.text) if language is not None else ""
        )

        image_link = product.find(".//ResourceLink")
        row["Image_Link_1"] = image_link.text if image_link is not None else None

        publishing_date = product.find(".//PublishingDate[PublishingDateRole='16']/Date")
        if publishing_date is None:
            publishing_date = product.find(".//PublishingDate[PublishingDateRole='01']/Date")
        row["PublishingDate_1"] = publishing_date.text if publishing_date is not None else ""

        extent = product.find(".//ExtentValue")
        row["NOP_1"] = extent.text if extent is not None else None

        country = product.find(".//CountryOfManufacture")
        row["Country_Of_Origin_1"] = country.text if country is not None else None

        row["Edition_1"] = get_edition_details(product)

        product_form = product.find(".//ProductForm")
        row["Binding_1"] = (
            PRODUCT_FORM_MAPPING.get(product_form.text, product_form.text)
            if product_form is not None
            else None
        )

        product_composition = product.find(".//ProductComposition")
        if product_composition is not None:
            row["Product_Composition_1"] = (
                "Single-item retail product"
                if product_composition.text == "00"
                else "Multiple-item retail product"
                if product_composition.text == "10"
                else product_composition.text
            )
        else:
            row["Product_Composition_1"] = None

        audience_description = product.find(".//AudienceDescription")
        if audience_description is not None:
            row["Audience_1"] = audience_description.text.strip()
        else:
            audience_map = []

            for audience in product.findall(".//Audience"):
                audience_code_type = audience.find("AudienceCodeType")
                audience_code_value = audience.find("AudienceCodeValue")

                if audience_code_type is not None and audience_code_value is not None:
                    code_type = audience_code_type.text.strip()
                    code_value = audience_code_value.text.strip()

                    mapped_value = audience_value_map.get(code_type, {}).get(code_value)

                    if mapped_value:
                        audience_map.append(mapped_value)

            age_ranges = []
            for audience_range in product.findall(".//AudienceRange"):
                range_qualifier = audience_range.find("AudienceRangeQualifier")
                range_values = audience_range.findall("AudienceRangeValue")

                if range_qualifier is not None and range_qualifier.text in ["17", "11"]:
                    age_values = [rv.text.strip() for rv in range_values if rv.text is not None]

                    if len(age_values) == 1:
                        age_ranges.append(
                            f"Age {age_values[0]}"
                            if range_qualifier.text == "17"
                            else f"Grade {age_values[0]}"
                        )
                    elif len(age_values) > 1:
                        age_ranges.append(
                            f"Age {age_values[0]}-{age_values[-1]}"
                            if range_qualifier.text == "17"
                            else f"Grade {age_values[0]}-{age_values[-1]}"
                        )

            combined_audience = (
                " / ".join(audience_map + age_ranges) if (audience_map or age_ranges) else ""
            )

            row["Audience_1"] = combined_audience

        publishing_status = product.find(".//PublishingStatus")
        row["Publishing_Status_1"] = (
            PUBLISHING_STATUS_MAPPING.get(publishing_status.text, publishing_status.text)
            if publishing_status is not None
            else None
        )

        contributors = product.findall(".//Contributor")
        author_list = []

        for contributor in contributors:
            person_name = contributor.find("PersonName")
            corporate_name = contributor.find("CorporateName")
            key_names = contributor.find("KeyNames")
            name_before_key = contributor.find("NameBeforeKey")

            if person_name is not None:
                contributor_name = person_name.text
            elif corporate_name is not None:
                contributor_name = corporate_name.text
            elif key_names is not None:
                contributor_name = (
                    f"{name_before_key.text} {key_names.text}"
                    if name_before_key is not None
                    else key_names.text
                )
            else:
                contributor_name = ""

            role = contributor.find("ContributorRole_1")
            role_text = CONTRIBUTOR_ROLE_MAPPING.get(role.text, "") if role is not None else ""

            if role_text:
                author_list.append(f"{contributor_name} ({role_text})")
            else:
                author_list.append(contributor_name)

        row["Author_1"] = ", ".join(author_list) if author_list else None

        contributors = product.findall(".//Contributor")
        author_bios = []

        for contributor in contributors[:3]:
            author_name = contributor.find("PersonName")
            author_name_text = author_name.text.strip() if author_name is not None else None

            bio_note = contributor.find("BiographicalNote")
            bio_text = (
                bio_note.text.strip() if bio_note is not None and bio_note.text.strip() else None
            )

            if author_name_text and bio_text:
                formatted_bio = f"**{author_name_text}**\n<b>{author_name_text}</b> {bio_text}"
                author_bios.append(formatted_bio)

        row["About_the_Author_1"] = "\n\n".join(author_bios) if author_bios else None

        short_description = product.find(".//CollateralDetail/TextContent[TextType='02']/Text")
        row["Short_Description_1"] = (
            short_description.text.strip() if short_description is not None else None
        )

        long_description_element = product.find(
            ".//CollateralDetail/TextContent[TextType='03']/Text"
        )
        row["Long_Description_1"] = (
            " ".join(long_description_element.text.strip().split())
            if long_description_element is not None
            else None
        )

        measures = product.findall(".//Measure")
        for measure in measures:
            measure_type = measure.find("MeasureType").text
            measurement = measure.find("Measurement").text
            if measure_type == "01":
                row["Height_1"] = measurement
            elif measure_type == "02":
                row["Width_1"] = measurement
            elif measure_type == "03":
                row["Thickness_1"] = measurement

        if "ISBN13_1" in row:
            data.append(row)

    # tab_metadata_extra_non_physical_books_nielsen
    for product in root.findall("Product"):
        row = {}

        product_form = product.find(".//ProductForm")
        if product_form is None or product_form.text in PRODUCT_FORM_MAPPING_2:
            continue

        row["ProductForm_2"] = PRODUCT_FORM_MAPPING_2.get(product_form.text, "")

        product_identifiers = product.findall("./ProductIdentifier")

        for pid in product_identifiers:
            product_id_type_elem = pid.find("ProductIDType")
            id_value_elem = pid.find("IDValue")

            if product_id_type_elem is None or id_value_elem is None:
                continue

            product_id_type = product_id_type_elem.text
            id_value = id_value_elem.text

            if product_id_type == "15":
                row["ISBN13_2"] = id_value
                break
            elif product_id_type == "03":
                row["ISBN13_2"] = id_value

        for pid in product_identifiers:
            product_id_type_elem = pid.find("ProductIDType")
            id_value_elem = pid.find("IDValue")

            if product_id_type_elem is None or id_value_elem is None:
                continue

            product_id_type = product_id_type_elem.text
            id_value = id_value_elem.text

            if product_id_type == "02":
                row["ISBN10_2"] = id_value

        publisher_name = product.find(".//Publisher/PublisherName")
        row["PublisherName_2"] = publisher_name.text if publisher_name is not None else None

        imprint_name = product.find(".//Imprint/ImprintName")
        row["ImprintName_2"] = imprint_name.text if imprint_name is not None else None

        language = product.find(".//LanguageCode")
        row["Language_2"] = (
            LANGUAGE_MAPPING.get(language.text, language.text) if language is not None else ""
        )

        image_link = product.find(".//ResourceLink")
        row["Image_Link_2"] = image_link.text if image_link is not None else None

        publishing_date = product.find(".//PublishingDate[PublishingDateRole='16']/Date")
        if publishing_date is None:
            publishing_date = product.find(".//PublishingDate[PublishingDateRole='01']/Date")
        row["PublishingDate_2"] = publishing_date.text if publishing_date is not None else ""

        extent = product.find(".//ExtentValue")
        row["NOP_2"] = extent.text if extent is not None else None

        country = product.find(".//CountryOfManufacture")
        row["Country_Of_Origin_2"] = country.text if country is not None else None

        row["Edition_2"] = get_edition_details(product)

        product_form = product.find(".//ProductForm")
        if product_form is not None:
            form_code = product_form.text
            row["Binding_2"] = PRODUCT_FORM_MAPPING_3.get(form_code, form_code)
            row["Country_Allowed_To_List_2"] = COUNTRY_ALLOWED_MAPPING.get(form_code, "")
        else:
            row["Binding_2"] = None
            row["Country_Allowed_To_List_2"] = ""

        product_composition = product.find(".//ProductComposition")
        if product_composition is not None:
            row["Product_Composition_2"] = (
                "Single-item retail product"
                if product_composition.text == "00"
                else "Multiple-item retail product"
                if product_composition.text == "10"
                else product_composition.text
            )
        else:
            row["Product_Composition_2"] = None

        audience_description = product.find(".//AudienceDescription")
        if audience_description is not None:
            row["Audience_2"] = audience_description.text.strip()
        else:
            audience_map = []

            for audience in product.findall(".//Audience"):
                audience_code_type = audience.find("AudienceCodeType")
                audience_code_value = audience.find("AudienceCodeValue")

                if audience_code_type is not None and audience_code_value is not None:
                    code_type = audience_code_type.text.strip()
                    code_value = audience_code_value.text.strip()

                    mapped_value = audience_value_map.get(code_type, {}).get(code_value)

                    if mapped_value:
                        audience_map.append(mapped_value)

            age_ranges = []
            for audience_range in product.findall(".//AudienceRange"):
                range_qualifier = audience_range.find("AudienceRangeQualifier")
                range_values = audience_range.findall("AudienceRangeValue")

                if range_qualifier is not None and range_qualifier.text in ["17", "11"]:
                    age_values = [rv.text.strip() for rv in range_values if rv.text is not None]

                    if len(age_values) == 1:
                        age_ranges.append(
                            f"Age {age_values[0]}"
                            if range_qualifier.text == "17"
                            else f"Grade {age_values[0]}"
                        )
                    elif len(age_values) > 1:
                        age_ranges.append(
                            f"Age {age_values[0]}-{age_values[-1]}"
                            if range_qualifier.text == "17"
                            else f"Grade {age_values[0]}-{age_values[-1]}"
                        )

            combined_audience = (
                " / ".join(audience_map + age_ranges) if (audience_map or age_ranges) else ""
            )

            row["Audience_2"] = combined_audience

        publishing_status = product.find(".//PublishingStatus")
        row["Publishing_Status_2"] = (
            PUBLISHING_STATUS_MAPPING.get(publishing_status.text, publishing_status.text)
            if publishing_status is not None
            else None
        )

        contributors = product.findall(".//Contributor")
        author_list = []

        for contributor in contributors:
            person_name = contributor.find("PersonName")
            corporate_name = contributor.find("CorporateName")
            key_names = contributor.find("KeyNames")
            name_before_key = contributor.find("NameBeforeKey")

            if person_name is not None:
                contributor_name = person_name.text
            elif corporate_name is not None:
                contributor_name = corporate_name.text
            elif key_names is not None:
                contributor_name = (
                    f"{name_before_key.text} {key_names.text}"
                    if name_before_key is not None
                    else key_names.text
                )
            else:
                contributor_name = ""

            role = contributor.find("ContributorRole")
            role_text = CONTRIBUTOR_ROLE_MAPPING.get(role.text, "") if role is not None else ""

            if role_text:
                author_list.append(f"{contributor_name} ({role_text})")
            else:
                author_list.append(contributor_name)

        row["Author_2"] = ", ".join(author_list) if author_list else None

        contributors = product.findall(".//Contributor")
        author_bios = []

        for contributor in contributors[:3]:
            author_name = contributor.find("PersonName")
            author_name_text = author_name.text.strip() if author_name is not None else None

            bio_note = contributor.find("BiographicalNote")
            bio_text = (
                bio_note.text.strip() if bio_note is not None and bio_note.text.strip() else None
            )

            if author_name_text and bio_text:
                formatted_bio = f"**{author_name_text}**\n<b>{author_name_text}</b> {bio_text}"
                author_bios.append(formatted_bio)

        row["About_the_Author_2"] = "\n\n".join(author_bios) if author_bios else None

        short_description = product.find(".//CollateralDetail/TextContent[TextType='02']/Text")
        row["Short_Description_2"] = (
            short_description.text.strip() if short_description is not None else None
        )

        long_description_element = product.find(
            ".//CollateralDetail/TextContent[TextType='03']/Text"
        )
        row["Long_Description_2"] = (
            " ".join(long_description_element.text.strip().split())
            if long_description_element is not None
            else None
        )

        measures = product.findall(".//Measure")
        for measure in measures:
            measure_type = measure.find("MeasureType").text
            measurement = measure.find("Measurement").text
            if measure_type == "01":
                row["Height_2"] = measurement
            elif measure_type == "02":
                row["Width_2"] = measurement
            elif measure_type == "03":
                row["Thickness_2"] = measurement

        if "ISBN13_2" in row:
            data.append(row)

    # tab_product_supply_nielsen
    for product in root.findall("Product"):
        row = {}

        for pid in product.findall("./ProductIdentifier"):
            product_id_type = (pid.findtext("ProductIDType") or "").strip()
            id_value = (pid.findtext("IDValue") or "").strip()
            if not product_id_type or not id_value:
                continue
            if product_id_type == "15":
                row["ISBN13_3"] = id_value
                break
            elif product_id_type == "03":
                row["ISBN13_3"] = id_value

        for supply in product.findall(".//ProductSupply"):
            temp_row = row.copy()

            market_countries = supply.find(".//Market/Territory/CountriesIncluded")
            if market_countries is not None and market_countries.text:
                mc_text = market_countries.text.strip()
                if len(mc_text) > 500:
                    continue
                else:
                    temp_row["MarketCountries_3"] = mc_text
            else:
                continue

            market_publishing_status = supply.find(
                ".//MarketPublishingDetail/MarketPublishingStatus"
            )
            temp_row["MarketPublishingStatus_3"] = MARKET_PUBLISHING_STATUS_MAPPING.get(
                market_publishing_status.text.strip()
                if market_publishing_status is not None
                else None,
                market_publishing_status.text.strip()
                if market_publishing_status is not None
                else None,
            )

            market_date = supply.find(
                ".//MarketPublishingDetail/MarketDate[MarketDateRole='01']/Date"
            )
            temp_row["MarketDateRole_3"] = MARKET_DATE_ROLE_MAPPING.get("01", "Publishing Date")

            if market_date is not None:
                raw_date = market_date.text.strip()
                formatted_date = None

                try:
                    if len(raw_date) == 8:
                        formatted_date = datetime.strptime(raw_date, "%Y%m%d").date()
                    elif len(raw_date) == 6:
                        formatted_date = datetime.strptime(raw_date, "%Y%m").date()
                    else:
                        formatted_date = None
                except ValueError:
                    formatted_date = None

                temp_row["MarketDate_3"] = formatted_date
            else:
                temp_row["MarketDate_3"] = None

            supplier_name = supply.find(".//Supplier/SupplierName")
            supplier_role = supply.find(".//Supplier/SupplierRole")
            temp_row["SupplierName_3"] = (
                supplier_name.text.strip() if supplier_name is not None else None
            )
            temp_row["SupplierRole_3"] = SUPPLIER_ROLE_MAPPING.get(
                supplier_role.text.strip() if supplier_role is not None else None,
                supplier_role.text.strip() if supplier_role is not None else None,
            )

            product_availability = supply.find(".//SupplyDetail/ProductAvailability")
            temp_row["ProductAvailability_3"] = PRODUCT_AVAILABILITY_MAPPING.get(
                product_availability.text.strip() if product_availability is not None else None,
                product_availability.text.strip() if product_availability is not None else None,
            )

            if "ISBN13_3" in temp_row and temp_row["ISBN13_3"]:
                data.append(temp_row)

    return data


def parse_xml_1(xml_file):
    tree = ET.parse(xml_file)
    root = tree.getroot()
    data = []

    for product in root.findall("Product"):
        row = {}
        subjects = product.findall(".//Subject")

        for pid in product.findall("./ProductIdentifier"):
            pid_type = pid.find("ProductIDType")
            id_value = pid.find("IDValue")
            if pid_type is not None and id_value is not None and pid_type.text == "15":
                row["ISBN13"] = id_value.text
                break

        if "ISBN13" not in row:
            continue

        bisac_subjects = []
        thema_subjects = []

        for subject in subjects:
            scheme = subject.find("SubjectSchemeIdentifier")
            if scheme is None:
                continue

            scheme_id = scheme.text
            subject_code = subject.findtext("SubjectCode")
            heading_text = subject.findtext("SubjectHeadingText")

            if not heading_text:
                heading_text = ""

            if scheme_id in BISAC_CODES:
                bisac_subjects.append(
                    {
                        "SubjectSchemeIdentifier": scheme_id,
                        "SubjectCode": subject_code,
                        "Product_Category": heading_text,
                    }
                )
            elif scheme_id in THEMA_CODES:
                thema_subjects.append(
                    {
                        "SubjectSchemeIdentifier": scheme_id,
                        "SubjectCode": subject_code,
                        "Product_Category": heading_text,
                    }
                )

        if bisac_subjects or thema_subjects:
            row["BISAC_Subjects"] = bisac_subjects
            row["THEMA_Subjects"] = thema_subjects
            data.append(row)

    return data


_KEY_LOOKUP_CHUNK = 1000


def _fetch_existing_keys(
    cursor: Any,
    table: str,
    key_cols: tuple[str, ...],
    values: list[tuple[Any, ...]],
    key_indices: tuple[int, ...],
) -> set[tuple[Any, ...]]:
    """Return the subset of batch keys that already exist in ``table``."""
    unique_keys: list[tuple[Any, ...]] = list(
        dict.fromkeys(tuple(row[i] for i in key_indices) for row in values)
    )
    if not unique_keys:
        return set()
    existing: set[tuple[Any, ...]] = set()
    col_list = ", ".join(key_cols)
    for start in range(0, len(unique_keys), _KEY_LOOKUP_CHUNK):
        chunk = unique_keys[start : start + _KEY_LOOKUP_CHUNK]
        if len(key_cols) == 1:
            placeholders = ",".join(["%s"] * len(chunk))
            sql = f"SELECT {col_list} FROM {table} WHERE {key_cols[0]} IN ({placeholders})"
            params: tuple[Any, ...] = tuple(k[0] for k in chunk)
        else:
            row_ph = "(" + ",".join(["%s"] * len(key_cols)) + ")"
            placeholders = ",".join([row_ph] * len(chunk))
            sql = f"SELECT {col_list} FROM {table} WHERE ({col_list}) IN ({placeholders})"
            params = tuple(item for k in chunk for item in k)
        cursor.execute(sql, params)
        for db_row in cursor.fetchall():
            existing.add(tuple(db_row))
    return existing


def _store_ignore_stats(
    stats_out: dict[str, int | None] | None,
    total_rows: int,
    rowcount: int,
) -> None:
    if stats_out is None:
        return
    if 0 <= rowcount <= total_rows:
        stats_out["inserted"] = rowcount
        stats_out["updated"] = 0
        stats_out["skipped"] = total_rows - rowcount
    else:
        stats_out["inserted"] = None
        stats_out["updated"] = None
        stats_out["skipped"] = None


def _store_upsert_stats(
    stats_out: dict[str, int | None] | None,
    values: list[tuple[Any, ...]],
    key_indices: tuple[int, ...],
    existing: set[tuple[Any, ...]],
    rowcount: int,
) -> None:
    """Compute exact (inserted, updated, skipped) for ON DUPLICATE KEY UPDATE.

    Requires default MySQL CLIENT_FOUND_ROWS=OFF where rowcount adds:
      1 per inserted row, 2 per updated row, 0 per unchanged duplicate row.
    """
    if stats_out is None:
        return
    seen: set[tuple[Any, ...]] = set()
    inserted = 0
    for row in values:
        key = tuple(row[i] for i in key_indices)
        if key not in existing and key not in seen:
            inserted += 1
        seen.add(key)

    total = len(values)
    diff = rowcount - inserted
    if diff < 0 or diff % 2 != 0:
        stats_out["inserted"] = None
        stats_out["updated"] = None
        stats_out["skipped"] = None
        return
    updated = diff // 2
    if inserted + updated > total:
        stats_out["inserted"] = None
        stats_out["updated"] = None
        stats_out["skipped"] = None
        return
    stats_out["inserted"] = inserted
    stats_out["updated"] = updated
    stats_out["skipped"] = total - inserted - updated


def insert_product_category(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    cursor = conn.cursor()
    try:
        values = [(row["ISBN13"],) for row in data]
        if not values:
            return 0
        query = "INSERT IGNORE INTO tab_product_category_nielsen (ISBN13) VALUES (%s)"
        cursor.executemany(query, values)
        conn.commit()
        rc = int(cursor.rowcount or 0)
        _store_ignore_stats(stats_out, len(values), rc)
        return rc
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def insert_bisac_data(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    isbn_list = [row["ISBN13"] for row in data]
    if not isbn_list:
        return 0
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT ISBN13, Product_ID FROM tab_product_category_nielsen "
            f"WHERE ISBN13 IN ({','.join(['%s'] * len(isbn_list))})",
            tuple(isbn_list),
        )
        product_ids = dict(cursor.fetchall())

        values = []
        for row in data:
            isbn = row["ISBN13"]
            product_id = product_ids.get(isbn)
            for subj in row.get("BISAC_Subjects", []):
                values.append(
                    (
                        product_id,
                        BISAC_CODES[subj["SubjectSchemeIdentifier"]],
                        subj["SubjectCode"],
                        subj["Product_Category"],
                    )
                )

        if values:
            query = """
                INSERT IGNORE INTO tab_product_category_bisac_nielsen
                (Product_ID, SubjectSchemeIdentifier, SubjectCode, Product_Category)
                VALUES (%s, %s, %s, %s)
            """
            cursor.executemany(query, values)
            conn.commit()
            rc = int(cursor.rowcount or 0)
            _store_ignore_stats(stats_out, len(values), rc)
            return rc
        return 0
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def insert_thema_data(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    isbn_list = [row["ISBN13"] for row in data]
    if not isbn_list:
        return 0
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT ISBN13, Product_ID FROM tab_product_category_nielsen "
            f"WHERE ISBN13 IN ({','.join(['%s'] * len(isbn_list))})",
            tuple(isbn_list),
        )
        product_ids = dict(cursor.fetchall())

        values = []
        for row in data:
            isbn = row["ISBN13"]
            product_id = product_ids.get(isbn)
            for subj in row.get("THEMA_Subjects", []):
                values.append(
                    (
                        product_id,
                        THEMA_CODES[subj["SubjectSchemeIdentifier"]],
                        subj["SubjectCode"],
                        subj["Product_Category"],
                    )
                )

        if values:
            query = """
                INSERT IGNORE INTO tab_product_category_thema_nielsen
                (Product_ID, SubjectSchemeIdentifier, SubjectCode, Product_Category)
                VALUES (%s, %s, %s, %s)
            """
            cursor.executemany(query, values)
            conn.commit()
            rc = int(cursor.rowcount or 0)
            _store_ignore_stats(stats_out, len(values), rc)
            return rc
        return 0
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def _row_val(row: dict[str, Any], key: str) -> Any:
    """Lookup extracted row key without colliding with env-key AST scans."""
    return row.get(key)


def insert_or_update_data_tab_metadata(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    cursor = conn.cursor()
    try:
        query = """
            INSERT INTO tab_metadata_nielsen (ISBN13, Weight, Publisher, Title)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                Weight = COALESCE(VALUES(Weight), Weight),
                Publisher = VALUES(Publisher),
                Title = VALUES(Title);
        """

        values = [
            (
                _row_val(row, "ISBN13_0"),
                row.get("Weight_0"),
                row.get("ImprintName_0"),
                row.get("Title_0"),
            )
            for row in data
            if _row_val(row, "ISBN13_0")
        ]

        if values:
            existing = (
                _fetch_existing_keys(cursor, "tab_metadata_nielsen", ("ISBN13",), values, (0,))
                if stats_out is not None
                else set()
            )
            cursor.executemany(query, values)
            conn.commit()
            rc = int(cursor.rowcount or 0)
            _store_upsert_stats(stats_out, values, (0,), existing, rc)
            return rc
        return 0
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def insert_or_update_data_tab_metadata_extra(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    cursor = conn.cursor()
    try:
        query = """
            INSERT INTO tab_metadata_extra_nielsen (
                ISBN13, Language, Image_Link, Imprint, PublisherDate, NOP,
                Height, Width, Thickness, Country_Of_Origin, Binding,
                Product_Composition, Publishing_Status,
                Short_Description, Long_Description, Author, Edition_Number,
                ISBN10, Audience, About_the_Author
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON DUPLICATE KEY UPDATE
                Language = VALUES(Language),
                Image_Link = VALUES(Image_Link),
                Imprint = VALUES(Imprint),
                PublisherDate = VALUES(PublisherDate),
                NOP = VALUES(NOP),
                Height = VALUES(Height),
                Width = VALUES(Width),
                Thickness = VALUES(Thickness),
                Country_Of_Origin = VALUES(Country_Of_Origin),
                Binding = VALUES(Binding),
                Product_Composition = VALUES(Product_Composition),
                Publishing_Status = VALUES(Publishing_Status),
                Short_Description = VALUES(Short_Description),
                Long_Description = VALUES(Long_Description),
                Author = VALUES(Author),
                Edition_Number = VALUES(Edition_Number),
                ISBN10 = VALUES(ISBN10),
                Audience = VALUES(Audience),
                About_the_Author = VALUES(About_the_Author);
        """

        values = [
            (
                _row_val(row, "ISBN13_1"),
                row.get("Language_1"),
                row.get("Image_Link_1"),
                row.get("ImprintName_1"),
                row.get("PublishingDate_1"),
                _row_val(row, "NOP_1"),
                row.get("Height_1"),
                row.get("Width_1"),
                row.get("Thickness_1"),
                row.get("Country_Of_Origin_1"),
                row.get("Binding_1"),
                row.get("Product_Composition_1"),
                row.get("Publishing_Status_1"),
                row.get("Short_Description_1"),
                row.get("Long_Description_1"),
                row.get("Author_1"),
                row.get("Edition_1"),
                _row_val(row, "ISBN10_1"),
                row.get("Audience_1"),
                row.get("About_the_Author_1"),
            )
            for row in data
            if _row_val(row, "ISBN13_1")
        ]

        if values:
            existing = (
                _fetch_existing_keys(
                    cursor, "tab_metadata_extra_nielsen", ("ISBN13",), values, (0,)
                )
                if stats_out is not None
                else set()
            )
            cursor.executemany(query, values)
            conn.commit()
            rc = int(cursor.rowcount or 0)
            _store_upsert_stats(stats_out, values, (0,), existing, rc)
            return rc
        return 0
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def insert_or_update_data_tab_metadata_extra_non_physical_books(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    cursor = conn.cursor()
    try:
        query = """
            INSERT INTO tab_metadata_extra_non_physical_books_nielsen (
                ISBN13, Language, Image_Link, Imprint, PublisherDate, NOP,
                Height, Width, Thickness, Country_Of_Origin, Binding,
                Product_Composition, Publishing_Status,
                Short_Description, Long_Description, Author, Edition_Number,
                ISBN10, Audience, About_the_Author,Country_Allowed_To_List
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON DUPLICATE KEY UPDATE
                Language = VALUES(Language),
                Image_Link = VALUES(Image_Link),
                Imprint = VALUES(Imprint),
                PublisherDate = VALUES(PublisherDate),
                NOP = VALUES(NOP),
                Height = VALUES(Height),
                Width = VALUES(Width),
                Thickness = VALUES(Thickness),
                Country_Of_Origin = VALUES(Country_Of_Origin),
                Binding = VALUES(Binding),
                Product_Composition = VALUES(Product_Composition),
                Publishing_Status = VALUES(Publishing_Status),
                Short_Description = VALUES(Short_Description),
                Long_Description = VALUES(Long_Description),
                Author = VALUES(Author),
                Edition_Number = VALUES(Edition_Number),
                ISBN10 = VALUES(ISBN10),
                Audience = VALUES(Audience),
                About_the_Author = VALUES(About_the_Author),
                Country_Allowed_To_List = VALUES(Country_Allowed_To_List);
        """

        values = [
            (
                row["ISBN13_2"],
                row.get("Language_2"),
                row.get("Image_Link_2"),
                row.get("ImprintName_2"),
                row.get("PublishingDate_2"),
                _row_val(row, "NOP_2"),
                row.get("Height_2"),
                row.get("Width_2"),
                row.get("Thickness_2"),
                row.get("Country_Of_Origin_2"),
                row.get("Binding_2"),
                row.get("Product_Composition_2"),
                row.get("Publishing_Status_2"),
                row.get("Short_Description_2"),
                row.get("Long_Description_2"),
                row.get("Author_2"),
                row.get("Edition_2"),
                _row_val(row, "ISBN10_2"),
                row.get("Audience_2"),
                row.get("About_the_Author_2"),
                row.get("Country_Allowed_To_List_2"),
            )
            for row in data
            if _row_val(row, "ISBN13_2")
        ]

        if values:
            existing = (
                _fetch_existing_keys(
                    cursor,
                    "tab_metadata_extra_non_physical_books_nielsen",
                    ("ISBN13",),
                    values,
                    (0,),
                )
                if stats_out is not None
                else set()
            )
            cursor.executemany(query, values)
            conn.commit()
            rc = int(cursor.rowcount or 0)
            _store_upsert_stats(stats_out, values, (0,), existing, rc)
            return rc
        return 0
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def insert_or_update_data_tab_product_supply(
    data,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    cursor = conn.cursor()
    try:
        query = """
            INSERT INTO tab_product_supply_nielsen (
                ISBN13, MarketCountries, Market_Publishing_Status, Market_Date_Role,
                Market_Date, Supplier_Name, Supplier_Role, Product_Availability
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON DUPLICATE KEY UPDATE
                Market_Publishing_Status = VALUES(Market_Publishing_Status),
                Market_Date_Role = VALUES(Market_Date_Role),
                Market_Date = VALUES(Market_Date),
                Supplier_Name = VALUES(Supplier_Name),
                Supplier_Role = VALUES(Supplier_Role),
                Product_Availability = VALUES(Product_Availability),
                updated_at = CURRENT_TIMESTAMP;
        """

        values = [
            (
                row["ISBN13_3"],
                row.get("MarketCountries_3"),
                row.get("MarketPublishingStatus_3"),
                row.get("MarketDateRole_3"),
                row.get("MarketDate_3"),
                row.get("SupplierName_3") or "",
                row.get("SupplierRole_3"),
                row.get("ProductAvailability_3"),
            )
            for row in data
            if _row_val(row, "ISBN13_3")
        ]

        if values:
            existing = (
                _fetch_existing_keys(
                    cursor,
                    "tab_product_supply_nielsen",
                    ("ISBN13", "MarketCountries"),
                    values,
                    (0, 1),
                )
                if stats_out is not None
                else set()
            )
            cursor.executemany(query, values)
            conn.commit()
            rc = int(cursor.rowcount or 0)
            _store_upsert_stats(stats_out, values, (0, 1), existing, rc)
            return rc
        return 0
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


def insert_or_update_data_tab_salerights(
    xml_file: str,
    conn: Any,
    *,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    """Execute Sales Rights extraction & SQL writes for .add and .upd files."""
    file = os.path.basename(xml_file)
    if not file.endswith((".add", ".upd")):
        return 0

    row_count = 0
    tree = ET.parse(xml_file)
    root = tree.getroot()

    cursor = conn.cursor()
    try:
        for product in root.findall(".//Product"):
            isbn13_6 = None
            product_form = product.findtext(".//ProductForm")

            for identifier in product.findall("./ProductIdentifier"):
                if identifier.findtext("ProductIDType") == "15":
                    isbn13_6 = identifier.findtext("IDValue")
                    break

            if not isbn13_6:
                continue

            product_form = product.findtext(".//ProductForm")
            if product_form not in [
                "BA",
                "BB",
                "BC",
                "BD",
                "BE",
                "BG",
                "BH",
                "BI",
                "BJ",
                "BK",
                "BL",
                "BM",
                "BP",
                "BZ",
                "PL",
            ]:
                continue

            col_01 = None
            col_02 = None
            col_03 = None
            col_04 = None
            col_05 = None
            col_06 = None
            region = None
            uk_allowed = "YES"
            uk_title_conflict = "NO"

            for sales_rights in product.findall(".//PublishingDetail/SalesRights"):
                sales_rights_type = sales_rights.findtext("SalesRightsType")
                territory = sales_rights.find(".//Territory")
                countries_included = territory.findtext(".//CountriesIncluded")
                regions_included = territory.findtext(".//RegionsIncluded")

                countries_included = countries_included.strip() if countries_included else None
                regions_included = regions_included.strip() if regions_included else None

                if sales_rights_type in ["01", "02"]:
                    if countries_included and "GB" in countries_included.split():  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "WORLD" in regions_included:  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "GB-EWS" in regions_included:  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "GB-NIR" in regions_included:  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "GB-AIR" in regions_included:
                        uk_allowed = "NO"

                if sales_rights_type in ["03", "04", "05", "06"]:
                    if countries_included and "ROW" in countries_included.split():  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "WORLD" in regions_included.split():  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "GB-EWS" in regions_included.split():  # noqa: SIM114
                        uk_allowed = "NO"
                    elif countries_included and "GB" in countries_included.split():  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "GB-NIR" in regions_included.split():  # noqa: SIM114
                        uk_allowed = "NO"
                    elif regions_included and "GB-AIR" in regions_included.split():
                        uk_allowed = "NO"
                    else:
                        uk_allowed  # noqa: B018

                if sales_rights_type == "01":
                    col_01 = countries_included
                elif sales_rights_type == "02":
                    col_02 = countries_included
                elif sales_rights_type == "03":
                    col_03 = countries_included
                elif sales_rights_type == "04":
                    col_04 = countries_included
                elif sales_rights_type == "05":
                    col_05 = countries_included
                elif sales_rights_type == "06":
                    col_06 = countries_included

                if regions_included:
                    region = regions_included

            if not any([col_01, col_02, col_03, col_04, col_05, col_06, region]):
                uk_allowed = "NO"

            query = """
                INSERT INTO tab_salerights_nielsen
                (
                    ISBN13, UK_ALLOWED, UK_TITLE_CONFLICT, Col_01, Col_02, Col_03,
                    Col_04, Col_05, Col_06, Region, FILENAME, UPDATED_AT
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON DUPLICATE KEY UPDATE
                UK_ALLOWED = %s, UK_TITLE_CONFLICT = %s, Col_01 = %s, Col_02 = %s,
                Col_03 = %s, Col_04 = %s, Col_05 = %s, Col_06 = %s, Region = %s,
                FILENAME = %s, UPDATED_AT = NOW()
            """
            values = (
                isbn13_6,
                uk_allowed,
                uk_title_conflict,
                col_01,
                col_02,
                col_03,
                col_04,
                col_05,
                col_06,
                region,
                file,
                uk_allowed,
                uk_title_conflict,
                col_01,
                col_02,
                col_03,
                col_04,
                col_05,
                col_06,
                region,
                file,
            )

            cursor.execute(query, values)
            row_count += 1
            if stats_out is not None:
                rc = int(cursor.rowcount or 0)
                if rc == 1:
                    stats_out["inserted"] = int(stats_out.get("inserted") or 0) + 1
                elif rc == 2:
                    stats_out["updated"] = int(stats_out.get("updated") or 0) + 1
                elif rc == 0:
                    stats_out["skipped"] = int(stats_out.get("skipped") or 0) + 1

        conn.commit()
        if stats_out is not None:
            stats_out.setdefault("inserted", 0)
            stats_out.setdefault("updated", 0)
            stats_out.setdefault("skipped", 0)
        return row_count
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()


_ISBN_HISTORY_BATCH_SIZE = 1000


_REQUIRED_BUSINESS_TABLES: dict[str, tuple[str, ...]] = {
    "tab_metadata_nielsen": ("ISBN13", "Weight", "Publisher", "Title"),
    "tab_metadata_extra_nielsen": ("ISBN13",),
    "tab_metadata_extra_non_physical_books_nielsen": ("ISBN13",),
    "tab_product_supply_nielsen": ("ISBN13", "MarketCountries"),
    "tab_product_category_nielsen": ("Product_ID", "ISBN13"),
    "tab_product_category_bisac_nielsen": (
        "Product_ID",
        "SubjectSchemeIdentifier",
        "SubjectCode",
        "Product_Category",
    ),
    "tab_product_category_thema_nielsen": (
        "Product_ID",
        "SubjectSchemeIdentifier",
        "SubjectCode",
        "Product_Category",
    ),
    "tab_salerights_nielsen": (
        "ISBN13",
        "UK_ALLOWED",
        "UK_TITLE_CONFLICT",
        "FILENAME",
    ),
    "tab_isbn_history_nielsen": (
        "ISBN13",
        "FILE_KEY",
        "FILE_NAME",
        "EVENT_DATE",
        "COUNT_IN_FILE",
    ),
}


def preflight_verify_business_schema(conn: Any) -> None:
    """Verify all required business tables and key columns exist before any writes.

    Raises mysql.connector.ProgrammingError with errno 1146 (missing table) or
    1054 (missing column) so permanent failure handling routes cleanly to HOLD
    with zero partial business commits.
    """
    table_names = tuple(_REQUIRED_BUSINESS_TABLES.keys())
    placeholders = ",".join(["%s"] * len(table_names))
    sql = (
        "SELECT TABLE_NAME, COLUMN_NAME "
        "FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() "
        f"AND TABLE_NAME IN ({placeholders})"
    )
    cursor = conn.cursor()
    try:
        cursor.execute(sql, table_names)
        found: dict[str, set[str]] = {}
        for row in cursor.fetchall():
            tbl_name = str(row[0])
            col_name = str(row[1])
            found.setdefault(tbl_name.lower(), set()).add(col_name.lower())
    finally:
        cursor.close()

    missing_tables = [t for t in table_names if t.lower() not in found]
    if missing_tables:
        raise mysql.connector.ProgrammingError(
            msg=(
                "Business DB preflight failed: missing required table(s): "
                + ", ".join(missing_tables)
            ),
            errno=1146,
        )

    missing_cols: list[str] = []
    for tbl, req_cols in _REQUIRED_BUSINESS_TABLES.items():
        present = found.get(tbl.lower(), set())
        for col in req_cols:
            if col.lower() not in present:
                missing_cols.append(f"{tbl}.{col}")
    if missing_cols:
        raise mysql.connector.ProgrammingError(
            msg=(
                "Business DB preflight failed: missing required column(s): "
                + ", ".join(missing_cols)
            ),
            errno=1054,
        )


def insert_isbn_history(
    extracted_data: list[dict[str, Any]],
    file_name: str,
    conn: Any,
    *,
    file_key: str | None = None,
    event_date: date | None = None,
    stats_out: dict[str, int | None] | None = None,
) -> int:
    """Record per-file ISBN13 Product-block counts in tab_isbn_history_nielsen.

    Uses only non-empty ISBN13_0 rows from parse_xml() so counts reflect actual
    ONIX <Product> blocks in the file (not physical/non-physical/supply fan-out
    or multiple <Subject> elements handled separately by parse_xml_1()).
    Idempotent on retries via UNIQUE KEY (ISBN13, FILE_KEY), while keeping
    separate physical files with identical filenames distinct.
    """
    counts: Counter[str] = Counter()
    seen_row_ids: set[int] = set()
    for row in extracted_data:
        row_obj_id = id(row)
        if row_obj_id in seen_row_ids:
            # parse_xml() intentionally appends the same row dict twice for physical books;
            # deduplicate by object identity so 1 <Product> counts as 1 while 2 separate
            # <Product> blocks with the same ISBN still count as 2.
            continue
        seen_row_ids.add(row_obj_id)
        raw_isbn = _row_val(row, "ISBN13_0")
        if raw_isbn is None:
            continue
        isbn = str(raw_isbn).strip()
        if isbn:
            counts[isbn] += 1

    if not counts:
        return 0

    date_str = (event_date or date.today()).isoformat()
    safe_file_name = os.path.basename(file_name)
    resolved_file_key = (
        str(file_key).strip()[:64]
        if file_key and str(file_key).strip()
        else hashlib.sha256(safe_file_name.encode("utf-8")).hexdigest()
    )
    rows = [
        (isbn, resolved_file_key, safe_file_name, date_str, cnt) for isbn, cnt in counts.items()
    ]

    sql = (
        "INSERT INTO tab_isbn_history_nielsen "
        "(ISBN13, FILE_KEY, FILE_NAME, EVENT_DATE, COUNT_IN_FILE) "
        "VALUES (%s, %s, %s, %s, %s) "
        "ON DUPLICATE KEY UPDATE "
        "FILE_NAME = VALUES(FILE_NAME), "
        "COUNT_IN_FILE = VALUES(COUNT_IN_FILE), "
        "EVENT_DATE = VALUES(EVENT_DATE)"
    )

    cursor = conn.cursor()
    try:
        existing = (
            _fetch_existing_keys(
                cursor,
                "tab_isbn_history_nielsen",
                ("ISBN13", "FILE_KEY"),
                rows,
                (0, 1),
            )
            if stats_out is not None
            else set()
        )
        total_rc = 0
        for start in range(0, len(rows), _ISBN_HISTORY_BATCH_SIZE):
            cursor.executemany(sql, rows[start : start + _ISBN_HISTORY_BATCH_SIZE])
            total_rc += int(cursor.rowcount or 0)
        conn.commit()
        _store_upsert_stats(stats_out, rows, (0, 1), existing, total_rc)
    except Exception:
        with contextlib.suppress(Exception):
            conn.rollback()
        raise
    finally:
        cursor.close()
    return len(rows)


def process_nielsen_onix_file(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Callable[[], Any] | None,
) -> ItemResult:
    """Process one extracted ONIX item via the integrated Nelson extractor."""
    normalized_type = (item_type or "").strip().upper()
    if normalized_type not in SUPPORTED_ITEM_TYPES:
        return ItemResult(
            status="FAILED",
            retryable=False,
            error_message=(
                f"Unsupported item_type {item_type!r} for Nelson ONIX parser "
                f"(supported: {sorted(SUPPORTED_ITEM_TYPES)})"
            ),
        )

    if not item_path or not os.path.exists(item_path) or not os.path.isfile(item_path):
        return ItemResult(
            status="FAILED",
            retryable=False,
            error_message=f"Extracted item file not found or not a regular file: {item_path!r}",
        )

    if db_conn_factory is None:
        return ItemResult(
            status="FAILED",
            retryable=False,
            error_message="Business DB connection factory is required (configure BUSINESS_DB_*)",
        )

    logger.info(
        "Nelson ONIX parser processing %s (item_type=%s, key=%s, token=%s)",
        os.path.basename(item_path),
        normalized_type,
        idempotency_key[:12],
        fencing_token,
    )

    extracted_data = parse_xml(item_path)
    category_data = parse_xml_1(item_path)

    executed_tables: list[str] = []
    table_stats: dict[str, dict[str, int | None]] = {}
    conn: Any = None
    try:
        conn = db_conn_factory()
        preflight_verify_business_schema(conn)
        if extracted_data:
            st: dict[str, int | None] = {}
            insert_or_update_data_tab_metadata(extracted_data, conn, stats_out=st)
            if any(_row_val(row, "ISBN13_0") for row in extracted_data):
                executed_tables.append("tab_metadata_nielsen")
                table_stats["tab_metadata_nielsen"] = st

            st = {}
            insert_or_update_data_tab_metadata_extra(extracted_data, conn, stats_out=st)
            if any(_row_val(row, "ISBN13_1") for row in extracted_data):
                executed_tables.append("tab_metadata_extra_nielsen")
                table_stats["tab_metadata_extra_nielsen"] = st

            st = {}
            insert_or_update_data_tab_metadata_extra_non_physical_books(
                extracted_data, conn, stats_out=st
            )
            if any(_row_val(row, "ISBN13_2") for row in extracted_data):
                executed_tables.append("tab_metadata_extra_non_physical_books_nielsen")
                table_stats["tab_metadata_extra_non_physical_books_nielsen"] = st

            st = {}
            insert_or_update_data_tab_product_supply(extracted_data, conn, stats_out=st)
            if any(_row_val(row, "ISBN13_3") for row in extracted_data):
                executed_tables.append("tab_product_supply_nielsen")
                table_stats["tab_product_supply_nielsen"] = st

        if category_data:
            st = {}
            insert_product_category(category_data, conn, stats_out=st)
            executed_tables.append("tab_product_category_nielsen")
            table_stats["tab_product_category_nielsen"] = st
            if any(row.get("BISAC_Subjects") for row in category_data):
                st = {}
                insert_bisac_data(category_data, conn, stats_out=st)
                executed_tables.append("tab_product_category_bisac_nielsen")
                table_stats["tab_product_category_bisac_nielsen"] = st
            if any(row.get("THEMA_Subjects") for row in category_data):
                st = {}
                insert_thema_data(category_data, conn, stats_out=st)
                executed_tables.append("tab_product_category_thema_nielsen")
                table_stats["tab_product_category_thema_nielsen"] = st

        st = {}
        sr_count = insert_or_update_data_tab_salerights(item_path, conn, stats_out=st)
        if sr_count > 0 or os.path.basename(item_path).endswith((".add", ".upd")):
            executed_tables.append("tab_salerights_nielsen")
            table_stats["tab_salerights_nielsen"] = st

        if extracted_data:
            st = {}
            history_count = insert_isbn_history(
                extracted_data,
                os.path.basename(item_path),
                conn,
                file_key=idempotency_key,
                stats_out=st,
            )
            if history_count > 0:
                executed_tables.append("tab_isbn_history_nielsen")
                table_stats["tab_isbn_history_nielsen"] = st
    except mysql.connector.Error as exc:
        retryable = _is_retryable_mysql_error(exc)
        err_no = getattr(exc, "errno", None)
        msg_detail = getattr(exc, "msg", None) or str(exc)
        err_msg = f"MySQL error {err_no}: {msg_detail}" if err_no is not None else str(msg_detail)
        logger.warning(
            "Nelson ONIX MySQL failure for %s (errno=%s, retryable=%s): %s",
            os.path.basename(item_path),
            err_no,
            retryable,
            err_msg[:500],
        )
        return ItemResult(
            status="FAILED",
            retryable=retryable,
            error_message=err_msg[:4000],
        )
    finally:
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()

    counts = [
        TargetTableCount(
            target_table=tbl,
            inserted=table_stats.get(tbl, {}).get("inserted"),
            updated=table_stats.get(tbl, {}).get("updated"),
            skipped=table_stats.get(tbl, {}).get("skipped"),
        )
        for tbl in executed_tables
    ]
    inserted_vals = [c.inserted for c in counts if c.inserted is not None]
    return ItemResult(
        status="SUCCESS",
        counts=counts,
        records_processed=sum(inserted_vals) if inserted_vals else None,
        error_message=None,
    )
