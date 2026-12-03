"""Clean and convert SOEP pgen variables to appropriate data types."""

import re

import pandas as pd

from soep_preparation.utilities import month_mapping
from soep_preparation.utilities.data_manipulator import (
    apply_smallest_int_dtype,
    create_dummy,
    object_to_bool_categorical,
    object_to_float,
    object_to_int,
    object_to_str_categorical,
    replace_not_applicable_answer,
    translate_categories,
)

# `Werkstatt für behinderte Menschen` is the SGB-IX sheltered-employment institution and
# stays German (on the naming allow-list); every other label is translated to English.
_EMPLOYMENT_STATUS_EN = {
    "Ausbildung, Lehre": "In education/training",
    "Nicht erwerbstätig": "Not employed",
    "Teilzeitbeschäftigung": "Part-time employed",
    "Unregelmässig, geringfügig erwerbstät.": "Irregularly/marginally employed",
    "Voll erwerbstätig": "Full-time employed",
    "Werkstatt für behinderte Menschen (1998-2020)": (
        "Werkstatt für behinderte Menschen (1998-2020)"
    ),
    "in Kurzarbeit (2021-2023)": "On short-time work (2021-2023)",
    # V42 labels
    "Unregelmäßig, geringfügig erwerbstätig": "Irregularly/marginally employed",
    "In Kurzarbeit (2021-2023)": "On short-time work (2021-2023)",
}

# `NE` = nicht erwerbstätig (not employed); kept as the SOEP code prefix.
_LABOR_FORCE_STATUS_EN = {
    "Erwerbstätig": "Employed",
    "Erwerbstätig, aber inaktiv in den letzten 7 Tagen (seit 2000)": (
        "Employed but inactive in the last 7 days (since 1999)"
    ),
    "NE: 65 Jahre und älter": "NE: 65 years and older",
    "NE: Altersteilzeit mit Arbeitszeit Null": (
        "NE: partial retirement with zero working hours"
    ),
    "NE: Mutterschutz/Elternzeit (seit 1991)": (
        "NE: maternity/parental leave (since 1991)"
    ),
    "NE: aber bezahlte Arbeit in den letzten 7 Tagen (seit 1999)": (
        "NE: but paid work in the last 7 days (since 1999)"
    ),
    "NE: aber bezahlte Nebentätigkeit (seit 2017)": (
        "NE: but paid secondary job (since 2017)"
    ),
    "NE: aber gelegentliche Nebentätigkeit (1985-2016)": (
        "NE: but occasional secondary job (1985-2016)"
    ),
    "NE: aber regelmäßig bezahlte Nebentätigkeit (1985-2016)": (
        "NE: but regularly paid secondary job (1985-2016)"
    ),
    "NE: arbeitslos registriert": "NE: registered unemployed",
    "NE: derzeit in Ausbildung": "NE: currently in education/training",
    "NE: im Militär-/Zivildienst": "NE: in military/civilian service",
    "Nicht erwerbstätig (NE): keine weitere Angabe": (
        "Not employed (NE): no further information"
    ),
    # V42 relabels ("seit" -> "ab"; code 12 now reads "ab 1999" instead of
    # "seit 2000"). They map to the same English categories as before.
    "Erwerbstätig, aber inaktiv in den letzten 7 Tagen (ab 1999)": (
        "Employed but inactive in the last 7 days (since 1999)"
    ),
    "NE: Altersteilzeit mit Arbeitszeit null": (
        "NE: partial retirement with zero working hours"
    ),
    "NE: Mutterschutz/Elternzeit (ab 1991)": (
        "NE: maternity/parental leave (since 1991)"
    ),
    "NE: aber bezahlte Arbeit in den letzten 7 Tagen (ab 1999)": (
        "NE: but paid work in the last 7 days (since 1999)"
    ),
    "NE: aber bezahlte Nebentätigkeit (ab 2017)": (
        "NE: but paid secondary job (since 2017)"
    ),
    "NE: arbeitslos gemeldet": "NE: registered unemployed",
    "Nicht erwerbstätig (NE): keine weiteren Angabe": (
        "Not employed (NE): no further information"
    ),
}

_REASON_EMPLOYMENT_ENDED_EN = {
    "Arbeitserlaubnis nicht verlängert (seit 2019)": (
        "Work permit not renewed (since 2019)"
    ),
    "Arbeitsverhältnis befristet (1985-1998)": "Fixed-term employment (1985-1998)",
    "Arbeitsverhältnis befristet, Ausbildungsverhältnis beendet (seit 1999)": (
        "Fixed-term employment / apprenticeship ended (since 1999)"
    ),
    "Aufgabe eigenes Geschäfts": "Gave up own business",
    "Ausbildungsverhältnis beendet (1985-1998)": "Apprenticeship ended (1985-1998)",
    "Betriebsstilllegung (1991-1998, seit 2001)": (
        "Business closure (1991-1998, since 2001)"
    ),
    "Beurlaubung, Mutterschutz, Elternzeit (1991-1998, seit 2011)": (
        "Leave of absence, maternity/parental leave (1991-1998, since 2011)"
    ),
    "Beurlaubung, freigstellt (1999-2010)": "Leave of absence, released (1999-2010)",
    "Eigene Kündigung": "Own resignation",
    "Einvernehmliche Auflösung, Auflösungsvertrag (1985-1990, seit 1999)": (
        "Mutual termination / termination agreement (1985-1990, since 1999)"
    ),
    "Kündigung durch Arbeitgeber": "Dismissal by employer",
    "Sonst. inkl. Stilllegung, Rente/Pension, beurlaubt, freigestellt (1987-1990)": (
        "Other incl. closure, pension, leave, release (1987-1990)"
    ),
    "Sonst. inkl. Vorruhestand, Stilllegung, Rente/Pension, beurl., freig. (1985-1986)": (  # noqa: E501
        "Other incl. early retirement, closure, pension, leave, release (1985-1986)"
    ),
    "Sonst. inkl. einvernehm. Auflösung/Auflösungsvertrag (1991-1998)": (
        "Other incl. mutual termination/termination agreement (1991-1998)"
    ),
    "Versetzung durch Betrieb (1985-1998)": "Transfer by employer (1985-1998)",
    "Versetzung eigener Wunsch (1985-1998)": "Transfer at own request (1985-1998)",
    "Vorruhestandsregelung (1987-1998)": "Early-retirement scheme (1987-1998)",
    "in Rente, Pension gegangen (seit 1991)": (
        "Retired / went into pension (since 1991)"
    ),
    # V42 labels ("seit" -> "ab", abbreviations spelled out, typos fixed). They map to
    # the same English categories as the V41 labels above.
    "Arbeitserlaubnis nicht verlängert (ab 2019)": (
        "Work permit not renewed (since 2019)"
    ),
    "Arbeitsverhältnis befristet, Ausbildungsverhältnis beendet (ab 1999)": (
        "Fixed-term employment / apprenticeship ended (since 1999)"
    ),
    "Aufgabe des eigenen Geschäfts": "Gave up own business",
    "Betriebsstilllegung (1991-1998, ab 2001)": (
        "Business closure (1991-1998, since 2001)"
    ),
    "Beurlaubung, Mutterschutz, Elternzeit (1991-1998, ab 2011)": (
        "Leave of absence, maternity/parental leave (1991-1998, since 2011)"
    ),
    "Beurlaubung, freigestellt (1999-2010)": "Leave of absence, released (1999-2010)",
    "Einvernehmliche Auflösung, Auflösungsvertrag (1985-1990, ab 1999)": (
        "Mutual termination / termination agreement (1985-1990, since 1999)"
    ),
    "Sonstiges: inklusive Stilllegung, Rente/Pension, beurlaubt, freigestellt (1987-1990)": (  # noqa: E501
        "Other incl. closure, pension, leave, release (1987-1990)"
    ),
    "Sonstiges: inklusive Vorruhestand, Stilllegung, Rente/Pension, beurlaubt, freigestellt (1985-1986)": (  # noqa: E501
        "Other incl. early retirement, closure, pension, leave, release (1985-1986)"
    ),
    "Sonstiges: inklusive einvernehm. Auflösung/Auflösungsvertrag (1991-1998)": (
        "Other incl. mutual termination/termination agreement (1991-1998)"
    ),
    "Versetzung auf eigenen Wunsch (1985-1998)": "Transfer at own request (1985-1998)",
    "In Rente, Pension gegangen (ab 1991)": (
        "Retired / went into pension (since 1991)"
    ),
}

# German nationality labels (SOEP `pgnation`) to English. Mostly countries (older SOEP
# transliterations, e.g. Tuerkei); a few are regions/groups kept as their English term.
_FIRST_NATIONALITY_EN = {
    "Aegypten": "Egypt",
    "Afghanistan": "Afghanistan",
    "Afrika": "Africa",
    "Albanien": "Albania",
    "Algerien": "Algeria",
    "Angola": "Angola",
    "Argentinien": "Argentina",
    "Armenien": "Armenia",
    "Aserbaidschan": "Azerbaijan",
    "Australien": "Australia",
    "Bahamas": "Bahamas",
    "Bangladesch": "Bangladesh",
    "Belgien": "Belgium",
    "Benelux": "Benelux",
    "Benin": "Benin",
    "Bolivien": "Bolivia",
    "Bosnien/Herzegowina": "Bosnia/Herzegovina",
    "Botswana": "Botswana",
    "Brasilien": "Brazil",
    "Bulgarien": "Bulgaria",
    "Burkina Faso": "Burkina Faso",
    "Cap Verde": "Cape Verde",
    "Chile": "Chile",
    "China": "China",
    "Costa Rica": "Costa Rica",
    "Deutschland": "Germany",
    "Dominikanische Republik": "Dominican Republic",
    "Dänemark": "Denmark",
    "Ecuador": "Ecuador",
    "El Salvador": "El Salvador",
    "Elfenbeinkueste": "Cote d'Ivoire",
    "Eritrea": "Eritrea",
    "Estland": "Estonia",
    "Ethnische Minderheiten (z.B. Jesiden, Roma)": (
        "Ethnic minorities (e.g. Yazidis, Roma)"
    ),
    "Finnland": "Finland",
    "Frankreich": "France",
    "Gambia": "Gambia",
    "Georgien": "Georgia",
    "Ghana": "Ghana",
    "Griechenland": "Greece",
    "Grobritannien": "Great Britain",
    "Guinea": "Guinea",
    "Holland": "Netherlands",
    "Honduras": "Honduras",
    "Indien": "India",
    "Indonesien": "Indonesia",
    "Inguschetien": "Ingushetia",
    "Irak": "Iraq",
    "Iran": "Iran",
    "Irland": "Ireland",
    "Israel": "Israel",
    "Italien": "Italy",
    "Jamaika": "Jamaica",
    "Japan": "Japan",
    "Jemen": "Yemen",
    "Jordanien": "Jordan",
    "Jugoslawien/MontenegroSerbien": "Yugoslavia/Montenegro-Serbia",
    "Kabardino-Balkarien": "Kabardino-Balkaria",
    "Kambodscha": "Cambodia",
    "Kamerun": "Cameroon",
    "Kanada": "Canada",
    "Kasachstan": "Kazakhstan",
    "Kaukasus": "Caucasus",
    "Kenia": "Kenya",
    "Kirgistan": "Kyrgyzstan",
    "Kolumbien": "Colombia",
    "Kongo": "Congo",
    "Korea": "Korea",
    "Kosovo": "Kosovo",
    "Kosovo-Albaner": "Kosovo Albanians",
    "Kroatien": "Croatia",
    "Kuba": "Cuba",
    "Kurdistan": "Kurdistan",
    "Lettland": "Latvia",
    "Libanon": "Lebanon",
    "Libyen": "Libya",
    "Litauen": "Lithuania",
    "Luxemburg": "Luxembourg",
    "Madagaskar": "Madagascar",
    "Makedonien": "Macedonia",
    "Malaysia": "Malaysia",
    "Mali": "Mali",
    "Marokko": "Morocco",
    "Mauritius": "Mauritius",
    "Mexiko": "Mexico",
    "Mocambique": "Mozambique",
    "Moldawien": "Moldova",
    "Mongolei": "Mongolia",
    "Montenegro": "Montenegro",
    "Myanmar": "Myanmar",
    "Namibia": "Namibia",
    "Nepal": "Nepal",
    "Neuseeland": "New Zealand",
    "Nicaragua": "Nicaragua",
    "Niger": "Niger",
    "Nigeria": "Nigeria",
    "Norwegen": "Norway",
    "Oesterreich": "Austria",
    "Pakistan": "Pakistan",
    "Palstina": "Palestine",
    "Paraquay": "Paraguay",
    "Peru": "Peru",
    "Philippinen": "Philippines",
    "Polen": "Poland",
    "Portugal": "Portugal",
    "Ruanda": "Rwanda",
    "Rumänien": "Romania",
    "Russland": "Russia",
    "Sambia": "Zambia",
    "Samoa": "Samoa",
    "Saudi Arabien": "Saudi Arabia",
    "Schweden": "Sweden",
    "Schweiz": "Switzerland",
    "Senegal": "Senegal",
    "Serbien": "Serbia",
    "Seychellen": "Seychelles",
    "Sierra Leone": "Sierra Leone",
    "Simbabwe": "Zimbabwe",
    "Singapur": "Singapore",
    "Slowakei": "Slovakia",
    "Slowenien": "Slovenia",
    "Somalia": "Somalia",
    "Spanien": "Spain",
    "Sri Lanka": "Sri Lanka",
    "St. Lucia": "St. Lucia",
    "Staatenlos": "Stateless",
    "Sudan": "Sudan",
    "Suedafrika": "South Africa",
    "Syrien": "Syria",
    "Tadschikistan": "Tajikistan",
    "Taiwan": "Taiwan",
    "Tansania": "Tanzania",
    "Thailand": "Thailand",
    "Togo": "Togo",
    "Tschad": "Chad",
    "Tschechien": "Czechia",
    "Tschetschenien": "Chechnya",
    "Tuerkei": "Turkey",
    "Tunesien": "Tunisia",
    "Turkmenistan": "Turkmenistan",
    "USA": "United States",
    "Uganda": "Uganda",
    "Ukraine": "Ukraine",
    "Ungarn": "Hungary",
    "Uruguay": "Uruguay",
    "Usbekistan": "Uzbekistan",
    "Venezuela": "Venezuela",
    "Vietnam": "Vietnam",
    "Weissruland": "Belarus",
    "Belarus": "Belarus",  # V42 label
    "Äthiopien": "Ethiopia",
}


# German labels of the ISO-3166 numeric nationality (SOEP `pgnationiso3n`, after
# stripping the `[code]` prefix) to English. SOEP v42 provides `pgnation` only up to
# 2020; from 2021 on the nationality is published in this coding only. English labels
# follow the SOEP codebook, aligned with `_FIRST_NATIONALITY_EN` where both name the
# same country.
_FIRST_NATIONALITY_ISO3N_EN = {
    "Afghanistan": "Afghanistan",
    "Albanien": "Albania",
    "Algerien": "Algeria",
    "Amerikanisch-Samoa": "American Samoa",
    "Amerikanische Jungferninseln": "US Virgin Islands",
    "Andorra": "Andorra",
    "Angola": "Angola",
    "Anguilla": "Anguilla",
    "Antarktis": "Antarctica",
    "Antigua und Barbuda": "Antigua and Barbuda",
    "Argentinien": "Argentina",
    "Armenien": "Armenia",
    "Aruba": "Aruba",
    "Aserbaidschan": "Azerbaijan",
    "Australien": "Australia",
    "Bahamas": "Bahamas",
    "Bahrain": "Bahrain",
    "Bangladesch": "Bangladesh",
    "Barbados": "Barbados",
    "Belarus": "Belarus",
    "Belgien": "Belgium",
    "Belize": "Belize",
    "Benin": "Benin",
    "Bermuda": "Bermuda",
    "Bhutan": "Bhutan",
    "Bolivien": "Bolivia",
    "Bonaire, Saba, St. Eustatius": "Bonaire, Saba, St. Eustatius",
    "Bosnien und Herzegowina": "Bosnia and Herzegovina",
    "Botsuana": "Botswana",
    "Bouvetinsel": "Bouvet Island",
    "Brasilien": "Brazil",
    "Britische Jungferninseln": "British Virgin Islands",
    "Britisches Territorium im Indischen Ozean": "British Indian Ocean Territory",
    "Brunei Darussalam": "Brunei Darussalam",
    "Bulgarien": "Bulgaria",
    "Burkina Faso": "Burkina Faso",
    "Burundi": "Burundi",
    "Cabo Verde": "Cape Verde",
    "Chile": "Chile",
    "China": "China",
    "Cookinseln": "Cook Islands",
    "Costa Rica": "Costa Rica",
    "Curaçao": "Curacao",
    "Côte d’Ivoire": "Cote d'Ivoire",
    "Deutschland": "Germany",
    "Dominica": "Dominica",
    "Dominikanische Republik": "Dominican Republic",
    "Dschibuti": "Djibouti",
    "Dänemark": "Denmark",
    "Ecuador": "Ecuador",
    "El Salvador": "El Salvador",
    "Eritrea": "Eritrea",
    "Estland": "Estonia",
    "Eswatini": "Eswatini",
    "Falklandinseln": "Falkland Islands",
    "Fidschi": "Fiji",
    "Finnland": "Finland",
    "Frankreich": "France",
    "Französisch-Guayana": "French Guiana",
    "Französisch-Polynesien": "French Polynesia",
    "Französische Süd- und Antarktisgebiete": "French Southern and Antarctic Lands",
    "Färöer": "Faroe Islands",
    "Gabun": "Gabon",
    "Gambia": "Gambia",
    "Georgien": "Georgia",
    "Ghana": "Ghana",
    "Gibraltar": "Gibraltar",
    "Grenada": "Grenada",
    "Griechenland": "Greece",
    "Grönland": "Greenland",
    "Guadeloupe": "Guadeloupe",
    "Guam": "Guam",
    "Guatemala": "Guatemala",
    "Guernsey": "Guernsey",
    "Guinea": "Guinea",
    "Guinea-Bissau": "Guinea-Bissau",
    "Guyana": "Guyana",
    "Haiti": "Haiti",
    "Heard und McDonaldinseln": "Heard Island and McDonald Islands",
    "Honduras": "Honduras",
    "Hongkong": "Hong Kong",
    "Indien": "India",
    "Indonesien": "Indonesia",
    "Insel Man": "Isle of Man",
    "Irak": "Iraq",
    "Iran": "Iran",
    "Irland": "Ireland",
    "Island": "Iceland",
    "Israel": "Israel",
    "Italien": "Italy",
    "Jamaika": "Jamaica",
    "Japan": "Japan",
    "Jemen": "Yemen",
    "Jersey": "Jersey",
    "Jordanien": "Jordan",
    "Kaimaninseln": "Cayman Islands",
    "Kambodscha": "Cambodia",
    "Kamerun": "Cameroon",
    "Kanada": "Canada",
    "Kasachstan": "Kazakhstan",
    "Katar": "Qatar",
    "Kenia": "Kenya",
    "Kirgisistan": "Kyrgyzstan",
    "Kiribati": "Kiribati",
    "Kleinere Amerikanische Überseeinseln": "United States Minor Outlying Islands",
    "Kokosinseln": "Cocos Islands",
    "Kolumbien": "Colombia",
    "Komoren": "Comoros",
    "Kongo": "Congo",
    "Kongo, Demokratische Republik": "Congo, Democratic Republic",
    "Korea, Demokratische Volksrepublik": "North Korea",
    "Korea, Republik": "South Korea",
    "Kosovo": "Kosovo",
    "Kroatien": "Croatia",
    "Kuba": "Cuba",
    "Kuwait": "Kuwait",
    "Laos": "Laos",
    "Lesotho": "Lesotho",
    "Lettland": "Latvia",
    "Libanon": "Lebanon",
    "Liberia": "Liberia",
    "Libyen": "Libya",
    "Liechtenstein": "Liechtenstein",
    "Litauen": "Lithuania",
    "Luxemburg": "Luxembourg",
    "Macau": "Macau",
    "Madagaskar": "Madagascar",
    "Malawi": "Malawi",
    "Malaysia": "Malaysia",
    "Malediven": "Maldives",
    "Mali": "Mali",
    "Malta": "Malta",
    "Marokko": "Morocco",
    "Marshallinseln": "Marshall Islands",
    "Martinique": "Martinique",
    "Mauretanien": "Mauritania",
    "Mauritius": "Mauritius",
    "Mayotte": "Mayotte",
    "Mexiko": "Mexico",
    "Mikronesien": "Micronesia",
    "Moldau": "Moldova",
    "Monaco": "Monaco",
    "Mongolei": "Mongolia",
    "Montenegro": "Montenegro",
    "Montserrat": "Montserrat",
    "Mosambik": "Mozambique",
    "Myanmar": "Myanmar",
    "Namibia": "Namibia",
    "Nauru": "Nauru",
    "Nepal": "Nepal",
    "Neukaledonien": "New Caledonia",
    "Neuseeland": "New Zealand",
    "Nicaragua": "Nicaragua",
    "Nicht in Länderliste geführtes Gebiet": "Area not listed in the country list",
    "Niederlande": "Netherlands",
    "Niger": "Niger",
    "Nigeria": "Nigeria",
    "Niue": "Niue",
    "Nordmazedonien": "North Macedonia",
    "Norfolkinsel": "Norfolk Island",
    "Norwegen": "Norway",
    "Nördliche Marianen": "Northern Mariana Islands",
    "Oman": "Oman",
    "Pakistan": "Pakistan",
    "Palau": "Palau",
    "Palästina": "Palestine",
    "Panama": "Panama",
    "Papua-Neuguinea": "Papua New Guinea",
    "Paraguay": "Paraguay",
    "Peru": "Peru",
    "Philippinen": "Philippines",
    "Pitcairninseln": "Pitcairn Islands",
    "Polen": "Poland",
    "Portugal": "Portugal",
    "Puerto Rico": "Puerto Rico",
    "Ruanda": "Rwanda",
    "Rumänien": "Romania",
    "Russische Föderation": "Russia",
    "Réunion": "Reunion",
    "Salomonen": "Solomon Islands",
    "Sambia": "Zambia",
    "Samoa": "Samoa",
    "San Marino": "San Marino",
    "Saudi-Arabien": "Saudi Arabia",
    "Schweden": "Sweden",
    "Schweiz": "Switzerland",
    "Senegal": "Senegal",
    "Serbien": "Serbia",
    "Seychellen": "Seychelles",
    "Sierra Leone": "Sierra Leone",
    "Simbabwe": "Zimbabwe",
    "Singapur": "Singapore",
    "Slowakei": "Slovakia",
    "Slowenien": "Slovenia",
    "Somalia": "Somalia",
    "Spanien": "Spain",
    "Sri Lanka": "Sri Lanka",
    "St. Barthélemy": "St. Barthelemy",
    "St. Helena, Ascension und Tristan da Cunha": (
        "St. Helena, Ascension and Tristan da Cunha"
    ),
    "St. Kitts und Nevis": "St. Kitts and Nevis",
    "St. Lucia": "St. Lucia",
    "St. Martin (französischer Teil)": "St. Martin (French part)",
    "St. Martin (niederländischer Teil)": "St. Martin (Dutch part)",
    "St. Pierre und Miquelon": "St. Pierre and Miquelon",
    "St. Vincent und die Grenadinen": "St. Vincent and the Grenadines",
    "staatenlos": "Stateless",
    "Sudan": "Sudan",
    "Suriname": "Suriname",
    "Svalbard und Jan Mayen": "Svalbard and Jan Mayen",
    "Syrien": "Syria",
    "São Tomé und Príncipe": "Sao Tome and Principe",
    "Südafrika": "South Africa",
    "Südgeorgien und die südlichen Sandwichinseln": (
        "South Georgia and the South Sandwich Islands"
    ),
    "Südsudan": "South Sudan",
    "Tadschikistan": "Tajikistan",
    "Taiwan": "Taiwan",
    "Tansania": "Tanzania",
    "Thailand": "Thailand",
    "Timor-Leste": "Timor-Leste",
    "Togo": "Togo",
    "Tokelau": "Tokelau",
    "Tonga": "Tonga",
    "Trinidad und Tobago": "Trinidad and Tobago",
    "Tschad": "Chad",
    "Tschechien": "Czechia",
    "Tunesien": "Tunisia",
    "Turkmenistan": "Turkmenistan",
    "Turks- und Caicosinseln": "Turks and Caicos Islands",
    "Tuvalu": "Tuvalu",
    "Türkei": "Turkey",
    "Uganda": "Uganda",
    "Ukraine": "Ukraine",
    "Ungarn": "Hungary",
    "Uruguay": "Uruguay",
    "Usbekistan": "Uzbekistan",
    "Vanuatu": "Vanuatu",
    "Vatikanstadt": "Vatican City",
    "Venezuela": "Venezuela",
    "Vereinigte Arabische Emirate": "United Arab Emirates",
    "Vereinigte Staaten": "United States",
    "Vereinigtes Königreich": "United Kingdom",
    "Vietnam": "Vietnam",
    "Wallis und Futuna": "Wallis and Futuna",
    "Weihnachtsinsel": "Christmas Island",
    "Westsahara": "Western Sahara",
    "Zentralafrikanische Republik": "Central African Republic",
    "Zypern": "Cyprus",
    "Ägypten": "Egypt",
    "Äquatorialguinea": "Equatorial Guinea",
    "Äthiopien": "Ethiopia",
    "Åland": "Aland Islands",
    "Österreich": "Austria",
}


def _education(
    casmin: pd.Series,
    isced: pd.Series,
) -> pd.Series:
    """Transform education variable to three levels."""
    out = casmin.combine_first(isced).map(
        {
            "in school": "PRIMARY_AND_LOWER_SECONDARY",
            "inadequately completed": "PRIMARY_AND_LOWER_SECONDARY",
            "general elementary school": "PRIMARY_AND_LOWER_SECONDARY",
            "basic vocational qualification": "PRIMARY_AND_LOWER_SECONDARY",
            "intermediate vocational": "UPPER_SECONDARY",
            "intermediate general qualification": "UPPER_SECONDARY",
            "general maturity certificate": "UPPER_SECONDARY",
            "vocational maturity certificate": "UPPER_SECONDARY",
            "lower tertiary education": "TERTIARY",
            "higher tertiary education": "TERTIARY",
            "Primary education": "PRIMARY_AND_LOWER_SECONDARY",
            "Lower secondary education": "PRIMARY_AND_LOWER_SECONDARY",
            "Upper secondary education": "UPPER_SECONDARY",
            "Post-secondary non-tertiary education": "UPPER_SECONDARY",
            "Short-cycle tertiary education": "UPPER_SECONDARY",
            "Bachelor s or equivalent level": "TERTIARY",
            "Master s or equivalent level": "TERTIARY",
            "Doctoral or equivalent level": "TERTIARY",
        },
    )
    cat_type = pd.CategoricalDtype(
        categories=pd.Series(
            ["PRIMARY_AND_LOWER_SECONDARY", "UPPER_SECONDARY", "TERTIARY"],
        ).astype("string[pyarrow]"),
        ordered=True,
    )
    return out.astype(cat_type)


def _fail_if_expected_categories_absent(
    series: pd.Series,
    expected: list[str],
) -> None:
    """Fail if any expected category label is absent from the series' categories.

    Guards the hardcoded `isin` label lists against silent SOEP relabelling: a renamed
    category would otherwise drop out of the match with no error.

    Args:
        series: A categorical Series to check.
        expected: Category labels that must all be present.

    Raises:
        ValueError: If any label in `expected` is not among the series' categories.
    """
    missing = sorted(set(expected) - set(series.cat.categories))
    if missing:
        msg = (
            f"Expected occupation categories absent from the data: {missing}. "
            "SOEP may have relabelled them; update the hardcoded list."
        )
        raise ValueError(msg)


def _first_nationality(nation: pd.Series, nation_iso3n: pd.Series) -> pd.Series:
    """Combine the ISO-3N nationality with the legacy SOEP nationality coding.

    SOEP v42 provides `pgnation` (SOEP country list) only up to 2020; from 2021 on the
    nationality is available only as `pgnationiso3n`. The ISO-3N value is used where
    present and the legacy value fills the remaining gaps. The legacy coding has
    multiple categories for ['Kurdistan', 'Malaysia', 'Montenegro'], which the
    translation reduces into one category each.

    Args:
        nation: The raw `pgnation` Series.
        nation_iso3n: The raw `pgnationiso3n` Series.

    Returns:
        The English first nationality as a categorical Series.
    """
    iso3n = translate_categories(
        object_to_str_categorical(nation_iso3n), _FIRST_NATIONALITY_ISO3N_EN
    ).astype("string[pyarrow]")
    legacy = translate_categories(
        object_to_str_categorical(nation), _FIRST_NATIONALITY_EN
    ).astype("string[pyarrow]")
    combined = iso3n.combine_first(legacy).astype("string[pyarrow]")
    categories = pd.Series(sorted(combined.dropna().unique()), dtype="string[pyarrow]")
    return combined.astype(pd.CategoricalDtype(categories=categories, ordered=False))


def _in_education(
    employment: pd.Series,
    occupation: pd.Series,
) -> pd.Series:
    in_education = [
        "Auszubildende (1984-1999)",
        "Auszubildende, gewerblich-technisch (ab 2000)",
        "Auszubildende, kaufmännisch (ab 2000)",
        "NE: in Ausbildung, inkl. Weiterbildung, Berufsausbildung, Lehre",
        "Volontär*innen, Praktikant*innen",
    ]
    _fail_if_expected_categories_absent(series=occupation, expected=in_education)
    out = create_dummy(series=employment, value_for_comparison="In education/training")
    # Set in_education to missing if out of the labor force -- could mean anything.
    out = out.where(employment != "Not employed", pd.NA)
    return out.fillna(
        create_dummy(
            series=occupation, value_for_comparison=in_education, comparison_type="isin"
        )
    )


def _self_employed_occupations(
    occupation: pd.Series,
) -> list:
    """Occupation names that indicate self employment."""
    occupation_names = list(occupation.dropna().unique())
    # Case-insensitive: the labels read "Freiberuflich Tätige ...", "Selbstständige
    # ...", and V42 contains the SOEP typo "Selbssttändige".
    occupations_of_interest = re.compile(
        r"freiberuf|selb[st]*(ä|ae)ndig", re.IGNORECASE
    )
    return [
        name
        for name in occupation_names
        if occupations_of_interest.search(name) is not None
    ]


def _weekly_working_hours_fill_non_working(
    working_hours: pd.Series,
    employment_status: pd.Series,
) -> pd.Series:
    out = object_to_float(working_hours)
    return out.where(employment_status != "Not employed", 0)


def _fail_if_value_outside_window(
    flag: pd.Series,
    in_window: pd.Series,
    label: str,
) -> None:
    """Fail if a windowed indicator is ever positive outside its collection window."""
    outside_window = flag.fillna(value=False) & ~in_window
    if outside_window.any():
        msg = (
            f"{label!r} is coded for observations outside its assumed collection "
            "window, so the masking window is wrong."
        )
        raise ValueError(msg)


def clean(raw_data: pd.DataFrame) -> pd.DataFrame:
    """Create cleaned variables from the pgen module.

    Args:
        raw_data: The raw pgen data.

    Returns:
        The processed pgen data.
    """
    out = pd.DataFrame()

    out["hh_id_original"] = apply_smallest_int_dtype(raw_data["cid"])
    out["hh_id"] = apply_smallest_int_dtype(raw_data["hid"])
    out["p_id"] = apply_smallest_int_dtype(raw_data["pid"])
    out["survey_year"] = apply_smallest_int_dtype(raw_data["syear"])

    out["month_interview"] = object_to_int(
        series=raw_data["imonth"],
        renaming=month_mapping.de,
    )
    out["education_isced_97"] = object_to_str_categorical(
        raw_data["pgisced97"],
        renaming={
            "general elemantary": "general elementary",  # codespell:ignore elemantary
            "higher education": "higher education",
            "higher vocational": "higher vocational",
            "in school": "in school",
            "inadequately": "inadequately",
            "middle vocational": "middle vocational",
            "vocational + Abi": "vocational + Abi",
        },
    )
    out["education_isced"] = object_to_str_categorical(raw_data["pgisced11"])
    out["education_isced_cat"] = apply_smallest_int_dtype(
        out["education_isced"].cat.codes
    )
    out["education_casmin"] = object_to_str_categorical(
        series=raw_data["pgcasmin"],
        nr_identifiers=2,
    )
    out["education_casmin_cat"] = apply_smallest_int_dtype(
        out["education_casmin"].cat.codes
    )
    out["highest_education"] = _education(
        casmin=out["education_casmin"],
        isced=out["education_isced"],
    )

    # individual current status
    out["first_nationality"] = _first_nationality(
        nation=raw_data["pgnation"], nation_iso3n=raw_data["pgnationiso3n"]
    )
    out["german"] = create_dummy(
        series=out["first_nationality"], value_for_comparison="Germany"
    )
    out["refugee_status"] = object_to_str_categorical(raw_data["pgstatus_refu"])
    out["marital_status"] = object_to_str_categorical(raw_data["pgfamstd"])
    out["labor_force_status"] = translate_categories(
        object_to_str_categorical(raw_data["pglfs"]), _LABOR_FORCE_STATUS_EN
    )
    out["occupation_status"] = object_to_str_categorical(raw_data["pgstib"])
    out["employment_status"] = translate_categories(
        object_to_str_categorical(raw_data["pgemplst"]), _EMPLOYMENT_STATUS_EN
    )
    out["total_full_time_working_experience"] = object_to_float(raw_data["pgexpft"])
    out["total_part_time_working_experience"] = object_to_float(raw_data["pgexppt"])
    out["total_unemployment_experience"] = object_to_float(raw_data["pgexpue"])
    out["tenure"] = object_to_float(raw_data["pgerwzeit"])
    out["retired"] = create_dummy(
        series=out["occupation_status"], value_for_comparison="NE: in Rentenbezug"
    )
    out["in_education"] = _in_education(
        employment=out["employment_status"],
        occupation=out["occupation_status"],
    )
    out["self_employed"] = create_dummy(
        series=out["occupation_status"],
        value_for_comparison=_self_employed_occupations(out["occupation_status"]),
        comparison_type="isin",
    )
    out["military"] = create_dummy(
        series=out["occupation_status"],
        value_for_comparison="NE: im Militär-/Zivildienst",
    )

    out["employed"] = (
        create_dummy(
            series=out["employment_status"],
            value_for_comparison="Not employed",
            comparison_type="neq",
        )
    ) & (~out["in_education"])

    out["not_employed"] = create_dummy(
        series=out["employment_status"],
        value_for_comparison="Not employed",
    )
    out["registered_unemployed"] = create_dummy(
        series=out["occupation_status"],
        value_for_comparison="NE: arbeitslos gemeldet",
    )
    out["employed_full_time"] = create_dummy(
        series=out["employment_status"], value_for_comparison="Full-time employed"
    )
    out["employed_part_time"] = create_dummy(
        series=out["employment_status"], value_for_comparison="Part-time employed"
    )
    out["irregularly_or_marginally_employed"] = create_dummy(
        series=out["employment_status"],
        value_for_comparison="Irregularly/marginally employed",
    )
    # The sheltered-workshop response option existed in pgemplst only from 1998 to
    # 2020 (per the SOEP category label). Outside that window the distinction was not
    # collected, so the indicator is NA there rather than a misleading False. Fail
    # closed if the data ever carries a positive outside that window: the masking
    # assumption would then be wrong and silently erasing those rows is unsafe.
    is_sheltered_workshop = create_dummy(
        series=out["employment_status"],
        value_for_comparison="Werkstatt für behinderte Menschen (1998-2020)",
    )
    in_window = out["survey_year"].between(1998, 2020)
    _fail_if_value_outside_window(
        flag=is_sheltered_workshop,
        in_window=in_window,
        label="Werkstatt für behinderte Menschen (1998-2020)",
    )
    out["werkstatt_für_behinderte"] = is_sheltered_workshop.where(
        in_window, other=pd.NA
    )
    out["civil_servant"] = create_dummy(
        series=out["occupation_status"],
        value_for_comparison="Beamt*innen",
        comparison_type="startswith",
    )
    out["mutterschutz_elternzeit"] = create_dummy(
        series=out["labor_force_status"],
        value_for_comparison="NE: maternity/parental leave (since 1991)",
    )

    # individual work information
    out["gross_labor_income_previous_month_m"] = object_to_float(
        replace_not_applicable_answer(series=raw_data["pglabgro"], value=0)
    )
    out["net_labor_income_previous_month_m"] = object_to_float(
        replace_not_applicable_answer(series=raw_data["pglabnet"], value=0)
    )
    out["actual_working_hours_w"] = _weekly_working_hours_fill_non_working(
        working_hours=raw_data["pgtatzeit"],
        employment_status=out["employment_status"],
    )
    out["contractual_working_hours_w"] = _weekly_working_hours_fill_non_working(
        working_hours=raw_data["pgvebzeit"],
        employment_status=out["employment_status"],
    )
    out["in_public_service"] = object_to_bool_categorical(
        series=raw_data["pgoeffd"],
        renaming={"[2] nein": False, "[1] ja": True, "[2] Nein": False, "[1] Ja": True},
        ordered=True,
    )
    out["firm_size"] = object_to_str_categorical(raw_data["pgallbet"])
    out["firm_size_detailed_but_inconsistent_categories"] = object_to_str_categorical(
        raw_data["pgbetr"].replace(
            {-5: "[-5] in Fragebogenversion nicht enthalten"},
        ),
    )
    out["employment_ended_reason_pgen"] = translate_categories(
        object_to_str_categorical(raw_data["pgjobend"]),
        _REASON_EMPLOYMENT_ENDED_EN,
    )

    return out
