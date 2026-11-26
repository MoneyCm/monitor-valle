import datetime

from src.scrapers.looker_scraper import anios_a_capturar


def test_desde_2020_hasta_el_anio_en_curso():
    assert anios_a_capturar(datetime.date(2026, 11, 26), 2020) == ["2020", "2021", "2022", "2023", "2024", "2025", "2026"]


def test_incluye_el_anio_nuevo_en_enero():
    assert anios_a_capturar(datetime.date(2027, 1, 5)) == ["2024", "2025", "2026", "2027"]


def test_variable_de_entorno(monkeypatch):
    monkeypatch.setenv("OBS_PRIMER_ANIO", "2023")
    assert anios_a_capturar(datetime.date(2026, 3, 1)) == ["2023", "2024", "2025", "2026"]
    monkeypatch.setenv("OBS_PRIMER_ANIO", "no-es-numero")
    assert anios_a_capturar(datetime.date(2026, 3, 1))[0] == "2024"
