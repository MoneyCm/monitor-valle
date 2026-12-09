from types import SimpleNamespace

from src.scrapers.auth import AuthManager


def _manager():
    m = AuthManager()
    base = "https://www.observatoriodeldelitovalle.co"
    m.settings = SimpleNamespace(
        obs_url=base,
        obs_login_url=f"{base}/login",
        obs_alcalde_url=f"{base}/alcalde",
        obs_reports_url=f"{base}/mis-reportes",
    )
    return m


def test_sigue_el_dominio_sin_www():
    m = _manager()
    m._seguir_dominio("https://observatoriodeldelitovalle.co/home")
    assert m.settings.obs_url == "https://observatoriodeldelitovalle.co"
    assert m.settings.obs_alcalde_url == "https://observatoriodeldelitovalle.co/alcalde"
    assert m.settings.obs_reports_url == "https://observatoriodeldelitovalle.co/mis-reportes"


def test_mismo_dominio_no_cambia():
    m = _manager()
    m._seguir_dominio("https://www.observatoriodeldelitovalle.co/home")
    assert m.settings.obs_alcalde_url == "https://www.observatoriodeldelitovalle.co/alcalde"
