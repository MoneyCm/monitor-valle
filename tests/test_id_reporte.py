from src.scrapers.reports_scraper import id_reporte


def test_quita_la_consulta():
    url = "https://observatoriodeldelitovalle.co/mis-reportes/139?origen=notificacion_informe_municipal_junio_2026"
    assert id_reporte(url) == "139"


def test_sin_consulta():
    assert id_reporte("https://observatoriodeldelitovalle.co/mis-reportes/139/") == "139"


def test_caracteres_raros():
    assert "?" not in id_reporte("https://x.co/mis-reportes/a:b*c")
