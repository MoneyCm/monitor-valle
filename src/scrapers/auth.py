"""Gestor de autenticacion para el portal del Observatorio del Delito Valle.

Maneja login, sesion y cookies usando Playwright con reintentos automaticos.
"""
from typing import Optional
from urllib.parse import urlsplit
from playwright.async_api import async_playwright, Browser, BrowserContext, Page
from src.core.config import settings
from src.core.logging_config import logger
from tenacity import retry, wait_exponential, stop_after_attempt

class AuthManager:
    """Gestiona login y estado de autenticacion para el portal del Observatorio."""
    
    def __init__(self):
        self.settings = settings
        self.context: Optional[BrowserContext] = None
        self.page: Optional[Page] = None
        self.browser: Optional[Browser] = None

    @retry(
        wait=wait_exponential(multiplier=1, min=4, max=10),
        stop=stop_after_attempt(3),
        reraise=True
    )
    async def login(self, playwright_manager=None) -> Page:
        """Realiza el login y retorna una instancia de pagina con la sesion activa."""
        
        # Si no se proporciona instancia de playwright, crear una
        if playwright_manager is None:
            if not getattr(self, '_pw', None):
                self._pw = await async_playwright().start()
            playwright_manager = self._pw
            
        self.browser = await playwright_manager.chromium.launch(
            headless=self.settings.obs_headless,
        )
        self.context = await self.browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
        )
        self.page = await self.context.new_page()
        
        stage = "abrir la pagina de login"
        try:
            logger.info(f"Intentando login en {self.settings.obs_login_url}")
            await self.page.goto(self.settings.obs_login_url, timeout=self.settings.obs_timeout, wait_until="domcontentloaded")
            stage = "encontrar el campo de correo"
            await self.page.fill("#email", self.settings.obs_user)
            stage = "encontrar el campo de contrasena"
            await self.page.fill("#password", self.settings.obs_password)
            stage = "pulsar el boton de login"
            await self.page.get_by_role("button", name="Iniciar sesión", exact=True).click()
            stage = "esperar la redireccion despues del login"
            await self.page.wait_for_url(lambda url: urlsplit(url).path.rstrip("/") != "/login", timeout=self.settings.obs_timeout)
            if "/login" not in self.page.url:
                 logger.info(f"Login exitoso! Redirigido a: {self.page.url}")
                 self._seguir_dominio(self.page.url)
                 return self.page
            raise RuntimeError("Login fallido. No se produjo la navegacion esperada.")
        except Exception as e:
            # No guardar capturas ni contenido: pueden contener credenciales o datos privados.
            logger.error(f"Login fallo al {stage}: {type(e).__name__}: {str(e)}")
            await self.browser.close()
            self.browser = self.context = self.page = None
            raise

    def _seguir_dominio(self, url_actual: str) -> None:
        """Usa el dominio al que redirigio el portal tras el login.

        La sesion queda en ese dominio: si el portal pasa de www.observatoriodeldelitovalle.co
        a observatoriodeldelitovalle.co (o al reves), navegar al otro muestra de nuevo el login.
        """
        destino = urlsplit(url_actual)
        if not destino.scheme or not destino.netloc:
            return
        nuevo = f"{destino.scheme}://{destino.netloc}"
        for campo in ("obs_url", "obs_login_url", "obs_alcalde_url", "obs_reports_url"):
            actual = getattr(self.settings, campo)
            partes = urlsplit(actual)
            viejo = f"{partes.scheme}://{partes.netloc}"
            if viejo != nuevo:
                setattr(self.settings, campo, nuevo + actual[len(viejo):])
                logger.info(f"{campo}: el portal usa {nuevo}; se ajusta {actual} -> {getattr(self.settings, campo)}")

    async def get_auth_headers(self) -> dict:
        """Extrae cookies/tokens para uso potencial con httpx en consumo directo de API."""
        if not self.context:
            return {}
        cookies = await self.context.cookies()
        cookie_str = "; ".join([f"{c['name']}={c['value']}" for c in cookies])
        return {"Cookie": cookie_str}

    async def close(self):
        """Libera recursos del navegador."""
        if self.browser:
            await self.browser.close()
            self.browser = self.context = self.page = None
        if hasattr(self, '_pw') and self._pw:
            await self._pw.stop()
            self._pw = None

