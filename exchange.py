"""BingX (futuros perpetuos USDT) y cuenta simulada en papel.

Las dos clases ofrecen lo mismo, así el bot se comporta igual en los dos modos.
Las órdenes NUNCA se reintentan a ciegas."""
import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import time
import uuid
from decimal import Decimal
from urllib.parse import quote, urlencode

import aiohttp
from yarl import URL

import config as C

log = logging.getLogger("exchange")

MINUTOS = {"1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "2h": 120, "4h": 240}
PUBLICA = "https://open-api.bingx.com"
COMISION = 0.0005   # taker, por lado
DESLIZ = 0.0002     # solo papel: deslizamiento supuesto en cada ejecución a mercado
ORDEN = "/openApi/swap/v2/trade/order"


class ErrorBingX(Exception):
    """BingX ha rechazado la petición (no se ha ejecutado)."""


class Desconocido(Exception):
    """No se sabe si la petición llegó a ejecutarse: hay que comprobarlo."""


def numero(x):
    """Texto decimal sin notación científica (1.5e-05 -> 0.000015)."""
    t = format(Decimal(repr(float(x))), "f")
    return t.rstrip("0").rstrip(".") if "." in t else t


def carpeta_datos():
    """DATA_DIR; si no se ha puesto, el Volume de Railway si lo hay."""
    d = C.DATA_DIR
    if d == "." and os.getenv("RAILWAY_VOLUME_MOUNT_PATH"):
        d = os.environ["RAILWAY_VOLUME_MOUNT_PATH"]
    os.makedirs(d, exist_ok=True)
    return d


def leer_json(ruta, defecto):
    try:
        with open(ruta, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return defecto


def guardar_json(ruta, datos):
    with open(ruta + ".tmp", "w", encoding="utf-8") as f:
        json.dump(datos, f)
    os.replace(ruta + ".tmp", ruta)


class Limitador:
    def __init__(self, por_segundo):
        self.paso = 1 / por_segundo
        self.siguiente = 0.0

    async def esperar(self):
        ahora = time.monotonic()
        turno = max(ahora, self.siguiente)
        self.siguiente = turno + self.paso
        await asyncio.sleep(turno - ahora)


class Mercado:
    """Datos públicos de BingX: no necesitan clave."""

    def __init__(self, sesion):
        self.s = sesion
        self.url_datos = PUBLICA if "vst" in C.BASE_URL else C.BASE_URL
        self.limite = Limitador(C.RPS)
        self.contratos = {}

    def ahora(self):
        return int(time.time() * 1000)

    async def publico(self, ruta, params=None):
        error = None
        for intento in range(3):
            await self.limite.esperar()
            try:
                async with self.s.get(self.url_datos + ruta, params=params) as r:
                    d = await r.json(content_type=None)
                if r.status == 200 and isinstance(d, dict) and d.get("code") == 0:
                    return d["data"]
                d = d if isinstance(d, dict) else {}
                error = f"HTTP {r.status}, code {d.get('code')}: {d.get('msg')}"
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                error = type(e).__name__
            await asyncio.sleep(2 ** intento)
        raise ErrorBingX(f"{ruta}: {error}")

    async def simbolos(self):
        contratos = await self.publico("/openApi/swap/v2/quote/contracts")
        self.contratos = {x["symbol"]: x for x in contratos}
        lista = [x["symbol"] for x in contratos
                 if x["symbol"].endswith("-USDT") and str(x.get("status")) == "1"
                 and str(x.get("apiStateOpen", "true")).lower() == "true"]
        if C.SOLO_CRIPTO:  # los contratos NC* son acciones, índices, divisas y materias primas
            lista = [s for s in lista if not s.startswith("NC")]
        if C.MIN_VOL_24H > 0:
            tickers = await self.publico("/openApi/swap/v2/quote/ticker")
            liquidos = {t["symbol"] for t in tickers if float(t.get("quoteVolume") or 0) >= C.MIN_VOL_24H}
            lista = [s for s in lista if s in liquidos]
        return lista

    async def klines(self, simbolo, intervalo, limite, desde=None):
        """Velas, de antigua a reciente, incluida la que aún se está formando."""
        # BingX da como mucho 1440 velas en 1m y 1000 en 5m
        p = {"symbol": simbolo, "interval": intervalo, "limit": min(limite, 1440 if intervalo == "1m" else 1000)}
        if desde:
            p["startTime"] = int(desde)
        datos = await self.publico("/openApi/swap/v3/quote/klines", p)
        return sorted(({"time": int(k["time"]),
                        **{c: float(k[c]) for c in ("open", "high", "low", "close", "volume")}}
                       for k in datos), key=lambda k: k["time"])

    async def velas(self, simbolo):
        """Solo velas CERRADAS de C.TF."""
        dur = MINUTOS[C.TF] * 60_000
        k = await self.klines(simbolo, C.TF, C.VENTANA)
        ahora = self.ahora()
        return [v for v in k if v["time"] + dur <= ahora]

    async def indice(self, simbolo):
        d = await self.publico("/openApi/swap/v2/quote/premiumIndex", {"symbol": simbolo})
        return d[0] if isinstance(d, list) else d

    async def precio(self, simbolo):
        return float((await self.indice(simbolo))["markPrice"])

    async def funding(self, simbolo):
        return float((await self.indice(simbolo)).get("lastFundingRate") or 0)

    def redondear_precio(self, simbolo, p):
        c = self.contratos.get(simbolo)
        return round(p, int(c["pricePrecision"])) if c else p

    def redondear_cantidad(self, simbolo, q):
        c = self.contratos.get(simbolo)
        if not c:
            return q
        f = 10 ** int(c["quantityPrecision"])
        return math.floor(q * f + 1e-7) / f

    def minimos(self, simbolo):
        c = self.contratos.get(simbolo, {})
        return float(c.get("tradeMinQuantity") or 0), float(c.get("tradeMinUSDT") or 0)


class BingX(Mercado):
    """Cuenta real (o VST de práctica si BINGX_URL es https://open-api-vst.bingx.com)."""

    def __init__(self, sesion):
        super().__init__(sesion)
        self.url = C.BASE_URL
        self.activo = "VST" if "vst" in C.BASE_URL else "USDT"
        self.limite_privado = Limitador(C.RPS)
        self.hedge = True

    def firmar(self, params):
        p = {**params, "recvWindow": 5000, "timestamp": int(time.time() * 1000)}
        p = {k: numero(v) if isinstance(v, float) else str(v) for k, v in p.items()}
        orden = sorted(p)
        crudo = "&".join(f"{k}={p[k]}" for k in orden)
        firma = hmac.new(C.API_SECRET.encode(), crudo.encode(), hashlib.sha256).hexdigest()
        return urlencode([(k, p[k]) for k in orden] + [("signature", firma)], quote_via=quote)

    async def privado(self, metodo, ruta, **params):
        intentos = 3 if metodo == "GET" else 1
        for intento in range(intentos):
            await self.limite_privado.esperar()
            # todo va en la URL, también en POST: en el cuerpo fallaba la firma del stopLoss
            url = URL(f"{self.url}{ruta}?{self.firmar(params)}", encoded=True)
            try:
                async with self.s.request(metodo, url, headers={"X-BX-APIKEY": C.API_KEY}) as r:
                    d = await r.json(content_type=None)
                    estado = r.status
                if estado >= 500 or not isinstance(d, dict) or "code" not in d:
                    raise ValueError(f"HTTP {estado}")
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                if intento + 1 < intentos:
                    await asyncio.sleep(2 ** intento)
                    continue
                raise Desconocido(f"{metodo} {ruta}: {type(e).__name__}") from None
            if d["code"] != 0:
                raise ErrorBingX(f"{d['code']} {d.get('msg')}")
            return d.get("data")

    async def iniciar(self):
        d = await self.privado("GET", "/openApi/swap/v1/positionSide/dual")
        self.hedge = str(d.get("dualSidePosition")).lower() == "true"
        capital, _ = await self.capital()
        if capital <= 0:
            raise SystemExit(f"No hay saldo {self.activo} en la cuenta de futuros perpetuos")
        log.info("Cuenta BingX en modo %s · %.2f %s", "Hedge" if self.hedge else "One-way", capital, self.activo)

    async def capital(self):
        for a in await self.privado("GET", "/openApi/swap/v3/user/balance") or []:
            if a.get("asset") == self.activo:
                return float(a["equity"]), float(a["availableMargin"])
        return 0.0, 0.0

    async def posiciones(self):
        d = await self.privado("GET", "/openApi/swap/v2/user/positions") or []
        # en One-way solo hay una posición por moneda, así que el lado no se compara
        return [dict(simbolo=p["symbol"], lado=p.get("positionSide") if self.hedge else None,
                     cantidad=abs(float(p["positionAmt"])), entrada=float(p.get("avgPrice") or 0))
                for p in d if float(p.get("positionAmt") or 0) != 0]

    def _lados(self, lado, cerrar):
        p = {"side": "BUY" if (lado == "LONG") != cerrar else "SELL",
             "positionSide": lado if self.hedge else "BOTH"}
        if cerrar and not self.hedge:
            p["reduceOnly"] = "true"  # que nunca abra una posición al revés
        return p

    async def preparar(self, simbolo, lado):
        try:
            await self.privado("POST", "/openApi/swap/v2/trade/marginType", symbol=simbolo, marginType="ISOLATED")
        except ErrorBingX as e:
            log.warning("%s margen aislado: %s", simbolo, e)
        # si falla el apalancamiento NO se abre: podría quedar la liquidación antes que el stop
        await self.privado("POST", "/openApi/swap/v2/trade/leverage", symbol=simbolo,
                           side=lado if self.hedge else "BOTH", leverage=C.APALANCAMIENTO)

    async def abrir(self, simbolo, lado, cantidad, stop):
        sl = f'{{"type":"STOP_MARKET","stopPrice":{numero(stop)},"workingType":"MARK_PRICE"}}'
        await self.privado("POST", ORDEN, symbol=simbolo, type="MARKET", quantity=cantidad,
                           clientOrderId="trap" + uuid.uuid4().hex[:20], stopLoss=sl,
                           **self._lados(lado, False))

    async def stops(self, simbolo, lado):
        d = await self.privado("GET", "/openApi/swap/v2/trade/openOrders", symbol=simbolo)
        cierre = self._lados(lado, True)["side"]
        return [dict(id=str(o["orderId"]), precio=float(o.get("stopPrice") or 0))
                for o in (d or {}).get("orders", [])
                if o.get("type") in ("STOP_MARKET", "STOP") and o.get("side", cierre) == cierre
                and (not self.hedge or o.get("positionSide") == lado)]

    async def poner_stop(self, simbolo, lado, cantidad, stop):
        await self.privado("POST", ORDEN, symbol=simbolo, type="STOP_MARKET", quantity=cantidad,
                           stopPrice=stop, workingType="MARK_PRICE", **self._lados(lado, True))

    async def cancelar(self, simbolo, ident):
        await self.privado("DELETE", ORDEN, symbol=simbolo, orderId=ident)

    async def cerrar(self, simbolo, lado, cantidad):
        """Cierra a mercado. Devuelve el precio medio de ejecución, o None si no se sabe."""
        d = await self.privado("POST", ORDEN, symbol=simbolo, type="MARKET", quantity=cantidad,
                               **self._lados(lado, True))
        return await self.precio_ejecucion(simbolo, ((d or {}).get("order") or {}).get("orderId"))

    async def precio_ejecucion(self, simbolo, ident):
        if not ident:
            return None
        try:
            d = await self.privado("GET", ORDEN, symbol=simbolo, orderId=ident)
            return float((d.get("order") or d).get("avgPrice") or 0) or None
        except (ErrorBingX, Desconocido, AttributeError, ValueError):
            return None


class Papel(Mercado):
    """Cuenta simulada con precios reales de BingX. No necesita claves ni envía órdenes."""

    def __init__(self, sesion):
        super().__init__(sesion)
        self.fichero = os.path.join(carpeta_datos(), "papel.json")
        self.c = leer_json(self.fichero, {"saldo": C.PAPEL_CAPITAL, "pos": {}, "stops": {},
                                          "cierres": {}, "n": 0})

    def _guardar(self):
        for viejo in list(self.c["cierres"])[:-50]:
            del self.c["cierres"][viejo]
        guardar_json(self.fichero, self.c)

    async def iniciar(self):
        log.info("Modo papel · saldo simulado %.2f USDT", self.c["saldo"])

    async def capital(self):
        total, margen = self.c["saldo"], 0.0
        for s, p in list(self.c["pos"].items()):
            signo = 1 if p["lado"] == "LONG" else -1
            total += (await self.precio(s) - p["entrada"]) * p["cantidad"] * signo
            margen += p["cantidad"] * p["entrada"] / C.APALANCAMIENTO
        return total, max(total - margen, 0.0)

    async def posiciones(self):
        await self._saltar_stops()
        return [dict(simbolo=s, lado=p["lado"], cantidad=p["cantidad"], entrada=p["entrada"])
                for s, p in self.c["pos"].items()]

    async def _saltar_stops(self):
        """Ejecuta los stops que el precio haya tocado desde la última comprobación."""
        for ident, st in list(self.c["stops"].items()):
            s = st["simbolo"]
            p = self.c["pos"].get(s)
            if not p or p["lado"] != st["lado"] or ident not in self.c["stops"]:
                continue
            largo = p["lado"] == "LONG"
            actual = await self.precio(s)
            ejecucion = None
            # velas de 1 min posteriores a la colocación del stop: no se escapan las mechas
            for v in await self.klines(s, "1m", 1440, max(st["desde"], st.get("visto", 0))):
                if v["time"] >= st["desde"] and ((v["low"] <= st["precio"]) if largo else (v["high"] >= st["precio"])):
                    ejecucion = min(v["open"], st["precio"]) if largo else max(v["open"], st["precio"])
                    break
            if ejecucion is None and ((actual <= st["precio"]) if largo else (actual >= st["precio"])):
                ejecucion = actual
            if ejecucion is None:
                st["visto"] = self.ahora() // 60_000 * 60_000
                continue
            ejecucion *= 1 - DESLIZ if largo else 1 + DESLIZ
            self._reducir(s, p["cantidad"], ejecucion)
            self.c["cierres"][ident] = ejecucion
            del self.c["stops"][ident]
        self._guardar()

    def _reducir(self, simbolo, cantidad, precio):
        p = self.c["pos"][simbolo]
        q = min(cantidad, p["cantidad"])
        signo = 1 if p["lado"] == "LONG" else -1
        self.c["saldo"] += (precio - p["entrada"]) * q * signo - precio * q * COMISION
        p["cantidad"] = round(p["cantidad"] - q, 10)
        if p["cantidad"] <= q * 1e-9:
            del self.c["pos"][simbolo]

    async def preparar(self, simbolo, lado):
        pass

    async def abrir(self, simbolo, lado, cantidad, stop):
        precio = await self.precio(simbolo) * (1 + DESLIZ if lado == "LONG" else 1 - DESLIZ)
        self.c["saldo"] -= precio * cantidad * COMISION
        self.c["pos"][simbolo] = dict(lado=lado, cantidad=cantidad, entrada=precio)
        await self.poner_stop(simbolo, lado, cantidad, stop)

    async def stops(self, simbolo, lado):
        return [dict(id=i, precio=s["precio"]) for i, s in self.c["stops"].items()
                if s["simbolo"] == simbolo and s["lado"] == lado]

    async def poner_stop(self, simbolo, lado, cantidad, stop):
        self.c["n"] += 1
        self.c["stops"][f"p{self.c['n']}"] = dict(simbolo=simbolo, lado=lado, precio=stop, desde=self.ahora())
        self._guardar()

    async def cancelar(self, simbolo, ident):
        self.c["stops"].pop(ident, None)
        self._guardar()

    async def cerrar(self, simbolo, lado, cantidad):
        if simbolo not in self.c["pos"]:
            raise ErrorBingX(f"{simbolo}: no hay posición")
        precio = await self.precio(simbolo) * (1 - DESLIZ if lado == "LONG" else 1 + DESLIZ)
        self._reducir(simbolo, cantidad, precio)
        self._guardar()
        return precio

    async def precio_ejecucion(self, simbolo, ident):
        return self.c["cierres"].get(ident)
