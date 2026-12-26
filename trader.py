"""Abre, protege y cierra las operaciones.

Salidas, al cierre de cada vela de 5 min (dentro de la vela solo actúa el stop):
parcial en la base (nunca antes de N riesgos) y stop a break even, trailing,
agotamiento en la banda contraria, sin avance y límite de velas."""
import asyncio
import csv
import logging
import os
from datetime import datetime, timezone

import config as C
from estrategia import niveles
from exchange import COMISION, Desconocido, ErrorBingX, carpeta_datos, guardar_json, leer_json

log = logging.getLogger("trader")
FALLOS = (ErrorBingX, Desconocido)


def signo(lado):
    return 1 if lado == "LONG" else -1


def fmt(x):
    return f"{x:.10f}".rstrip("0").rstrip(".") if abs(x) < 1 else f"{x:.6g}" if abs(x) < 1000 else f"{x:.2f}"


def decidir(pos, vela, niv):
    """Reglas de salida con una vela CERRADA. Actualiza pos y devuelve
    (hacer_parcial, motivo_de_cierre_o_None)."""
    s = signo(pos["lado"])
    a_favor = max if s == 1 else min          # el stop y el extremo solo mejoran
    c = vela["close"]
    pos["velas"] += 1
    pos["extremo"] = a_favor(pos["extremo"], vela["high"] if s == 1 else vela["low"])
    banda = niv["sup"] if s == 1 else niv["inf"]
    if (vela["high"] >= banda) if s == 1 else (vela["low"] <= banda):
        pos["en_banda"] = True
    parcial = False
    if not pos["parcial"]:
        nivel = a_favor(pos["entrada"] + s * pos["tp1_r"] * pos["r"], niv["base"])
        if s * (c - nivel) >= 0:
            pos["parcial"] = parcial = True
            pos["stop"] = a_favor(pos["stop"], pos["entrada"] * (1 + s * 2 * COMISION))
    if pos["en_banda"] and s * (c - vela["open"]) < 0 and s * (banda - c) > 0:
        return parcial, "agotamiento"
    if pos["parcial"] or pos["en_banda"]:
        k = C.TRAIL_ATR_EXTREMO if pos["en_banda"] else C.TRAIL_ATR
        pos["stop"] = a_favor(pos["stop"], pos["extremo"] - s * k * niv["atr"])
        if s * (c - pos["stop"]) <= 0:
            return parcial, "stop dinámico"
    if not pos["parcial"]:
        if pos["sin_avance"] and pos["velas"] >= pos["sin_avance"] \
                and s * (pos["extremo"] - pos["entrada"]) < C.SIN_AVANCE_R * pos["r"]:
            return parcial, "sin avance"
        if pos["max_velas"] and pos["velas"] >= pos["max_velas"]:
            return parcial, "tiempo máximo"
    return parcial, None


class Trader:
    def __init__(self, ex, avisar):
        self.ex, self.avisar = ex, avisar
        self.lock = asyncio.Lock()
        modo = "real" if C.REAL else "papel"
        carpeta = carpeta_datos()
        self.fichero = os.path.join(carpeta, f"trader_{modo}.json")
        self.diario = os.path.join(carpeta, f"operaciones_{modo}.csv")
        self.e = leer_json(self.fichero, {})
        for clave, valor in (("pos", {}), ("pausa", False), ("pausa_hasta", 0), ("racha", 0), ("dia", {}),
                             ("enfriar", {}), ("senales", {}), ("total", {"n": 0, "gan": 0, "r": 0.0, "usdt": 0.0})):
            self.e.setdefault(clave, valor)

    @property
    def pos(self):
        return self.e["pos"]

    def guardar(self):
        guardar_json(self.fichero, self.e)

    @staticmethod
    def buscar(abiertas, simbolo, lado):
        return next((p for p in abiertas if p["simbolo"] == simbolo and p["lado"] in (lado, None)), None)

    async def nuevo_dia(self):
        hoy = datetime.fromtimestamp(self.ex.ahora() / 1000, timezone.utc).strftime("%Y-%m-%d")
        if self.e["dia"].get("fecha") != hoy:
            capital, _ = await self.ex.capital()
            self.e["dia"] = {"fecha": hoy, "capital": capital, "entradas": 0}
            self.guardar()

    async def iniciar(self):
        await self.ex.iniciar()
        async with self.lock:
            await self.nuevo_dia()
            abiertas = await self.ex.posiciones()
            for simbolo, pos in list(self.pos.items()):
                await self.revisar(simbolo, pos, abiertas, "cerrada con el bot apagado")
            ajenas = [p["simbolo"] for p in abiertas if p["simbolo"] not in self.pos]
            if ajenas:
                await self.avisar("⚠️ Posiciones que el bot NO gestiona (revisa su stop): " + ", ".join(ajenas))
        volumen = os.getenv("RAILWAY_VOLUME_MOUNT_PATH")
        if os.getenv("RAILWAY_ENVIRONMENT_NAME") and (
                not volumen or not os.path.abspath(self.fichero).startswith(os.path.abspath(volumen) + os.sep)):
            await self.avisar("⚠️ El estado no se guarda en un Volume y se perderá al redesplegar. "
                              "Pon DATA_DIR igual a la ruta del Volume (p. ej. /data).")

    # ---------- entrada ----------
    async def abrir(self, simbolo, x):
        async with self.lock:
            try:
                await self._abrir(simbolo, x)
            except Exception as err:
                log.exception("Abriendo %s", simbolo)
                await self.avisar(f"⚠️ {simbolo}: fallo al abrir ({err}). Comprueba la posición y su stop.")

    async def _abrir(self, simbolo, x):
        e, lado, s = self.e, x["lado"], signo(x["lado"])
        if simbolo in self.pos or e["senales"].get(simbolo) == x["time"]:
            return
        await self.nuevo_dia()
        ahora = self.ex.ahora()
        if e["pausa"] or ahora < e["pausa_hasta"]:
            motivo = "en pausa"
        elif ahora < e["enfriar"].get(simbolo, 0):
            motivo = "enfriamiento"
        elif C.MAX_OPS_DIA and e["dia"]["entradas"] >= C.MAX_OPS_DIA:
            motivo = "tope de entradas del día"
        elif len(self.pos) >= C.MAX_POSICIONES:
            motivo = "máximo de posiciones"
        elif sum(p["lado"] == lado for p in self.pos.values()) >= C.MAX_MISMO_LADO:
            motivo = "máximo de posiciones en el mismo lado"
        else:
            motivo = None
        if motivo:
            return log.info("%s %s no se opera: %s", simbolo, lado, motivo)

        if any(p["simbolo"] == simbolo for p in await self.ex.posiciones()):
            return log.info("%s no se opera: ya tiene una posición en BingX", simbolo)
        capital, libre = await self.ex.capital()
        inicio = e["dia"]["capital"]
        if capital - inicio <= -inicio * C.MAX_PERDIDA_DIA_PCT / 100:
            return log.info("%s no se opera: pérdida máxima del día alcanzada", simbolo)
        if C.FUNDING_MAX and s * await self.ex.funding(simbolo) * 100 > C.FUNDING_MAX:
            return log.info("%s no se opera: funding en contra", simbolo)
        p = await self.ex.precio(simbolo)
        if abs(p / x["entrada"] - 1) * 100 > C.MAX_DESLIZAMIENTO_PCT:
            return log.info("%s no se opera: el precio ya se ha movido", simbolo)
        stop = self.ex.redondear_precio(simbolo, x["stop"])
        riesgo = s * (p - stop)
        if riesgo <= 0 or riesgo / p > 0.6 / C.APALANCAMIENTO:
            return log.info("%s no se opera: stop ya superado o demasiado lejos", simbolo)
        cantidad = min(capital * C.RIESGO_PCT / 100 / (riesgo + 2 * COMISION * p), C.MAX_NOCIONAL / p)
        cantidad = self.ex.redondear_cantidad(simbolo, cantidad)
        minimo, minimo_usdt = self.ex.minimos(simbolo)
        if cantidad <= 0 or cantidad < minimo or cantidad * p < minimo_usdt:
            return await self.avisar(f"ℹ️ {simbolo}: no se opera, el tamaño queda bajo el mínimo de BingX "
                                     f"(sube MAX_NOCIONAL_USDT, el capital o RIESGO_PCT)")
        if cantidad * p / C.APALANCAMIENTO > libre * 0.9:
            return await self.avisar(f"ℹ️ {simbolo}: no se opera, falta margen libre")

        e["senales"][simbolo] = x["time"]
        self.guardar()
        await self.ex.preparar(simbolo, lado)
        try:
            await self.ex.abrir(simbolo, lado, cantidad, stop)
        except ErrorBingX as err:
            return await self.avisar(f"⚠️ {simbolo}: BingX rechazó la orden: {err}")
        except Desconocido:
            await self.avisar(f"⚠️ {simbolo}: BingX no confirmó la orden; la compruebo")
        real = None
        for _ in range(5):
            try:
                real = self.buscar(await self.ex.posiciones(), simbolo, lado)
            except FALLOS as err:
                log.warning("Confirmando %s: %s", simbolo, err)
            if real:
                break
            await asyncio.sleep(1)

        reglas = C.reglas(x)
        entrada = (real and real["entrada"]) or p
        cantidad = real["cantidad"] if real else cantidad
        pos = dict(lado=lado, estrategia=reglas["estrategia"], tp1_r=reglas["tp1_r"],
                   sin_avance=reglas["sin_avance"], max_velas=reglas["max_velas"],
                   entrada=entrada, stop=stop, stop_inicial=stop, r=abs(entrada - stop),
                   cantidad=cantidad, inicial=cantidad, extremo=entrada, en_banda=False, parcial=False,
                   velas=0, ultima_vela=x["time"], abierta=self.ex.ahora(), confirmada=bool(real),
                   pnl=-entrada * cantidad * COMISION, pendiente=False, ids=[])
        self.pos[simbolo] = pos
        e["dia"]["entradas"] += 1
        self.guardar()
        perdida = cantidad * (pos["r"] + COMISION * (entrada + stop))
        await self.avisar(f"{'🟢 LONG' if s == 1 else '🔴 SHORT'} {simbolo} · {reglas['estrategia']}\n"
                          f"Entrada {fmt(entrada)} · stop {fmt(stop)} ({pos['r'] / entrada * 100:.2f}%)\n"
                          f"Tamaño {cantidad * entrada:.1f} USDT · si salta el stop ≈ -{perdida:.2f} USDT (con comisiones)"
                          + ("" if real else "\n⚠️ Sin confirmar todavía"))
        if real:
            await self.asegurar(simbolo, pos, esperar=True)

    # ---------- stops y cierres ----------
    async def quitar(self, simbolo, ident):
        try:
            await self.ex.cancelar(simbolo, ident)
        except FALLOS as err:
            log.warning("No se pudo cancelar el stop %s de %s: %s", ident, simbolo, err)

    async def asegurar(self, simbolo, pos, esperar=False):
        """Toda posición tiene su stop en el exchange. Si no se puede poner, se cierra."""
        ordenes = await self.ex.stops(simbolo, pos["lado"])
        for _ in range(3 if esperar else 0):   # el stop enviado con la entrada tarda en aparecer
            if ordenes:
                break
            await asyncio.sleep(1)
            ordenes = await self.ex.stops(simbolo, pos["lado"])
        if not ordenes and self.ex.ahora() - pos.get("sin_ver", 0) < 300_000:
            return
        if not ordenes:
            if signo(pos["lado"]) * (await self.ex.precio(simbolo) - pos["stop"]) <= 0:
                return await self.cerrar(simbolo, "precio más allá del stop")
            try:
                await self.ex.poner_stop(simbolo, pos["lado"], pos["cantidad"], pos["stop"])
            except FALLOS as err:
                if not await self.ex.stops(simbolo, pos["lado"]):
                    await self.avisar(f"🚨 {simbolo}: no se pudo poner el stop ({err}); cierro la posición")
                    return await self.cerrar(simbolo, "sin stop")
            ordenes = await self.ex.stops(simbolo, pos["lado"])
            if not ordenes:
                pos["sin_ver"] = self.ex.ahora()
                await self.avisar(f"⚠️ {simbolo}: BingX aceptó el stop pero no lo veo en la lista. Compruébalo.")
        pos["ids"] = [o["id"] for o in ordenes]
        self.guardar()

    async def mover_stop(self, simbolo, pos):
        """Pone el stop nuevo antes de quitar el viejo: nunca queda sin protección."""
        if signo(pos["lado"]) * (await self.ex.precio(simbolo) - pos["stop"]) <= 0:
            return await self.cerrar(simbolo, "stop dinámico")
        viejos = await self.ex.stops(simbolo, pos["lado"])
        nivel = self.ex.redondear_precio(simbolo, pos["stop"])
        try:
            await self.ex.poner_stop(simbolo, pos["lado"], pos["cantidad"], nivel)
        except ErrorBingX:
            for o in viejos:       # BingX puede no admitir dos stops a la vez
                await self.quitar(simbolo, o["id"])
            viejos = []
            try:
                await self.ex.poner_stop(simbolo, pos["lado"], pos["cantidad"], nivel)
            except FALLOS:
                return await self.asegurar(simbolo, pos)
        for o in viejos:
            await self.quitar(simbolo, o["id"])
        pos["pendiente"] = False
        pos["ids"] = [o["id"] for o in await self.ex.stops(simbolo, pos["lado"])]
        self.guardar()

    async def parcial(self, simbolo, pos, precio_vela):
        q = self.ex.redondear_cantidad(simbolo, pos["cantidad"] * C.PARCIAL_PCT / 100)
        if q <= 0 or q < self.ex.minimos(simbolo)[0] or q >= pos["cantidad"]:
            return await self.avisar(f"ℹ️ {simbolo}: posición demasiado pequeña para la parcial; "
                                     f"stop a {fmt(pos['stop'])}")
        try:
            precio = await self.ex.cerrar(simbolo, pos["lado"], q) or precio_vela
        except FALLOS as err:
            return await self.avisar(f"⚠️ {simbolo}: no se pudo hacer la parcial ({err})")
        pos["pnl"] += signo(pos["lado"]) * (precio - pos["entrada"]) * q - precio * q * COMISION
        pos["cantidad"] = self.ex.redondear_cantidad(simbolo, pos["cantidad"] - q)
        pos["pendiente"] = True   # el stop debe quedar con la cantidad restante
        self.guardar()
        await self.avisar(f"💰 {simbolo}: parcial {C.PARCIAL_PCT:.0f}% a {fmt(precio)} · stop a {fmt(pos['stop'])}")

    async def cerrar(self, simbolo, motivo):
        pos = self.pos.get(simbolo)
        if not pos:
            return
        pos["cerrar"] = motivo   # queda apuntado: si algo falla, vigilar() lo reintenta
        self.guardar()
        try:
            precio = await self.ex.cerrar(simbolo, pos["lado"], pos["cantidad"])
        except FALLOS as err:
            if self.buscar(await self.ex.posiciones(), simbolo, pos["lado"]):
                return await self.avisar(f"🚨 {simbolo}: no se pudo cerrar ({err}). Reintento; revisa BingX.")
            precio = None
        await self.finalizar(simbolo, precio or await self.ex.precio(simbolo), motivo)

    async def cerrada_fuera(self, simbolo, pos, motivo):
        """La posición ya no está: saltó el stop o se cerró a mano."""
        precio = None
        for ident in pos.get("ids", []):
            precio = await self.ex.precio_ejecucion(simbolo, ident)
            if precio:
                motivo = "stop"
                break
        await self.finalizar(simbolo, precio or pos["stop"], motivo)

    async def finalizar(self, simbolo, precio, motivo):
        pos = self.pos.pop(simbolo)
        s, e = signo(pos["lado"]), self.e
        pos["pnl"] += s * (precio - pos["entrada"]) * pos["cantidad"] - precio * pos["cantidad"] * COMISION
        arriesgado = pos["r"] * pos["inicial"]
        r = pos["pnl"] / arriesgado if arriesgado > 0 else 0.0
        t = e["total"]
        t["n"] += 1
        t["gan"] += pos["pnl"] > 0
        t["r"] += r
        t["usdt"] += pos["pnl"]
        ahora = self.ex.ahora()
        e["enfriar"][simbolo] = ahora + int(C.ENFRIAMIENTO_MIN * 60_000)
        e["racha"] = 0 if pos["pnl"] > 0 else e["racha"] + 1
        pausa = ""
        if C.RACHA_MAX and e["racha"] >= C.RACHA_MAX:
            e["pausa_hasta"], e["racha"] = ahora + int(C.PAUSA_RACHA_MIN * 60_000), 0
            pausa = f"\n⏸ {C.RACHA_MAX} pérdidas seguidas: sin entradas durante {C.PAUSA_RACHA_MIN:.0f} min"
        self.guardar()
        self.anotar(simbolo, pos, precio, r, motivo)
        try:
            for o in await self.ex.stops(simbolo, pos["lado"]):   # que no queden órdenes huérfanas
                await self.quitar(simbolo, o["id"])
        except FALLOS as err:
            log.warning("Limpiando stops de %s: %s", simbolo, err)
        await self.avisar(f"{'✅' if pos['pnl'] > 0 else '❌'} {simbolo} cerrada ({motivo})\n"
                          f"Salida {fmt(precio)} · {r:+.2f} R · ≈ {pos['pnl']:+.2f} USDT{pausa}")

    def anotar(self, simbolo, pos, salida, r, motivo):
        def hora(ms):
            return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M")
        try:
            nuevo = not os.path.exists(self.diario)
            with open(self.diario, "a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if nuevo:
                    w.writerow("abierta_utc cerrada_utc simbolo lado estrategia entrada salida stop_inicial "
                               "cantidad usdt R motivo".split())
                w.writerow([hora(pos["abierta"]), hora(self.ex.ahora()), simbolo, pos["lado"], pos["estrategia"],
                            pos["entrada"], salida, pos["stop_inicial"], pos["inicial"],
                            round(pos["pnl"], 4), round(r, 3), motivo])
        except OSError as err:
            log.warning("No se pudo anotar la operación: %s", err)

    # ---------- gestión ----------
    async def descartar(self, simbolo, pos):
        del self.pos[simbolo]
        self.guardar()
        for o in await self.ex.stops(simbolo, pos["lado"]):
            await self.quitar(simbolo, o["id"])
        await self.avisar(f"ℹ️ {simbolo}: la orden no aparece en BingX y la descarto. "
                          f"Comprueba que no haya quedado nada abierto.")

    async def revisar(self, simbolo, pos, abiertas, motivo_fuera="stop o cierre manual"):
        """Cuadra una posición con el exchange y comprueba su stop."""
        real = self.buscar(abiertas, simbolo, pos["lado"])
        if not real:
            if pos["confirmada"]:
                return await self.cerrada_fuera(simbolo, pos, motivo_fuera)
            if self.ex.ahora() - pos["abierta"] >= 60_000:
                await self.descartar(simbolo, pos)
            return
        if not pos["confirmada"]:
            entrada = real["entrada"] or pos["entrada"]
            pos.update(confirmada=True, inicial=real["cantidad"], entrada=entrada,
                       r=abs(entrada - pos["stop"]), extremo=entrada)
        pos["cantidad"] = real["cantidad"]
        if pos.get("cerrar"):
            return await self.cerrar(simbolo, pos["cerrar"])
        if pos["pendiente"]:
            await self.mover_stop(simbolo, pos)
        else:
            await self.asegurar(simbolo, pos)

    async def vigilar(self):
        """Cada pocos segundos: que cada posición siga abierta y con su stop."""
        if not self.pos:
            return
        async with self.lock:
            abiertas = await self.ex.posiciones()
            for simbolo, pos in list(self.pos.items()):
                try:
                    await self.revisar(simbolo, pos, abiertas)
                except Exception:
                    log.exception("Vigilando %s", simbolo)

    async def al_cierre(self):
        """Tras cada cierre de vela: aplica las reglas de salida."""
        async with self.lock:
            await self.nuevo_dia()
            if not self.pos:
                return
            abiertas = await self.ex.posiciones()
            for simbolo, pos in list(self.pos.items()):
                try:
                    await self.revisar(simbolo, pos, abiertas)
                    if simbolo in self.pos:
                        await self.gestionar(simbolo, pos)
                except Exception as err:
                    log.exception("Gestionando %s", simbolo)
                    await self.avisar(f"⚠️ {simbolo}: error al gestionar ({err})")

    async def gestionar(self, simbolo, pos):
        k = await self.ex.velas(simbolo)
        cfg = C.perfil(pos["estrategia"])
        for i, vela in enumerate(k):
            if vela["time"] <= pos["ultima_vela"]:
                continue
            niv = niveles(k[max(0, i - 599):i + 1], cfg)
            if not niv:
                continue
            pos["ultima_vela"] = vela["time"]
            antes = pos["stop"]
            hacer_parcial, motivo = decidir(pos, vela, niv)
            if pos["stop"] != antes:
                pos["pendiente"] = True   # se marca ya: si algo falla, se reintenta
            self.guardar()
            if hacer_parcial:
                await self.parcial(simbolo, pos, vela["close"])
            if motivo:
                return await self.cerrar(simbolo, motivo)
        if pos["pendiente"]:
            await self.mover_stop(simbolo, pos)

    # ---------- Telegram ----------
    async def comando(self, orden):
        orden = orden.lower()
        async with self.lock:
            if orden == "/pausa":
                self.e["pausa"] = True
                texto = "⏸ Sin nuevas entradas. Las abiertas se siguen gestionando."
            elif orden == "/reanudar":
                self.e.update(pausa=False, pausa_hasta=0, racha=0)
                texto = "▶️ Operando"
            elif orden == "/cerrar_todo":
                self.e["pausa"] = True
                for simbolo in list(self.pos):
                    await self.cerrar(simbolo, "/cerrar_todo")
                texto = "Bot en pausa. /reanudar para seguir." + (
                    f"\n🚨 Siguen abiertas: {', '.join(self.pos)}" if self.pos else "")
            elif orden == "/estado":
                texto = await self.estado()
            else:
                texto = "Órdenes: /estado /pausa /reanudar /cerrar_todo"
            self.guardar()
        await self.avisar(texto)

    async def estado(self):
        await self.nuevo_dia()
        capital, _ = await self.ex.capital()
        dia, t, ahora = self.e["dia"], self.e["total"], self.ex.ahora()
        if self.e["pausa"]:
            situacion = "⏸ en pausa"
        elif ahora < self.e["pausa_hasta"]:
            situacion = f"⏸ pausa por pérdidas, quedan {(self.e['pausa_hasta'] - ahora) // 60_000} min"
        else:
            situacion = "▶️ activo"
        lineas = [f"Capital {capital:.2f} USDT · hoy {capital - dia['capital']:+.2f} · {situacion}",
                  f"Entradas hoy: {dia['entradas']}" + (f" de {C.MAX_OPS_DIA}" if C.MAX_OPS_DIA else "")]
        for simbolo, p in self.pos.items():
            actual = await self.ex.precio(simbolo)
            ahora_r = signo(p["lado"]) * (actual - p["entrada"]) / p["r"] if p["r"] else 0.0
            lineas.append(f"{p['lado']} {simbolo} · entrada {fmt(p['entrada'])} · stop {fmt(p['stop'])} · "
                          f"ahora {fmt(actual)} ({ahora_r:+.2f} R)")
        if not self.pos:
            lineas.append("Sin posiciones abiertas")
        lineas.append(f"Cerradas: {t['n']} · ganadoras {t['gan']} · total {t['r']:+.1f} R (≈ {t['usdt']:+.2f} USDT)")
        return "\n".join(lineas)
