"""
Bot Quotex – IA Mistral (ou Gemini/Claude) + indicadores locais
- Verificação ativa de streams
- Fallback robusto
- 20 ativos, 45s
"""

import asyncio
import json
import logging
import sys
import time
import re
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Any, Optional

import httpx
from pyquotex.stable_api import Quotex
from pyquotex.types import ReconnectPolicy

# ========== CONFIGURAÇÕES ==========
EMAIL = "russocanalbr@gmail.com"
PASSWORD = "NiNo14122001$"

# Escolha UMA IA: "mistral", "gemini" ou "local"
IA_PROVIDER = "mistral"  # mude para "gemini" ou "local" se quiser
MISTRAL_API_KEY = "RPGqCtvRcOlf52Gb3t1cOSBJ5ZEWTM6L"
MISTRAL_KEYS = [MISTRAL_API_KEY, "bkqlUgWgaFBX16tEv7Za7ov1Qy3KL9yc"]
# Gemini (opcional)
GEMINI_API_KEY = "SUA_CHAVE_GEMINI_AQUI"  # obtenha em makersuite.google.com/app/apikey
# Local Ollama (endereço padrão)
OLLAMA_URL = "http://localhost:11434/api/generate"
OLLAMA_MODEL = "llama3"  # ou "mistral", "phi3"

INTERVALO_ANALISE = 0.5
INTERVALO_IA = 5
INTERVALO_MINIMO_TRADE = 18
VALOR_PADRAO = 100.0
CONFIANCA_MINIMA = 0.85
DURACAO_TRADE = 45
TIMEZONE_BR = timezone(timedelta(hours=-3))
TOP_ATIVOS = 20
TIMEOUT_STREAMS = 5  # segundos sem preço -> re-assina
# ===================================

logging.getLogger("websockets.client").setLevel(logging.WARNING)
logging.getLogger("pyquotex").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)

ultimo_trade_por_ativo: Dict[str, float] = {}
cache_ia = {"timestamp": 0, "decisao": None}
current_key_index = 0

def horario_br() -> str:
    return datetime.now(TIMEZONE_BR).strftime("%H:%M:%S")

# ------------------- INDICADORES LOCAIS -------------------
def calcular_rsi(prices: List[float], periodo: int = 7) -> float:
    if len(prices) < periodo + 1:
        return 50.0
    ganhos, perdas = [], []
    for i in range(1, periodo + 1):
        diff = prices[-i] - prices[-i-1]
        if diff > 0:
            ganhos.append(diff)
            perdas.append(0)
        else:
            ganhos.append(0)
            perdas.append(abs(diff))
    media_ganho = sum(ganhos) / periodo
    media_perda = sum(perdas) / periodo
    if media_perda == 0:
        return 100.0
    rs = media_ganho / media_perda
    return 100 - (100 / (1 + rs))

def calcular_macd_rapido(prices: List[float], fast=6, slow=13, signal=4) -> Dict[str, Any]:
    if len(prices) < slow + signal:
        return {"macd": 0, "signal": 0, "histogram": 0, "trend": "neutral"}
    ema_fast = [prices[0]]
    for i in range(1, len(prices)):
        ema_fast.append(prices[i] * (2/(fast+1)) + ema_fast[-1] * (1 - 2/(fast+1)))
    ema_slow = [prices[0]]
    for i in range(1, len(prices)):
        ema_slow.append(prices[i] * (2/(slow+1)) + ema_slow[-1] * (1 - 2/(slow+1)))
    macd_line = [ema_fast[i] - ema_slow[i] for i in range(len(prices))]
    signal_line = [macd_line[0]]
    for i in range(1, len(macd_line)):
        signal_line.append(macd_line[i] * (2/(signal+1)) + signal_line[-1] * (1 - 2/(signal+1)))
    hist = [macd_line[i] - signal_line[i] for i in range(len(macd_line))]
    trend = "bull" if macd_line[-1] > signal_line[-1] and hist[-1] > 0 else "bear" if macd_line[-1] < signal_line[-1] and hist[-1] < 0 else "neutral"
    return {
        "macd": round(macd_line[-1], 6),
        "signal": round(signal_line[-1], 6),
        "histogram": round(hist[-1], 6),
        "trend": trend
    }

def detectar_rompimento(prices: List[float], janela: int = 6) -> Dict[str, Any]:
    if len(prices) < janela + 2:
        return {"breakout": "none", "strength": 0}
    recente = prices[-2:]
    max_janela = max(prices[-janela:-2])
    min_janela = min(prices[-janela:-2])
    if all(p > max_janela * 1.0008 for p in recente):
        return {"breakout": "high", "strength": (recente[-1] - max_janela) / max_janela}
    if all(p < min_janela * 0.9992 for p in recente):
        return {"breakout": "low", "strength": (min_janela - recente[-1]) / min_janela}
    return {"breakout": "none", "strength": 0}

def calcular_indicadores(precos: List[float], tick_volume: int = 0) -> Dict[str, Any]:
    macd = calcular_macd_rapido(precos)
    rompimento = detectar_rompimento(precos)
    rsi = calcular_rsi(precos, periodo=7)
    volatilidade = (max(precos[-6:]) - min(precos[-6:])) / precos[-6] if len(precos) >= 6 else 0
    variacao_3s = (precos[-1] - precos[-3]) / precos[-3] if len(precos) >= 3 else 0
    return {
        "macd": macd,
        "breakout": rompimento,
        "rsi": round(rsi, 1),
        "ultimo_preco": precos[-1],
        "variacao_3s": variacao_3s * 100,
        "volatilidade": volatilidade * 100,
        "tick_volume": tick_volume,
        "forca_rompimento": rompimento["strength"],
        "trend": "bull" if macd["trend"] == "bull" or rompimento["breakout"] == "high" else "bear" if macd["trend"] == "bear" or rompimento["breakout"] == "low" else "neutral"
    }

def decisao_local(analises: Dict[str, Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    melhores = []
    for nome, d in analises.items():
        conf, direcao = 0.0, None
        if (d["breakout"]["breakout"] == "high" and d["macd"]["trend"] == "bull" and
            d["rsi"] < 70 and d["variacao_3s"] > 0.1 and d["forca_rompimento"] > 0.0006):
            conf, direcao = 0.90, "call"
        elif (d["breakout"]["breakout"] == "low" and d["macd"]["trend"] == "bear" and
              d["rsi"] > 30 and d["variacao_3s"] < -0.1 and d["forca_rompimento"] > 0.0006):
            conf, direcao = 0.90, "put"
        elif d["macd"]["trend"] == "bull" and d["macd"]["histogram"] > 0.0006 and d["variacao_3s"] > 0.05:
            conf, direcao = 0.85, "call"
        elif d["macd"]["trend"] == "bear" and d["macd"]["histogram"] < -0.0006 and d["variacao_3s"] < -0.05:
            conf, direcao = 0.85, "put"
        if direcao and conf >= CONFIANCA_MINIMA:
            melhores.append((conf, nome, direcao))
    if not melhores:
        return None
    melhores.sort(reverse=True)
    return {"asset": melhores[0][1], "direction": melhores[0][2], "confidence": melhores[0][0]}

# ------------------- IA MISTRAL (corrigida) -------------------
async def consultar_mistral(analises: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    global current_key_index, cache_ia
    agora = time.time()
    if agora - cache_ia["timestamp"] < INTERVALO_IA and cache_ia["decisao"] is not None:
        return cache_ia["decisao"]

    key = MISTRAL_KEYS[current_key_index]
    current_key_index = (current_key_index + 1) % len(MISTRAL_KEYS)

    prompt = (
        f"Operações de {DURACAO_TRADE}s. Retorne APENAS JSON: "
        "{\"asset\":\"nome\",\"direction\":\"call/put\",\"confidence\":0.85+}\n"
        "Dados:\n"
    )
    for nome, d in list(analises.items())[:12]:
        prompt += (
            f"{nome}: preço {d['ultimo_preco']:.5f}, var3s {d['variacao_3s']:.2f}%, "
            f"vol {d['volatilidade']:.2f}%, ticks {d['tick_volume']}, "
            f"MACD {d['macd']['trend']} hist {d['macd']['histogram']:.5f}, "
            f"romp {d['breakout']['breakout']} força {d['breakout']['strength']:.4f}, RSI {d['rsi']}\n"
        )
    prompt += "Nenhuma oportunidade -> {\"asset\": null}"

    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    payload = {
        "model": "mistral-small-latest",
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 0.2,
        "max_tokens": 100   # reduzido para evitar corte
    }

    async with httpx.AsyncClient(timeout=10.0) as client:
        for tentativa in range(2):
            try:
                r = await client.post("https://api.mistral.ai/v1/chat/completions", headers=headers, json=payload)
                if r.status_code == 429:
                    await asyncio.sleep(2**tentativa)
                    continue
                r.raise_for_status()
                data = r.json()
                texto = data["choices"][0]["message"]["content"].strip()
                # Extrai JSON do texto
                json_match = re.search(r'\{.*\}', texto, re.DOTALL)
                if not json_match:
                    raise ValueError("No JSON found")
                decisao = json.loads(json_match.group())
                if "confidence" not in decisao:
                    decisao["confidence"] = 0.5
                cache_ia["timestamp"] = agora
                cache_ia["decisao"] = decisao
                return decisao
            except Exception as e:
                print(f"[Mistral] tentativa {tentativa+1} erro: {e}")
                await asyncio.sleep(1)
        return {"fallback": True}

# ------------------- IA GEMINI (opcional) -------------------
async def consultar_gemini(analises: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    # Implementação para Gemini (exemplo rápido)
    # pip install google-generativeai
    import google.generativeai as genai
    genai.configure(api_key=GEMINI_API_KEY)
    model = genai.GenerativeModel('gemini-1.5-flash')
    prompt = "Retorne JSON com melhor ativo para CALL/PUT em 45s. Dados: " + str({k: v for k, v in list(analises.items())[:8]})
    try:
        response = await asyncio.to_thread(model.generate_content, prompt)
        texto = response.text
        json_match = re.search(r'\{.*\}', texto, re.DOTALL)
        if json_match:
            decisao = json.loads(json_match.group())
            return decisao
    except:
        pass
    return {"fallback": True}

# ------------------- IA LOCAL (Ollama) -------------------
async def consultar_local(analises: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    prompt = "Retorne JSON com melhor ativo para CALL/PUT em 45s. Dados: " + str({k: v for k, v in list(analises.items())[:8]})
    payload = {"model": OLLAMA_MODEL, "prompt": prompt, "stream": False, "max_tokens": 100}
    async with httpx.AsyncClient(timeout=15.0) as client:
        try:
            r = await client.post(OLLAMA_URL, json=payload)
            if r.status_code == 200:
                data = r.json()
                texto = data.get("response", "")
                json_match = re.search(r'\{.*\}', texto, re.DOTALL)
                if json_match:
                    decisao = json.loads(json_match.group())
                    return decisao
        except:
            pass
    return {"fallback": True}

# Ponto de entrada da IA
async def consultar_ia(analises: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    if IA_PROVIDER == "gemini" and GEMINI_API_KEY != "SUA_CHAVE_GEMINI_AQUI":
        return await consultar_gemini(analises)
    elif IA_PROVIDER == "local":
        return await consultar_local(analises)
    else:
        return await consultar_mistral(analises)

# ------------------- EXECUÇÃO DE TRADE (igual antes) -------------------
async def executar_trade(quotex: Quotex, asset: str, direction: str, amount: float):
    agora = time.time()
    ultimo = ultimo_trade_por_ativo.get(asset, 0)
    if agora - ultimo < INTERVALO_MINIMO_TRADE:
        print(f"⏳ {asset}: aguardando {INTERVALO_MINIMO_TRADE - (agora - ultimo):.0f}s")
        return False

    dir_lower = direction.lower()
    print(f"\n🚀 {DURACAO_TRADE}s: {asset} {dir_lower.upper()} | R${amount:.2f} | {horario_br()}")

    try:
        quotex.api.buy_id = None
        quotex.api.slots.buy_confirm.clear()
        success, response = await quotex.buy(amount, asset, dir_lower, DURACAO_TRADE, time_mode="TIME")
        if success:
            order_id = response.get('id') or quotex.api.buy_id
            print(f"✅ Ordem {order_id} enviada")
            ultimo_trade_por_ativo[asset] = agora
            asyncio.create_task(acompanhar_trade(quotex, order_id, asset))
            return True
        else:
            print(f"❌ Falha: {response}")
            return False
    except Exception as e:
        print(f"❌ Exceção: {e}")
        if quotex.api.buy_id:
            print(f"⚠️ Possível ordem: {quotex.api.buy_id}")
            ultimo_trade_por_ativo[asset] = agora
            asyncio.create_task(acompanhar_trade(quotex, quotex.api.buy_id, asset))
            return True
        return False

async def acompanhar_trade(quotex: Quotex, order_id: str, asset: str):
    try:
        fim = time.time() + DURACAO_TRADE
        print(f"🕒 Trade {asset} expira em {DURACAO_TRADE}s")
        while time.time() < fim:
            restante = int(fim - time.time())
            print(f"\r⏱️  {asset}: faltam {restante:2d}s", end="", flush=True)
            await asyncio.sleep(1)
        print()
        await asyncio.sleep(2)
        win, profit = await quotex.check_win(order_id)
        if win == "win":
            print(f"✅ {asset} => WIN! Lucro: R${profit:.2f} | {horario_br()}")
        else:
            print(f"❌ {asset} => LOSS! Prejuízo: R${profit:.2f} | {horario_br()}")
    except Exception as e:
        print(f"⚠️ Erro acompanhando {asset}: {e}")

# ------------------- MAIN (com verificação de streams) -------------------
async def main():
    global cache_ia
    while True:
        quotex = None
        try:
            print("\n🔄 Inicializando Quotex (45s, 20 ativos, IA=" + IA_PROVIDER + ")...")
            quotex = Quotex(
                email=EMAIL,
                password=PASSWORD,
                host="qxbroker.com",
                lang="pt",
                asset_default="EURUSD",
                period_default=45,
                reconnect_policy=ReconnectPolicy(enabled=False)
            )

            print("🔑 Conectando...")
            ok, msg = await quotex.connect()
            if not ok:
                print(f"❌ Falha: {msg} - reconectando em 15s")
                await asyncio.sleep(15)
                continue

            print("✅ Conectado!")
            saldo = await quotex.get_balance()
            print(f"💰 Saldo DEMO: R$ {saldo:.2f}")

            await quotex.api.get_instruments()
            await asyncio.sleep(2)
            ativos = quotex.api.instruments
            ativos_otc = [a for a in ativos if "otc" in str(a).lower()]
            if not ativos_otc:
                print("❌ Nenhum ativo OTC.")
                await asyncio.sleep(10)
                continue

            def get_rank(a):
                try:
                    return float(a[24]) if len(a) > 24 else 0
                except:
                    return 0
            top_n = sorted(ativos_otc, key=get_rank, reverse=True)[:TOP_ATIVOS]
            nomes_top = [a[1] if isinstance(a, list) and len(a) > 1 else str(a) for a in top_n]

            print(f"\n🏆 Monitorando {len(nomes_top)} ativos OTC (análise a cada {INTERVALO_ANALISE}s, IA a cada {INTERVALO_IA}s):")
            for i, nome in enumerate(nomes_top[:5], 1):
                print(f"   {i}. {nome}")

            # Assinar streams
            print("\n📡 Assinando streams de preço...")
            for nome in nomes_top:
                await quotex.api.subscribe_realtime_candle(nome, DURACAO_TRADE)
                await asyncio.sleep(0.03)

            print(f"\n🤖 Bot ativo | Confiança mínima {CONFIANCA_MINIMA*100:.0f}%")
            print(f"💱 Valor: R$ {VALOR_PADRAO:.2f} (DEMO) | Duração: {DURACAO_TRADE}s | Trade por ativo a cada {INTERVALO_MINIMO_TRADE}s")
            print(f"🕒 Brasília: {horario_br()}\n")
            print("🟢 Bot rodando (Ctrl+C para parar)\n")

            historico: Dict[str, List[float]] = {nome: [] for nome in nomes_top}
            volume_ticks: Dict[str, int] = {nome: 0 for nome in nomes_top}
            ultimo_tamanho: Dict[str, int] = {nome: 0 for nome in nomes_top}
            ultimo_ciclo_local = 0
            ultimo_ciclo_ia = 0
            cache_ia = {"timestamp": 0, "decisao": None}
            ultimo_recebimento = time.time()

            while True:
                agora = time.time()

                # Verifica se chegou algum preço nos últimos TIMEOUT_STREAMS segundos
                algum_preco = False
                for nome in nomes_top:
                    if quotex.api.realtime_price.get(nome):
                        algum_preco = True
                        break
                if not algum_preco and time.time() - ultimo_recebimento > TIMEOUT_STREAMS:
                    print("⚠️ Nenhum dado de preço recebido. Re-assinando streams...")
                    for nome in nomes_top:
                        await quotex.api.subscribe_realtime_candle(nome, DURACAO_TRADE)
                        await asyncio.sleep(0.03)
                    ultimo_recebimento = time.time()
                elif algum_preco:
                    ultimo_recebimento = time.time()

                # Atualiza histórico
                for nome in nomes_top:
                    precos = quotex.api.realtime_price.get(nome, [])
                    if precos:
                        lista = [p["price"] for p in precos]
                        historico[nome] = lista[-40:] if len(lista) > 40 else lista
                        tamanho = len(lista)
                        if tamanho > ultimo_tamanho.get(nome, 0):
                            volume_ticks[nome] = volume_ticks.get(nome, 0) + (tamanho - ultimo_tamanho[nome])
                            ultimo_tamanho[nome] = tamanho
                            if volume_ticks[nome] > 1000:
                                volume_ticks[nome] = 500

                # Análise local
                if agora - ultimo_ciclo_local >= INTERVALO_ANALISE:
                    ultimo_ciclo_local = agora
                    analises = {}
                    for nome, pl in historico.items():
                        if len(pl) >= 10:
                            analises[nome] = calcular_indicadores(pl, volume_ticks.get(nome, 0))

                    if not analises:
                        print("⌛ Aguardando dados (preços)...")
                        await asyncio.sleep(0.5)
                        continue

                    # IA (com cache)
                    if agora - ultimo_ciclo_ia >= INTERVALO_IA:
                        decisao = await consultar_ia(analises)
                        ultimo_ciclo_ia = agora
                    else:
                        decisao = cache_ia["decisao"] if cache_ia["decisao"] is not None else {"fallback": True}

                    if decisao.get("fallback"):
                        decisao = decisao_local(analises)

                    if decisao and decisao.get("asset") and decisao.get("confidence", 0) >= CONFIANCA_MINIMA:
                        asset = decisao["asset"]
                        direction = decisao["direction"]
                        confidence = decisao["confidence"]
                        if asset in nomes_top and direction in ["call", "put"]:
                            print(f"\n🎯 OPORTUNIDADE: {asset} {direction.upper()} | Confiança {confidence:.0%}")
                            await executar_trade(quotex, asset, direction, VALOR_PADRAO)
                        else:
                            print(f"\n⚠️ Ativo inválido: {asset}")

                await asyncio.sleep(0.05)

        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"❌ Erro crítico: {e}")
            import traceback
            traceback.print_exc()
            print("Tentando reconectar em 15 segundos...")
            await asyncio.sleep(15)
        finally:
            if quotex:
                await quotex.close()

    print("🔌 Conexão fechada.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Bot encerrado pelo usuário.")
        sys.exit(0)