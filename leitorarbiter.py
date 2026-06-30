#!/usr/bin/env python3
"""
Filtro de arbitragem otimizado para Binance, HTX, LBank (e OKX/KuCoin públicas).
Leitura da tabela do CoinArbitrageBot.com com:
- Pré-filtro rápido (apenas preços da tabela)
- Progresso em tempo real
- Verificação paralela de liquidez/saque
"""

import ccxt
import requests
import re
import sys
import time
from typing import Dict, List, Tuple, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

# ============================================================
#  CONFIGURAÇÕES
# ============================================================

# Redes para depósito/saque (ex: BSC, ETH, TRX, etc.)
NETWORK_FILTER = "BSC"

# Tamanho da operação em USDT
TRADE_SIZE_USDT = 20.0

# Taxa de trading estimada (maker/taker combinada) em %
TRADING_FEE_PCT = 0.2

# Spread bruto mínimo (%) para pré-filtro
MIN_SPREAD_PCT = 0.5

# Spread líquido mínimo (%) para resultado final
MIN_NET_SPREAD_PCT = 0.1

# Níveis do order book para verificar profundidade
ORDERBOOK_LEVELS = 5

# Slippage máximo tolerado (%)
MAX_SLIPPAGE_PCT = 1.0

# Timeout para chamadas HTTP (segundos)
REQUEST_TIMEOUT = 5

# Número máximo de threads para paralelismo
MAX_THREADS = 50

# ============================================================
#  EXCHANGES QUE VAMOS USAR
# ============================================================

API_KEYS = {
    'binance': {'apiKey': '363IsAgVtUzU70NMsByGk1rPVNHrcHEBa3oFgTuXgiTKQFcuFiQCchA2HvVjUvYg', 'secret': 'D6l63uVccwnCTgkUtfXRxVhq4uHZ520Lv3RoU5bFiwaVWkmioAxWSOWdbqjTGBzN'},
    'htx': {'apiKey': '85f87013-h6n2d4f5gh-b4ff0159-1a949', 'secret': 'cdeffcc1-147a959b-0ceec6f6-fcbe7'},
    'lbank': {'apiKey': '63108fa6-5e53-4f4d-9232-e402239483f0', 'secret': '0E622CB968F491DF6D08A66CB726B555'},
}

ACTIVE_EXCHANGES = list(API_KEYS.keys())
if 'okx' not in ACTIVE_EXCHANGES:
    ACTIVE_EXCHANGES.append('okx')
if 'kucoin' not in ACTIVE_EXCHANGES:
    ACTIVE_EXCHANGES.append('kucoin')

EXCHANGE_ID_MAP = {
    "binance": "binance",
    "htx": "htx",
    "lbank": "lbank",
    "okx": "okx",
    "kucoin": "kucoin",
}

# ============================================================
#  FUNÇÕES AUXILIARES
# ============================================================

def parse_table(text: str) -> Dict[str, Dict[str, float]]:
    """Extrai pares e preços da tabela, filtrando apenas exchanges ativas."""
    lines = text.strip().split('\n')
    header_line = None
    for line in lines:
        if line.startswith("Coin") and any(ex in line for ex in ACTIVE_EXCHANGES):
            header_line = line
            break
    if not header_line:
        raise ValueError("Cabeçalho não encontrado.")

    parts = re.split(r'\s+', header_line.strip())
    all_ex_names = parts[1:-1]
    exchange_indices = {}
    for i, name in enumerate(all_ex_names):
        if name in ACTIVE_EXCHANGES:
            exchange_indices[name] = i

    data = {}
    for line in lines:
        line = line.strip()
        if not line or line.startswith("Coin") or line.startswith("-----"):
            continue
        cols = re.split(r'\s+', line)
        if len(cols) < len(all_ex_names) + 2:
            continue
        coin = cols[0]
        if '/' not in coin:
            continue
        prices = {}
        for ex_name, idx in exchange_indices.items():
            if idx + 1 < len(cols):
                val = cols[idx + 1].replace(',', '')
                try:
                    price = float(val)
                    if price > 0:
                        prices[ex_name] = price
                except ValueError:
                    pass
        if prices:
            data[coin] = prices
    return data

def get_exchange_instance(exchange_name: str) -> Optional[ccxt.Exchange]:
    """Cria instância CCXT para a exchange."""
    ccxt_id = EXCHANGE_ID_MAP.get(exchange_name)
    if not ccxt_id or ccxt_id not in ccxt.exchanges:
        return None
    keys = API_KEYS.get(exchange_name, {})
    try:
        exchange = getattr(ccxt, ccxt_id)({
            'apiKey': keys.get('apiKey', ''),
            'secret': keys.get('secret', ''),
            'password': keys.get('password', ''),
            'enableRateLimit': True,
            'timeout': REQUEST_TIMEOUT * 1000,
        })
        return exchange
    except Exception:
        return None

def get_symbol(exchange: ccxt.Exchange, base: str, quote: str = "USDT") -> Optional[str]:
    """Tenta encontrar o símbolo do par na exchange."""
    if not exchange.markets:
        try:
            exchange.load_markets()
        except Exception:
            return None
    candidates = [f"{base}/{quote}", f"{base}/{quote.upper()}"]
    if quote.upper() == "USD":
        candidates.append(f"{base}/USDT")
    for sym in candidates:
        if sym in exchange.markets:
            return sym
    return None

def chain_matches(chain_name: str, network: str) -> bool:
    if network == "ALL" or not network:
        return True
    return network.lower() in chain_name.lower()

# Cache para status
_status_cache = {}

def get_deposit_withdraw_status(exchange_name: str, exchange: ccxt.Exchange, coin: str) -> Tuple[bool, bool, Optional[str]]:
    """Retorna (deposit_ok, withdraw_ok, chain_used)."""
    cache_key = f"{exchange_name}_{coin}_{NETWORK_FILTER}"
    if cache_key in _status_cache:
        return _status_cache[cache_key]

    deposit_ok = withdraw_ok = False
    chain_used = None

    try:
        if exchange_name == "htx":
            if hasattr(exchange, 'publicGetV2ReferenceCurrencies'):
                resp = exchange.publicGetV2ReferenceCurrencies()
            elif hasattr(exchange, 'spotPublicGetV2ReferenceCurrencies'):
                resp = exchange.spotPublicGetV2ReferenceCurrencies()
            else:
                raise Exception("Método HTX não encontrado")
            data = resp.get('data', [])
            for item in data:
                if item.get('currency', '').upper() == coin.upper():
                    chains = item.get('chains', [])
                    for c in chains:
                        ch = c.get('chain', '')
                        if chain_matches(ch, NETWORK_FILTER):
                            dep = c.get('depositStatus') == 'allowed'
                            wth = c.get('withdrawStatus') == 'allowed'
                            if dep and wth:
                                deposit_ok = True
                                withdraw_ok = True
                                chain_used = ch
                                break
                    break

        elif exchange_name == "lbank":
            try:
                resp = exchange.spotPublicGetAssetConfigs({'assetCode': coin.lower()})
            except:
                resp = exchange.spotPublicGetAssetConfigs()
            data = resp.get('data', [])
            for item in data:
                if item.get('assetCode', '').upper() == coin.upper():
                    ch = item.get('chainName', '')
                    if chain_matches(ch, NETWORK_FILTER):
                        dep = item.get('canDeposit') in (True, 'true', '1')
                        wth = item.get('canDraw') in (True, 'true', '1')
                        if dep and wth:
                            deposit_ok = True
                            withdraw_ok = True
                            chain_used = ch
                            break

        elif exchange_name == "okx":
            resp = requests.get(
                "https://www.okx.com/api/v5/asset/currencies",
                params={"ccy": coin.upper()},
                timeout=REQUEST_TIMEOUT
            )
            data = resp.json().get('data', [])
            for item in data:
                ch = item.get('chain', '')
                if chain_matches(ch, NETWORK_FILTER):
                    dep = item.get('canDeposit') == 'true'
                    wth = item.get('canWithdraw') == 'true'
                    if dep and wth:
                        deposit_ok = True
                        withdraw_ok = True
                        chain_used = ch
                        break

        elif exchange_name == "kucoin":
            resp = requests.get(
                "https://api.kucoin.com/api/v1/currencies",
                params={"currency": coin.upper()},
                timeout=REQUEST_TIMEOUT
            )
            data = resp.json().get('data', [])
            for item in data:
                ch = item.get('chain', '')
                if chain_matches(ch, NETWORK_FILTER):
                    dep = item.get('isDepositEnabled', False)
                    wth = item.get('isWithdrawEnabled', False)
                    if dep and wth:
                        deposit_ok = True
                        withdraw_ok = True
                        chain_used = ch
                        break

        elif exchange_name == "binance":
            if exchange.apiKey:
                resp = exchange.sapi_get_capital_config_getall()
                for item in resp:
                    if item.get('coin', '').upper() == coin.upper():
                        for net in item.get('networkList', []):
                            ch = net.get('network', '')
                            if chain_matches(ch, NETWORK_FILTER):
                                dep = net.get('depositEnable', False)
                                wth = net.get('withdrawEnable', False)
                                if dep and wth:
                                    deposit_ok = True
                                    withdraw_ok = True
                                    chain_used = ch
                                    break
                        break
    except Exception:
        pass

    _status_cache[cache_key] = (deposit_ok, withdraw_ok, chain_used)
    return deposit_ok, withdraw_ok, chain_used

def get_withdraw_fee(exchange_name: str, exchange: ccxt.Exchange, coin: str, amount_coin: float) -> Optional[Tuple[float, str]]:
    """Retorna (fee_coin, chain)."""
    dep_ok, wth_ok, chain = get_deposit_withdraw_status(exchange_name, exchange, coin)
    if not wth_ok or not chain:
        return None
    try:
        if exchange_name == "htx":
            if hasattr(exchange, 'publicGetV2ReferenceCurrencies'):
                resp = exchange.publicGetV2ReferenceCurrencies()
                data = resp.get('data', [])
                for item in data:
                    if item.get('currency', '').upper() == coin.upper():
                        for c in item.get('chains', []):
                            if c.get('chain') == chain:
                                fee_type = c.get('withdrawFeeType', 'fixed')
                                if fee_type == 'fixed':
                                    fee = float(c.get('transactFeeWithdraw', 0))
                                    return fee, chain
                                else:
                                    rate = float(c.get('transactFeeRateWithdraw', 0))
                                    min_fee = float(c.get('minTransactFeeWithdraw', 0))
                                    max_fee = float(c.get('maxTransactFeeWithdraw', float('inf')))
                                    fee = amount_coin * rate
                                    fee = max(fee, min_fee)
                                    fee = min(fee, max_fee)
                                    return fee, chain
        elif exchange_name == "lbank":
            resp = exchange.spotPublicGetAssetConfigs({'assetCode': coin.lower()})
            for item in resp.get('data', []):
                if item.get('assetCode', '').upper() == coin.upper() and item.get('chainName') == chain:
                    fee_amt = float(item.get('assetFee', {}).get('feeAmt', 0))
                    fee_rate = float(item.get('assetFee', {}).get('feeRate', 0))
                    fee = fee_amt + amount_coin * fee_rate
                    return fee, chain
        elif exchange_name == "binance":
            fees = exchange.fetch_deposit_withdraw_fees([coin])
            if coin in fees:
                networks = fees[coin].get('networks', {})
                for net, info in networks.items():
                    if chain_matches(net, NETWORK_FILTER):
                        fee = info.get('withdraw', {}).get('fee', 0)
                        if fee is not None:
                            return float(fee), net
    except Exception:
        pass
    return None

def has_sufficient_depth(exchange: ccxt.Exchange, symbol: str, side: str,
                         required_usdt: float, levels: int, max_slip: float) -> Tuple[bool, float, float]:
    """Verifica profundidade, retorna (ok, avg_price, slippage_pct)."""
    try:
        orderbook = exchange.fetch_order_book(symbol, limit=levels)
        entries = orderbook['bids'] if side == 'sell' else orderbook['asks']
        if not entries:
            return False, 0, 0
        best = entries[0][0]
        target_qty = required_usdt / best
        acc_qty = 0.0
        total_cost = 0.0
        for price, qty in entries:
            if acc_qty >= target_qty:
                break
            take = min(qty, target_qty - acc_qty)
            acc_qty += take
            total_cost += take * price
        if acc_qty < target_qty:
            return False, 0, 0
        avg = total_cost / acc_qty
        if side == 'buy':
            slip = ((avg - best) / best) * 100
        else:
            slip = ((best - avg) / best) * 100
        return (slip <= max_slip), avg, slip
    except Exception:
        return False, 0, 0

# ============================================================
#  PRÉ-FILTRO RÁPIDO (apenas preços da tabela)
# ============================================================

def pre_filter_opportunities(data: Dict[str, Dict[str, float]]) -> List[Dict]:
    """Filtro rápido apenas com preços da tabela - sem chamadas de rede."""
    results = []

    for coin, prices in data.items():
        available = [(ex, p) for ex, p in prices.items() if p > 0]
        if len(available) < 2:
            continue

        for i in range(len(available)):
            for j in range(i+1, len(available)):
                ex_buy, price_buy = available[i]
                ex_sell, price_sell = available[j]
                spread = ((price_sell - price_buy) / price_buy) * 100

                if spread >= MIN_SPREAD_PCT:
                    results.append({
                        'coin': coin,
                        'buy_exchange': ex_buy,
                        'sell_exchange': ex_sell,
                        'price_buy': price_buy,
                        'price_sell': price_sell,
                        'spread_bruto': spread,
                    })

    results.sort(key=lambda x: x['spread_bruto'], reverse=True)
    return results

# ============================================================
#  VERIFICAÇÃO DETALHADA (com chamadas de rede)
# ============================================================

def verify_opportunity(opportunity: Dict, exchanges: Dict[str, ccxt.Exchange],
                       progress: Dict, lock: Lock, total: int) -> Optional[Dict]:
    """Verifica uma oportunidade com chamadas de rede (paralelizada)."""
    coin = opportunity['coin']
    ex_buy = opportunity['buy_exchange']
    ex_sell = opportunity['sell_exchange']
    base = coin.split('/')[0]

    # Atualizar progresso
    with lock:
        progress['current'] += 1
        sys.stdout.write(
            f"\rVerificando: {progress['current']}/{total} "
            f"({progress['current']/total*100:.1f}%) - "
            f"{coin} ({ex_buy}>{ex_sell})        "
        )
        sys.stdout.flush()

    try:
        if ex_buy not in exchanges or ex_sell not in exchanges:
            return None

        exchange_buy = exchanges[ex_buy]
        exchange_sell = exchanges[ex_sell]

        # Verificar status de saque/depósito
        dep_ok_buy, wth_ok_buy, chain_buy = get_deposit_withdraw_status(
            ex_buy, exchange_buy, base)
        dep_ok_sell, wth_ok_sell, chain_sell = get_deposit_withdraw_status(
            ex_sell, exchange_sell, base)

        if not (wth_ok_buy and dep_ok_sell):
            return None

        # Obter símbolos
        sym_buy = get_symbol(exchange_buy, base, "USDT")
        sym_sell = get_symbol(exchange_sell, base, "USDT")
        if not sym_buy or not sym_sell:
            return None

        # Verificar profundidade
        ok_buy, avg_buy, slip_buy = has_sufficient_depth(
            exchange_buy, sym_buy, 'buy',
            TRADE_SIZE_USDT, ORDERBOOK_LEVELS, MAX_SLIPPAGE_PCT)
        ok_sell, avg_sell, slip_sell = has_sufficient_depth(
            exchange_sell, sym_sell, 'sell',
            TRADE_SIZE_USDT, ORDERBOOK_LEVELS, MAX_SLIPPAGE_PCT)

        if not (ok_buy and ok_sell):
            return None

        # Taxa de saque
        coin_amount = TRADE_SIZE_USDT / avg_buy
        fee_info = get_withdraw_fee(ex_buy, exchange_buy, base, coin_amount)
        if fee_info:
            fee_coin, chain_used = fee_info
            fee_usdt = fee_coin * avg_buy
            fee_pct = (fee_usdt / TRADE_SIZE_USDT) * 100
        else:
            fee_pct = 0.0
            fee_usdt = None
            chain_used = chain_buy or chain_sell

        # Spread líquido
        spread_liquido = opportunity['spread_bruto'] - TRADING_FEE_PCT - fee_pct

        if spread_liquido >= MIN_NET_SPREAD_PCT:
            return {
                **opportunity,
                'price_buy': avg_buy,
                'price_sell': avg_sell,
                'spread_liquido': spread_liquido,
                'fee_pct': fee_pct,
                'fee_usdt': fee_usdt,
                'chain': chain_used or (chain_buy or chain_sell),
                'slippage_buy': slip_buy,
                'slippage_sell': slip_sell,
            }
        return None
    except Exception:
        return None

# ============================================================
#  FILTRO PRINCIPAL (com pré-filtro + paralelo)
# ============================================================

def filter_opportunities(data: Dict[str, Dict[str, float]]) -> List[dict]:
    """Filtro completo: pré-filtro rápido + verificação paralela."""
    # Instanciar exchanges
    exchanges = {}
    for ex_name in ACTIVE_EXCHANGES:
        inst = get_exchange_instance(ex_name)
        if inst:
            exchanges[ex_name] = inst

    if len(exchanges) < 2:
        print("Apenas uma exchange disponível. Não há arbitragem possível.")
        return []

    # PRÉ-FILTRO RÁPIDO (sem rede)
    print("\n[1/2] Pré-filtro rápido (apenas preços da tabela)...")
    pre_filtered = pre_filter_opportunities(data)
    print(f"  → {len(pre_filtered)} oportunidades com spread >= {MIN_SPREAD_PCT}%")

    if not pre_filtered:
        print("Nenhuma oportunidade passou pelo pré-filtro.")
        return []

    # VERIFICAÇÃO DETALHADA (paralela)
    print(f"\n[2/2] Verificando {len(pre_filtered)} oportunidades com chamadas de rede...")
    print("Isso pode levar alguns segundos...\n")

    # Progresso
    progress = {'current': 0}
    lock = Lock()

    # Paralelizar verificações
    results = []
    with ThreadPoolExecutor(max_workers=MAX_THREADS) as executor:
        futures = []
        for opp in pre_filtered:
            future = executor.submit(
                verify_opportunity, opp, exchanges, progress, lock, len(pre_filtered))
            futures.append(future)

        for future in as_completed(futures):
            result = future.result()
            if result:
                results.append(result)

    print(f"\n\n  → {len(results)} oportunidades válidas após verificação completa")
    results.sort(key=lambda x: x['spread_liquido'], reverse=True)
    return results

# ============================================================
#  MAIN
# ============================================================

def main():
    print("=" * 80)
    print("  FILTRO DE ARBITRAGEM OTIMIZADO (Binance, HTX, LBank, OKX, KuCoin)")
    print("=" * 80)
    print(f"  Redes filtro: {NETWORK_FILTER}")
    print(f"  Trade size: ${TRADE_SIZE_USDT:.2f}")
    print(f"  Spread mínimo (bruto): {MIN_SPREAD_PCT:.2f}%")
    print(f"  Spread mínimo (líquido): {MIN_NET_SPREAD_PCT:.2f}%")
    print(f"  Slippage máximo: {MAX_SLIPPAGE_PCT:.2f}%")
    print(f"  Threads: {MAX_THREADS}")
    print(f"  Exchanges ativas: {', '.join(ACTIVE_EXCHANGES)}")
    print("=" * 80)
    print("\nCole a tabela do CoinArbitrageBot.com e pressione Ctrl+D (ou Ctrl+Z no Windows):")

    lines = []
    try:
        while True:
            line = sys.stdin.readline()
            if not line:
                break
            lines.append(line)
    except KeyboardInterrupt:
        print("\nInterrompido.")
        return

    text = ''.join(lines)
    if not text.strip():
        print("Nenhuma entrada.")
        return

    print("\nParseando tabela...")
    try:
        data = parse_table(text)
        print(f"  Moedas extraídas: {len(data)}")
    except Exception as e:
        print(f"Erro: {e}")
        return

    if not data:
        print("Nenhum dado válido.")
        return

    start_time = time.time()
    results = filter_opportunities(data)
    elapsed = time.time() - start_time

    if not results:
        print("\nNenhuma oportunidade viável encontrada.")
        return

    print(f"\nTempo total: {elapsed:.2f}s")
    print("-" * 140)
    print(f"{'Moeda':<12} {'Compra':<12} {'Venda':<12} {'Preço Compra':<14} {'Preço Venda':<14} {'Spread Bruto':<13} {'Spread Líq.':<13} {'Taxa Rede':<10} {'Rede':<10} {'Slippage C':<10} {'Slippage V':<10}")
    print("-" * 140)
    for r in results[:50]:  # Mostrar até 50 resultados
        print(
            f"{r['coin']:<12} "
            f"{r['buy_exchange']:<12} "
            f"{r['sell_exchange']:<12} "
            f"{r['price_buy']:<14.6f} "
            f"{r['price_sell']:<14.6f} "
            f"{r['spread_bruto']:<13.2f}% "
            f"{r['spread_liquido']:<13.2f}% "
            f"{r['fee_pct']:<10.2f}% "
            f"{r['chain'] or '?' :<10} "
            f"{r['slippage_buy']:<10.2f}% "
            f"{r['slippage_sell']:<10.2f}%"
        )

    print("\nNota: apenas exchanges com chaves configuradas e OKX/KuCoin públicas.")
    print("=" * 140)

if __name__ == "__main__":
    main()