# Fmpro

Robô Quotex com IA opcional e filtros locais de Price Action.

## Setup

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Preencha `.env` com suas credenciais e chaves. Não commite `.env`.

## Rodar

```bash
. .venv/bin/activate
set -a
. .env
set +a
python main.py
```

## Controles importantes

- `ANTECIPAR_ENTRADA_SEGUNDOS=5`: espera a janela da vela e envia a ordem 5s antes do fechamento.
- `PAYOUT_MINIMO=80`: bloqueia entradas abaixo de 80%.
- `STOP_WIN_DIARIO` / `STOP_LOSS_DIARIO`: trava o robô ao bater meta/perda do dia.
- `MODO_ENTRADA=FIXA`, `PERCENTUAL` ou `SOROS`; Soros é limitado por `SOROS_MAX_NIVEIS` com teto de 2.
- Martingale ilimitado não é usado.

Aviso: automação em opções binárias envolve risco financeiro; não há garantia de lucro.
