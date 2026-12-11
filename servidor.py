"""
RemotoX - Servidor de retransmissão (relay)

Liga quem quer ser acessado (host) a quem vai acessar (viewer) pelo ID de 9 dígitos.
Nenhum dos dois PCs precisa abrir porta: os dois se conectam a este servidor.

Rodar:  py servidor.py            (porta 8765)
        set PORT=9000 && py servidor.py
Em hospedagem (Render, Railway, Fly, VPS): a variável PORT é lida automaticamente.
"""
import asyncio
import http
import json
import logging
import os
import secrets

from websockets.asyncio.server import serve

MAX_MSG = 16 * 1024 * 1024
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("relay")

hosts = {}     # id -> ws do host
pending = {}   # ws do host -> ws do viewer aguardando aceite
pairs = {}     # ws -> ws do par em sessão


def novo_id():
    while True:
        rid = str(secrets.randbelow(900_000_000) + 100_000_000)
        if rid not in hosts:
            return rid


async def enviar(ws, msg):
    try:
        await ws.send(msg)
    except Exception:
        pass


def js(**kw):
    return json.dumps(kw)


async def desfazer_par(ws, avisar=True):
    par = pairs.pop(ws, None)
    if par is not None:
        pairs.pop(par, None)
        if avisar:
            await enviar(par, js(type="peer_left"))


async def handler(ws):
    meu_id = None
    try:
        async for msg in ws:
            # Binário = quadro de tela (host -> viewer)
            if isinstance(msg, (bytes, bytearray)):
                par = pairs.get(ws)
                if par is not None:
                    await enviar(par, msg)
                continue

            try:
                d = json.loads(msg)
            except ValueError:
                continue
            t = d.get("type")

            if t == "register":
                rid = str(d.get("id") or "")
                if not (rid.isdigit() and len(rid) == 9) or rid in hosts:
                    rid = novo_id()
                hosts[rid] = ws
                meu_id = rid
                log.info("host online %s", rid)
                await ws.send(js(type="registered", id=rid))

            elif t == "connect":
                alvo = "".join(c for c in str(d.get("target", "")) if c.isdigit())
                h = hosts.get(alvo)
                if h is None:
                    await ws.send(js(type="error", msg="ID não encontrado ou offline."))
                elif h is ws:
                    await ws.send(js(type="error", msg="Não dá para conectar em si mesmo."))
                elif h in pairs or h in pending:
                    await ws.send(js(type="error", msg="Essa máquina já está em outra sessão."))
                else:
                    pending[h] = ws
                    log.info("pedido de conexão para %s", alvo)
                    await enviar(h, js(type="request",
                                       password=d.get("password", ""),
                                       name=str(d.get("name", "?"))[:40]))

            elif t in ("accept", "reject"):
                v = pending.pop(ws, None)
                if v is None:
                    continue
                if t == "accept":
                    pairs[ws] = v
                    pairs[v] = ws
                    log.info("sessão iniciada em %s", meu_id)
                    await enviar(v, js(type="accepted"))
                else:
                    await enviar(v, js(type="rejected", msg=d.get("msg", "Conexão recusada.")))

            elif t == "end":
                await desfazer_par(ws)

            else:
                # Mensagens da sessão (mouse, teclado, qualidade, clipboard...)
                par = pairs.get(ws)
                if par is not None:
                    await enviar(par, msg)
    except Exception as e:
        log.info("conexão caiu: %s", e)
    finally:
        if meu_id and hosts.get(meu_id) is ws:
            del hosts[meu_id]
            log.info("host offline %s", meu_id)
        # era host com pedido pendente
        v = pending.pop(ws, None)
        if v is not None:
            await enviar(v, js(type="rejected", msg="A máquina ficou offline."))
        # era viewer aguardando aceite
        for h, vv in list(pending.items()):
            if vv is ws:
                pending.pop(h, None)
                await enviar(h, js(type="cancel"))
        await desfazer_par(ws)


def health(connection, request):
    # Responde a navegador / health-check da hospedagem
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(http.HTTPStatus.OK, "RemotoX relay OK\n")


async def iniciar(port=8765):
    """Usado pelo RemotoX quando 'Este PC é o servidor' está marcado."""
    server = await serve(handler, "0.0.0.0", port, max_size=MAX_MSG,
                         process_request=health, ping_interval=20, ping_timeout=40)
    log.info("RemotoX relay ouvindo na porta %s", port)
    return server


async def main():
    server = await iniciar(int(os.environ.get("PORT", "8765")))
    await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
