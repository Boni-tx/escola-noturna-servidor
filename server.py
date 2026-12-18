"""
Servidor online da Escola Noturna (retransmissão).

Ninguém precisa abrir porta: quem cria a sala e os amigos se conectam AQUI (WebSocket, porta 443 no Render)
e este servidor só repassa as mensagens entre eles.

    criar sala:  wss://SEU-SERVICO.onrender.com/ws?criar=1     -> recebe {"t":"_sala","codigo":"KXP4"}
    entrar:      wss://SEU-SERVICO.onrender.com/ws?entrar=KXP4 -> recebe {"t":"_ok"} ou {"t":"_erro",...}

Anfitrião -> servidor:  "3|{json}"  manda para o amigo 3   ·   "x|3" expulsa o amigo 3
Servidor -> anfitrião:  {"t":"_novo","c":3}  {"t":"_de","c":3,"m":{...}}  {"t":"_saiu","c":3}
Amigo <-> servidor:     JSON puro (o servidor repassa para o anfitrião)
"""
import json
import os
import random
import string

from aiohttp import WSMsgType, web

salas = {}   # codigo -> {"host": ws, "clientes": {cid: ws}, "prox": 1}


def novo_codigo():
    while True:
        c = "".join(random.choice("ABCDEFGHJKLMNPQRSTUVWXYZ23456789") for _ in range(4))
        if c not in salas:
            return c


async def inicio(_req):
    return web.Response(text=f"Escola Noturna - servidor online funcionando. Salas abertas: {len(salas)}")


async def ws_handler(req):
    ws = web.WebSocketResponse(heartbeat=20, max_msg_size=8 * 1024 * 1024)
    await ws.prepare(req)
    if "criar" in req.query:                                   # ---- anfitrião
        codigo = novo_codigo()
        sala = salas[codigo] = {"host": ws, "clientes": {}, "prox": 1}
        await ws.send_str(json.dumps({"t": "_sala", "codigo": codigo}))
        try:
            async for msg in ws:
                if msg.type != WSMsgType.TEXT:
                    continue
                alvo, _, resto = msg.data.partition("|")
                if alvo == "x":
                    c = sala["clientes"].pop(int(resto), None)
                    if c is not None:
                        await c.close()
                else:
                    c = sala["clientes"].get(int(alvo))
                    if c is not None and not c.closed:
                        await c.send_str(resto)
        finally:
            salas.pop(codigo, None)
            for c in list(sala["clientes"].values()):
                await c.close()
        return ws
    codigo = req.query.get("entrar", "").strip().upper()      # ---- amigo
    sala = salas.get(codigo)
    if sala is None:
        await ws.send_str(json.dumps({"t": "_erro", "msg": f"Sala {codigo} não encontrada. Confira o código."}))
        await ws.close()
        return ws
    cid = sala["prox"]
    sala["prox"] += 1
    sala["clientes"][cid] = ws
    await ws.send_str(json.dumps({"t": "_ok"}))
    host = sala["host"]
    await host.send_str(json.dumps({"t": "_novo", "c": cid}))
    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT and not host.closed:
                await host.send_str('{"t":"_de","c":%d,"m":%s}' % (cid, msg.data))
    finally:
        sala["clientes"].pop(cid, None)
        if not host.closed:
            await host.send_str(json.dumps({"t": "_saiu", "c": cid}))
    return ws


app = web.Application()
app.router.add_get("/", inicio)
app.router.add_get("/ws", ws_handler)

if __name__ == "__main__":
    web.run_app(app, host="0.0.0.0", port=int(os.environ.get("PORT", "10000")))
