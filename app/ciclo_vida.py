"""Inventário e limpeza explícita da demonstração. Importar este módulo não exclui nada.
A execução é feita pelo job, nunca com privilégios DDL concedidos ao app.
"""
import hashlib
import io
import json
from datetime import datetime, timezone
from pathlib import PurePosixPath

import isolamento as iso
from databricks.sdk.errors import NotFound

REGISTRO = ".qlik-recursos.json"


def dados(obj):
    return obj.as_dict() if hasattr(obj, "as_dict") else dict(vars(obj))


def identidade(instalacao, prefixo):
    return f"{iso.identificador(instalacao, 'Instalação')}.{iso.identificador(prefixo, 'Prefixo')}"


def gravar(files, caminho, valor):
    files.upload(caminho, io.BytesIO(json.dumps(valor, ensure_ascii=False, sort_keys=True).encode()), overwrite=True)


def caminho_jornal(instalacao, prefixo, a):
    return f"/Volumes/{instalacao}/{prefixo}_ctrl/arquivos/config/limpezas/{a['catalogo']}_{a['prefixo']}.json"


def validar_destino_novo(w, a, instalacao, prefixo):
    """Antes de qualquer DDL, recusa namespaces preexistentes sem procedência."""
    if not a.get("interface_v2"):
        return
    registro = iso.ler_json_sdk(w.files, f"{a['volume']}/{REGISTRO}")
    if registro:
        if registro.get("instalacao") != identidade(instalacao, prefixo) or registro.get("modo") != a["modo"]:
            raise ValueError("Destino já reservado a outra instalação/modo.")
        return
    for r in a["recursos"]:
        if r["tipo"] != "schema":
            continue
        try:
            w.schemas.get(full_name=r["nome"])
        except NotFound:
            continue
        raise ValueError("Schema existente sem registro de criação pelo acelerador: " + r["nome"] + ". Nenhum asset será adotado para exclusão automática.")


def registrar(w, a, instalacao, prefixo, app_nome, diretorio_trabalho):
    """Reserva somente namespaces V2 explícitos; nunca adota uma demonstração legada."""
    if not a.get("interface_v2"):
        return
    caminho = f"{a['volume']}/{REGISTRO}"
    existente = iso.ler_json_sdk(w.files, caminho)
    chave = identidade(instalacao, prefixo)
    if existente and (existente.get("instalacao") != chave or existente.get("modo") != a["modo"]):
        raise ValueError("O destino pertence a outra instalação ou modo; não será adotado.")
    if a["modo"] == "demo" and not existente and iso.listar_sdk(w.files, a["entrada"]):
        raise ValueError("A entrada da demo já contém arquivos sem registro de criação. Nada será adotado para exclusão automática.")
    schemas = {}
    for r in a["recursos"]:
        if r["tipo"] != "schema":
            continue
        s = dados(w.schemas.get(full_name=r["nome"]))
        if not s.get("schema_id") or not s.get("owner"):
            raise ValueError("Não foi possível comprovar a identidade do schema " + r["nome"])
        anterior = (existente or {}).get("schemas", {}).get(r["nome"])
        if anterior and anterior != {k: s[k] for k in ("schema_id", "owner")}:
            raise ValueError("A identidade/propriedade de um schema mudou: " + r["nome"])
        schemas[r["nome"]] = {k: s[k] for k in ("schema_id", "owner")}
    volumes = {}
    for r in a["recursos"]:
        if r["tipo"] == "volume":
            info = dados(w.volumes.read(name=r["nome"]))
            volumes[r["nome"]] = {"id": _id(info, ("volume_id",)), "owner": info.get("owner")}
            anterior = (existente or {}).get("volumes", {}).get(r["nome"])
            if anterior and anterior != volumes[r["nome"]]:
                raise ValueError("Volume recriado ou proprietário alterado: " + r["nome"])
    app = dados(w.apps.get(app_nome)) if app_nome else {}
    registro = {"versao": 1, "instalacao": chave, "modo": a["modo"], "catalogo": a["catalogo"],
                "prefixo": a["prefixo"], "entrada": a["entrada"], "volume": a["volume"],
                "schemas": schemas, "volumes": volumes, "app": app_nome,
                "service_principal": app.get("service_principal_client_id"), "recursos_compartilhados": app.get("resources", []),
                "diretorio_trabalho": diretorio_trabalho, "pipelines": (existente or {}).get("pipelines", []),
                "objetos": (existente or {}).get("objetos", {})}
    gravar(w.files, caminho, registro)


def anotar_objeto(w, a, tipo, nome):
    """Registra a identidade logo após a criação; objetos acrescentados por fora bloqueiam limpeza."""
    if not a.get("interface_v2") or a["modo"] != "demo":
        return
    caminho = f"{a['volume']}/{REGISTRO}"
    registro = iso.ler_json_sdk(w.files, caminho)
    if not registro:
        raise ValueError("Demonstração sem registro de procedência; prepare a estrutura antes de criar objetos.")
    if nome.rsplit(".", 1)[0] not in registro["schemas"]:
        raise ValueError("Objeto criado fora dos schemas registrados da demo: " + nome)
    if tipo == "função":
        info = dados(w.functions.get(name=nome))
        chave = _id(info, ("function_id", "created_at"))
    else:
        tipo = "tabela/view"
        info = dados(w.tables.get(full_name=nome))
        chave = _id(info, ("table_id",))
    registro.setdefault("objetos", {})[nome] = {"tipo": tipo, "id": chave, "owner": info.get("owner")}
    gravar(w.files, caminho, registro)


def anotar_pipeline(w, a, pipeline_id):
    registro = iso.ler_json_sdk(w.files, f"{a['volume']}/{REGISTRO}")
    if not registro:
        return  # instalações antigas não ganham permissão de limpeza implicitamente
    if pipeline_id not in registro["pipelines"]:
        registro["pipelines"].append(pipeline_id)
        gravar(w.files, f"{a['volume']}/{REGISTRO}", registro)


def anotar_dashboard(w, a, dashboard_id):
    """Dashboards AI/BI criados pelo passo 09 na demo entram no registro de procedência."""
    registro = iso.ler_json_sdk(w.files, f"{a['volume']}/{REGISTRO}")
    if not registro:
        return
    if dashboard_id not in registro.setdefault("dashboards", []):
        registro["dashboards"].append(dashboard_id)
        gravar(w.files, f"{a['volume']}/{REGISTRO}", registro)


def _id(info, campos):
    for nome in campos:
        if info.get(nome) is not None:
            return str(info[nome])
    raise ValueError("Recurso sem identificador estável; limpeza bloqueada.")


def planejar(w, a, instalacao, prefixo):
    if a["modo"] != "demo":
        raise ValueError("A limpeza automática está disponível somente no modo Demonstração.")
    registro = iso.ler_json_sdk(w.files, f"{a['volume']}/{REGISTRO}")
    if not registro:
        jornal = iso.ler_json_sdk(w.files, caminho_jornal(instalacao, prefixo, a))
        registro = (jornal or {}).get("registro")
    preservados = [{"tipo": "catálogo", "nome": a["catalogo"], "motivo": "Catálogos existentes nunca são excluídos"},
                   {"tipo": "controle administrativo", "nome": f"{instalacao}.{prefixo}_ctrl", "motivo": "Configuração, auditoria e app continuam disponíveis"},
                   {"tipo": "fontes de desenvolvimento", "nome": "Todos os dados fora dos schemas da demo", "motivo": "Não pertencem à demonstração"}]
    if not registro:
        return {"itens": [], "preservados": preservados, "bloqueios": [], "avisos": ["Nenhuma demonstração gerenciada foi preparada neste destino. Nada será excluído."],
                "plano_id": None, "confirmacao": "", "proprietario": None}
    if (registro.get("instalacao") != identidade(instalacao, prefixo) or registro.get("modo") != "demo"
        or registro.get("catalogo") != a["catalogo"] or registro.get("prefixo") != a["prefixo"]
        or registro.get("entrada") != a["entrada"] or registro.get("volume") != a["volume"]):
        raise ValueError("O registro de recursos não corresponde ao modo/destino selecionado. Limpeza bloqueada.")
    esperados = {r["nome"] for r in a["recursos"] if r["tipo"] == "schema"}
    if set(registro["schemas"]) != esperados or f"{instalacao}.{prefixo}_ctrl" in esperados:
        raise ValueError("Escopo de schemas inválido. Nenhum recurso administrativo pode entrar na limpeza.")
    itens, bloqueios = [], []
    owners = {s["owner"].casefold() for s in registro["schemas"].values()}
    def item(tipo, nome, id_, **extra):
        itens.append({"tipo": tipo, "nome": nome, "id": str(id_), **extra})
    for nome, esperado in sorted(registro["schemas"].items()):
        try:
            s = dados(w.schemas.get(full_name=nome))
        except NotFound:
            continue
        if {k: s.get(k) for k in ("schema_id", "owner")} != esperado:
            bloqueios.append("Schema recriado ou proprietário alterado: " + nome)
            continue
        owners.add(s["owner"].casefold())
        cat, sch = nome.split(".")
        for obj in w.tables.list(catalog_name=cat, schema_name=sch):
            d = dados(obj); fqn = d.get("full_name") or f"{nome}.{d['name']}"
            if fqn.rsplit(".", 1)[0] != nome:
                raise ValueError("Objeto fora do escopo reservado")
            obj_id = _id(d, ("table_id",))
            origem = registro.get("objetos", {}).get(fqn)
            if not origem or origem.get("tipo") != "tabela/view" or origem.get("id") != obj_id or origem.get("owner") != d.get("owner"):
                bloqueios.append("Tabela/view sem procedência confirmada ou recriada: " + fqn)
                continue
            item("tabela/view", fqn, obj_id, subtipo=d.get("table_type", ""), owner=d.get("owner"))
        for obj in w.functions.list(catalog_name=cat, schema_name=sch):
            d = dados(obj); fqn = d.get("full_name") or f"{nome}.{d['name']}"
            if fqn.rsplit(".", 1)[0] != nome:
                raise ValueError("Função fora do escopo reservado")
            obj_id = _id(d, ("function_id", "created_at"))
            origem = registro.get("objetos", {}).get(fqn)
            if not origem or origem.get("tipo") != "função" or origem.get("id") != obj_id or origem.get("owner") != d.get("owner"):
                bloqueios.append("Função sem procedência confirmada ou recriada: " + fqn)
                continue
            item("função", fqn, obj_id, owner=d.get("owner"))
        for obj in w.volumes.list(catalog_name=cat, schema_name=sch):
            d = dados(obj); fqn = d.get("full_name") or f"{nome}.{d['name']}"
            if fqn not in {r["nome"] for r in a["recursos"] if r["tipo"] == "volume"}:
                bloqueios.append("Volume não criado pelo acelerador: " + fqn)
                continue
            origem_volume = registro.get("volumes", {}).get(fqn)
            if not origem_volume or origem_volume["id"] != _id(d, ("volume_id",)) or origem_volume.get("owner") != d.get("owner"):
                bloqueios.append("Volume sem procedência confirmada ou recriado: " + fqn)
                continue
            raiz = "/Volumes/" + fqn.replace(".", "/")
            arquivos = iso.listar_sdk(w.files, raiz)
            for f in arquivos:
                # Mostrar inclusive registro e arquivos de controle; nenhum truncamento de inventário.
                item("arquivo", raiz + "/" + f["caminho"], json.dumps([f["bytes"], f["modificado"]]), bytes=f["bytes"])
            marcador = iso.ler_json_sdk(w.files, raiz + "/" + iso.MARCADOR)
            if marcador is not None:
                item("arquivo", raiz + "/" + iso.MARCADOR, hashlib.sha256(json.dumps(marcador, sort_keys=True).encode()).hexdigest(), marcador=True)
            item("volume", fqn, _id(d, ("volume_id",)), raiz=raiz, owner=d.get("owner"))
        item("schema", nome, esperado["schema_id"], owner=esperado["owner"])
    if len(owners) > 1:
        bloqueios.append("Os schemas possuem proprietários diferentes; não será feita limpeza automática.")
    # Arquivos inesperados na entrada da demo nunca são apagados automaticamente.
    entrada = iso.listar_sdk(w.files, a["entrada"])
    desconhecidos = sorted({PurePosixPath(f["caminho"]).name for f in entrada} - iso.ARQUIVOS_DEMO)
    if desconhecidos:
        bloqueios.append("Arquivos não reconhecidos como demo na entrada: " + ", ".join(desconhecidos))
    for pid in registro.get("pipelines", []):
        try:
            p = dados(w.pipelines.get(pipeline_id=pid))
        except NotFound:
            continue
        spec = p.get("spec", {})
        esperado_final = f"_{a['catalogo']}_{a['prefixo']}_demo"
        if spec.get("catalog") != a["catalogo"] or not spec.get("name", "").endswith(esperado_final):
            bloqueios.append("Pipeline fora do escopo: " + pid)
            continue
        estado = p.get("state", "")
        if estado not in ("IDLE", "FAILED", "DELETED", ""):
            bloqueios.append("Pare ou aguarde encerrar o pipeline antes da limpeza: " + pid)
        item("pipeline", pid, pid, detalhe=spec.get("name", ""),
             assinatura=hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest())
    raiz_ws = registro.get("diretorio_trabalho", "")
    sufixo = f"/execucoes/{a['catalogo']}_{a['prefixo']}_demo"
    if not raiz_ws.startswith("/Workspace/") or not raiz_ws.endswith(sufixo) or ".." in raiz_ws.split("/"):
        raise ValueError("Diretório gerado inválido; o código da instalação não será excluído.")
    def workspace(pasta):
        try:
            entradas = list(w.workspace.list(path=pasta))
        except NotFound:
            return
        for obj in entradas:
            d = dados(obj); caminho = d["path"]
            if not (caminho.startswith(raiz_ws + "/") or caminho.startswith(raiz_ws.removeprefix("/Workspace") + "/")):
                raise ValueError("Arquivo de workspace fora do escopo")
            if d.get("object_type") == "DIRECTORY":
                workspace(caminho)
            item("workspace", caminho, _id(d, ("object_id",)))
    workspace(raiz_ws)
    try:
        raiz_info = dados(w.workspace.get_status(path=raiz_ws))
        item("workspace", raiz_ws, _id(raiz_info, ("object_id",)))
    except NotFound:
        pass
    preservados.append({"tipo": "app", "nome": registro.get("app") or "Acelerador", "motivo": "O botão limpa a demo, não desinstala o app"})
    for r in registro.get("recursos_compartilhados", []):
        tipo = next((k for k in ("sql_warehouse", "job", "serving_endpoint") if r.get(k)), None)
        if tipo:
            info = r[tipo]
            preservados.append({"tipo": tipo, "nome": str(info.get("id") or info.get("name")), "motivo": "Recurso da instalação ou compartilhado; preservado"})
    itens.sort(key=lambda r: (r["tipo"], r["nome"]))
    confirmacao = f"EXCLUIR DEMONSTRACAO {a['catalogo']}.{a['prefixo']}"
    assinatura = {"instalacao": identidade(instalacao, prefixo), "registro": registro, "itens": itens, "bloqueios": bloqueios}
    plano_id = hashlib.sha256(json.dumps(assinatura, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return {"itens": itens, "preservados": preservados, "bloqueios": bloqueios, "avisos": [],
            "plano_id": plano_id, "confirmacao": confirmacao, "proprietario": next(iter(owners), None), "registro": registro}


def validar_confirmacao(plano, plano_id, confirmacao, confirmado):
    if plano["bloqueios"]:
        raise ValueError(" ".join(plano["bloqueios"]))
    if not plano["itens"] or not plano_id or plano_id != plano.get("plano_id"):
        raise ValueError("O inventário mudou ou está vazio. Atualize a lista antes de confirmar.")
    if not confirmado or confirmacao != plano["confirmacao"]:
        raise ValueError("Confirme a exclusão e digite exatamente a frase exibida.")


def executar(w, a, instalacao, prefixo, plano_id, confirmacao, confirmado):
    """Só esta função exclui; o chamador deve ser o notebook de limpeza confirmado."""
    plano = planejar(w, a, instalacao, prefixo)
    validar_confirmacao(plano, plano_id, confirmacao, confirmado)
    # Guarda a procedência fora do destino removido, para retomar uma falha parcial com novo inventário.
    jornal_path = caminho_jornal(instalacao, prefixo, a)
    w.files.create_directory(jornal_path.rsplit("/", 1)[0])
    jornal = {"registro": plano["registro"], "plano_id": plano_id, "estado": "executando", "excluidos": [],
              "inicio": datetime.now(timezone.utc).isoformat()}
    gravar(w.files, jornal_path, jornal)
    prioridade = {"pipeline": 0, "tabela/view": 1, "função": 2, "arquivo": 3, "volume": 4, "schema": 6, "workspace": 5}
    itens = sorted(plano["itens"], key=lambda x: (prioridade[x["tipo"]], -x["nome"].count("/"), x["nome"]))
    try:
        for obj in itens:
            nome, tipo = obj["nome"], obj["tipo"]
            try:
                if tipo == "pipeline":
                    atual = dados(w.pipelines.get(pipeline_id=nome)).get("spec", {})
                    if hashlib.sha256(json.dumps(atual, sort_keys=True).encode()).hexdigest() != obj["assinatura"]:
                        raise ValueError("Pipeline alterado depois da confirmação: " + nome)
                    w.pipelines.delete(pipeline_id=nome, cascade=False, force=False)
                elif tipo == "tabela/view":
                    atual = dados(w.tables.get(full_name=nome))
                    if _id(atual, ("table_id",)) != obj["id"] or atual.get("owner") != obj.get("owner"):
                        raise ValueError("Tabela/view foi recriada depois da confirmação: " + nome)
                    w.tables.delete(full_name=nome)
                elif tipo == "função":
                    atual = dados(w.functions.get(name=nome))
                    if _id(atual, ("function_id", "created_at")) != obj["id"] or atual.get("owner") != obj.get("owner"):
                        raise ValueError("Função mudou depois da confirmação: " + nome)
                    w.functions.delete(name=nome, force=False)
                elif tipo == "arquivo":
                    if obj.get("marcador"):
                        atual = iso.ler_json_sdk(w.files, nome)
                        arquivo_id = hashlib.sha256(json.dumps(atual, sort_keys=True).encode()).hexdigest()
                    else:
                        pai, arquivo = nome.rsplit("/", 1)
                        atual = next((f for f in w.files.list_directory_contents(pai) if f.name == arquivo), None)
                        if atual is None:
                            raise NotFound("Arquivo já removido")
                        arquivo_id = json.dumps([atual.file_size or 0, int(atual.last_modified or 0)])
                    if arquivo_id != obj["id"]:
                        raise ValueError("Arquivo alterado depois da confirmação: " + nome)
                    w.files.delete(file_path=nome)
                elif tipo == "volume":
                    atual = dados(w.volumes.read(name=nome))
                    if _id(atual, ("volume_id",)) != obj["id"] or atual.get("owner") != obj.get("owner") or iso.listar_sdk(w.files, obj["raiz"]):
                        raise ValueError("Volume mudou ou recebeu novos arquivos: " + nome)
                    w.volumes.delete(name=nome)
                elif tipo == "schema":
                    atual = dados(w.schemas.get(full_name=nome))
                    if _id(atual, ("schema_id",)) != obj["id"] or atual.get("owner") != obj.get("owner"):
                        raise ValueError("Schema foi recriado depois da confirmação: " + nome)
                    w.schemas.delete(full_name=nome, force=False)  # RESTRICT; nunca CASCADE
                elif tipo == "workspace":
                    atual = dados(w.workspace.get_status(path=nome))
                    if _id(atual, ("object_id",)) != obj["id"]:
                        raise ValueError("Arquivo gerado foi substituído: " + nome)
                    w.workspace.delete(path=nome, recursive=False)
            except NotFound:
                pass  # ex.: pipeline removeu uma de suas tabelas já inventariadas
            jornal["excluidos"].append({"tipo": tipo, "nome": nome})
            gravar(w.files, jornal_path, jornal)
        jornal["estado"] = "concluido"
    except Exception as erro:
        jornal["estado"], jornal["erro"] = "falhou", str(erro)
        raise
    finally:
        gravar(w.files, jornal_path, jornal)
    return {"estado": jornal["estado"], "excluidos": jornal["excluidos"], "preservados": plano["preservados"]}
