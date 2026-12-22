"""Contrato de isolamento compartilhado pelos notebooks e pelo app (sem SDK/Spark).
A cópia em app/isolamento.py é verificada pela suíte de testes de distribuição.
"""
import hashlib
import json
import re
from pathlib import PurePosixPath

MARCADOR = ".qlik-ambiente.json"
ARQUIVOS_DEMO = {
    "EXT_ERP_Saude.qvs", "TRF_CustoAssistencial.qvs", "TRF_Sinistralidade.qvs",
    "APP_PainelCustoAssistencial.qvs", "APP_PainelCustoAssistencial_medidas.json",
    "APP_PainelCustoAssistencial_pastas.json",
    "EXT_ContaMedicaItem.qvd", "EXT_Reembolso.qvd", "EXT_Procedimento.qvd",
    "EXT_Beneficiario.qvd", "EXT_Prestador.qvd", "EXT_Mensalidade.qvd",
    "FatoCustoAssistencial.qvd", "FatoSinistralidade.qvd", "DimProcedimento.qvd",
    "hypercube_custo_competencia_guia.csv", "hypercube_sinistralidade_competencia.csv",
    "inventario_qvds.csv",
}
SINAIS_DEMO = ARQUIVOS_DEMO - {"inventario_qvds.csv"}
PASTAS = {k: k for k in ("inventario", "scripts", "apps", "qvd")}


def identificador(valor, rotulo):
    if not isinstance(valor, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", valor):
        raise ValueError(f"{rotulo}: use letras, números e sublinhado, começando por letra.")
    return valor


def caminho_volume(valor):
    if not isinstance(valor, str) or "\\" in valor:
        raise ValueError("Informe um caminho /Volumes/catalogo/schema/volume[/pasta].")
    partes = valor.rstrip("/").split("/")
    if len(partes) < 5 or partes[:2] != ["", "Volumes"] or any(p in ("", ".", "..") for p in partes[2:]):
        raise ValueError("Informe um caminho absoluto /Volumes/catalogo/schema/volume[/pasta], sem . ou ...")
    return "/".join(partes)


def rotulo_modo(modo):
    return "Demonstração" if modo == "demo" else "Ambiente de desenvolvimento"


def resolver_ambiente(cfg, catalogo_instalacao, prefixo, modo=None):
    """V2: modo primeiro; demo usa um catálogo; desenvolvimento separa entrada e saída.
    O valor interno cliente é mantido para compatibilidade com instalações anteriores.
    """
    identificador(catalogo_instalacao, "Catálogo da instalação")
    identificador(prefixo, "Prefixo")
    amb, iso, ent = cfg.get("ambiente", {}), cfg.get("isolamento", {}), cfg.get("entrada", {})
    escolhido = modo or amb.get("modo") or "cliente"
    if escolhido == "desenvolvimento":
        escolhido = "cliente"
    if escolhido not in ("demo", "cliente"):
        raise ValueError("Escolha Demonstração ou Ambiente de desenvolvimento.")
    v2 = iso.get("versao_interface") == 2
    desenvolvimento = iso.get("catalogo_saida") or iso.get("catalogo_cliente") or catalogo_instalacao
    demo = iso.get("catalogo_demo")
    identificador(desenvolvimento, "Catálogo de saída")
    if demo:
        identificador(demo, "Catálogo da demonstração")
        if not v2 and demo.casefold() == desenvolvimento.casefold():
            raise ValueError("Demo e desenvolvimento precisam de catálogos diferentes nesta configuração legada.")
    if escolhido == "demo" and not demo:
        raise ValueError("Selecione o catálogo da demonstração em Entrada de dados; seus schemas serão exclusivos. Nenhum dado fictício será gerado antes disso.")
    catalogo = demo if escolhido == "demo" else desenvolvimento
    cat_entrada = catalogo if escolhido == "demo" or not v2 else (iso.get("catalogo_entrada") or catalogo)
    identificador(cat_entrada, "Catálogo de entrada")
    prefixo_dados = f"{prefixo}_{'demo' if escolhido == 'demo' else 'dev'}" if v2 else prefixo
    controle = f"{catalogo}.{prefixo_dados}_ctrl"
    volume = f"/Volumes/{catalogo}/{prefixo_dados}_ctrl/arquivos"
    volume_entrada = f"/Volumes/{cat_entrada}/{prefixo_dados}_entrada/arquivos" if v2 else f"{volume}/entrada/{escolhido}"
    entrada = iso.get(f"volume_{escolhido}") or (None if v2 else ent.get("volume")) or volume_entrada
    entrada = caminho_volume(entrada)
    if entrada == volume:
        raise ValueError("Use o volume de entrada, não a raiz do volume administrativo. Os arquivos legados serão preservados.")
    if escolhido == "demo" and v2 and entrada != volume_entrada:
        raise ValueError("A demonstração usa somente seu próprio volume de entrada gerenciado.")
    outro = iso.get(f"volume_{'cliente' if escolhido == 'demo' else 'demo'}")
    if outro:
        outro = caminho_volume(outro)
        if entrada == outro or entrada.startswith(outro + "/") or outro.startswith(entrada + "/"):
            raise ValueError("As pastas de demo e desenvolvimento não podem se sobrepor.")
    if entrada.split("/")[2].casefold() != cat_entrada.casefold():
        raise ValueError(f"A entrada deve estar no catálogo {cat_entrada}; os arquivos antigos serão preservados.")
    pastas = {}
    for k, padrao in PASTAS.items():
        nome = ent.get("pasta_" + k) or padrao
        if not isinstance(nome, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", nome):
            raise ValueError(f"Subpasta {k} inválida: informe um nome sem barras.")
        pastas[k] = f"{entrada}/{nome}"
    if len(set(pastas.values())) != len(pastas):
        raise ValueError("Cada tipo de arquivo precisa de uma subpasta diferente.")
    bronze = amb.get("schema_bronze") if escolhido == "cliente" else None
    if bronze:
        if len(bronze.split(".")) != 2:
            raise ValueError("Origem Bronze deve ser catalogo.schema.")
        for parte in bronze.split("."):
            identificador(parte, "Origem Bronze")
        # O catálogo das tabelas ingeridas é independente do catálogo dos arquivos.
        # Schemas da demo continuam proibidos como fontes de desenvolvimento abaixo.
        if not v2 and demo and bronze.split(".")[0].casefold() == demo.casefold():
            raise ValueError("As origens de desenvolvimento não podem apontar para o catálogo da demo legada.")
    entrada_gerenciada = v2 and entrada == volume_entrada
    if v2 and escolhido == "cliente":
        if bronze and bronze.split(".")[1].casefold().startswith(f"{prefixo}_demo_".casefold()):
            raise ValueError("O ambiente de desenvolvimento não pode usar schemas da demonstração como origem.")
        if entrada.split("/")[3].casefold().startswith(f"{prefixo}_demo_".casefold()):
            raise ValueError("O ambiente de desenvolvimento não pode usar o volume de entrada da demonstração.")
    recursos = [{"tipo": "schema", "nome": f"{cat_entrada}.{prefixo_dados}_entrada", "finalidade": "Arquivos exportados do Qlik"}] if entrada_gerenciada else []
    descricoes = {"bronze": "Origens sintéticas da demo" if escolhido == "demo" else "Bronze local quando não há origem externa",
                  "silver": "Transformações intermediárias", "gold": "Tabelas finais e métricas",
                  "sandbox": "Validação do código antes de publicar", "ctrl": "Controle, revisão e resultados da execução"}
    for sufixo, descricao in descricoes.items():
        if sufixo == "bronze" and bronze:
            continue
        recursos.append({"tipo": "schema", "nome": f"{catalogo}.{prefixo_dados}_{sufixo}", "finalidade": descricao})
    if entrada_gerenciada:
        recursos.append({"tipo": "volume", "nome": f"{cat_entrada}.{prefixo_dados}_entrada.arquivos", "finalidade": "Scripts, QVDs e medidas enviados; subpastas organizadas automaticamente"})
    elif v2:
        recursos.append({"tipo": "volume existente (preservado)", "nome": ".".join(entrada.split("/")[2:5]), "finalidade": "Origem existente: não será criada, movida ou excluída"})
    recursos.append({"tipo": "volume", "nome": f"{controle}.arquivos", "finalidade": "Bundle, glossário e arquivos de controle; não é necessário digitar uma pasta"})
    return {"modo": escolhido, "modo_rotulo": rotulo_modo(escolhido), "catalogo": catalogo,
            "catalogo_entrada": cat_entrada, "prefixo": prefixo_dados, "prefixo_instalacao": prefixo,
            "controle": controle, "volume": volume, "entrada": entrada, "pastas": pastas,
            "entrada_gerenciada": entrada_gerenciada,
            "bronze": bronze or f"{catalogo}.{prefixo_dados}_bronze",
            "catalogo_demo": demo, "catalogo_cliente": desenvolvimento, "recursos": recursos, "interface_v2": v2}


def vinculo(ambiente):
    return {"versao": 1, **{k: ambiente[k] for k in ("modo", "catalogo", "prefixo", "entrada")}}


def conferir(ambiente, arquivos, marcador=None, catalogo_marcador=None):
    """Relatório determinístico. Erros de listagem devem ser propagados pelo chamador."""
    bloqueios, avisos = [], []
    esperado = vinculo(ambiente)
    if marcador is not None and marcador != esperado:
        bloqueios.append("Esta pasta está vinculada a outro ambiente/instalação. Escolha uma pasta nova; nada será apagado.")
    if catalogo_marcador is not None:
        if catalogo_marcador.get("modo") != ambiente["modo"] or catalogo_marcador.get("catalogo") != ambiente["catalogo"]:
            bloqueios.append("Este destino já foi reservado ao outro modo. Escolha outro catálogo.")
    nomes = {PurePosixPath(a["caminho"]).name for a in arquivos}
    demo = sorted(nomes & SINAIS_DEMO)
    if ambiente["modo"] == "cliente" and demo:
        bloqueios.append("Possíveis arquivos de demonstração na entrada do cliente: " + ", ".join(demo) + ". Separe os arquivos reais em uma nova pasta, sem apagar o conteúdo antigo.")
    if ambiente["modo"] == "demo":
        desconhecidos = sorted(nomes - ARQUIVOS_DEMO)
        if desconhecidos:
            bloqueios.append("Há arquivos fora da amostra na pasta da demo: " + ", ".join(desconhecidos[:20]) + ". A geração fictícia foi bloqueada.")
        if arquivos and marcador is None:
            bloqueios.append("A pasta da demo já contém arquivos e não tem vínculo de origem. Use uma pasta vazia; não vamos sobrescrever conteúdo sem procedência.")
    elif arquivos and marcador is None:
        avisos.append("A pasta já contém arquivos sem vínculo de origem. Confira a lista e confirme explicitamente o reaproveitamento antes de executar.")
    if not arquivos:
        avisos.append("A pasta está vazia ou ainda não existe. Preparar destino cria apenas estrutura; arquivos de cliente nunca são simulados.")
    assinatura = {"ambiente": esperado, "arquivos": sorted(arquivos, key=lambda a: a["caminho"]),
                  "marcador": marcador, "catalogo_marcador": catalogo_marcador}
    chave = hashlib.sha256(json.dumps(assinatura, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"ambiente": ambiente, "arquivos": arquivos, "total": len(arquivos), "sinais_demo": demo,
            "bloqueios": bloqueios, "avisos": avisos, "ok": not bloqueios, "conferencia_id": chave,
            "marcador": marcador}


def exigir_confirmacao(relatorio, chave, confirmado):
    if relatorio["bloqueios"]:
        raise ValueError(" ".join(relatorio["bloqueios"]))
    if not confirmado or not chave:
        raise ValueError("Confira catálogo, pastas e arquivos na tela Entrada de dados e confirme antes de executar.")
    if chave != relatorio["conferencia_id"]:
        raise ValueError("Os arquivos ou o destino mudaram desde a conferência. Confira novamente antes de executar.")


def listar_local(raiz):
    """Só metadados; mesmos campos e milissegundos da Files API."""
    import os
    registros = []
    def visitar(pasta):
        try:
            itens = list(os.scandir(pasta))
        except FileNotFoundError:
            return
        for item in itens:
            if item.is_symlink():
                raise ValueError("Link simbólico não permitido na entrada: " + item.path)
            if item.is_dir():
                visitar(item.path)
            elif item.name != MARCADOR:
                s = item.stat()
                registros.append({"caminho": item.path[len(raiz.rstrip("/")) + 1:], "bytes": s.st_size,
                                  "modificado": s.st_mtime_ns // 1_000_000})
            if len(registros) > 10000:
                raise ValueError("Entrada excede 10 mil arquivos. Separe uma pasta para a onda.")
    visitar(raiz)
    return sorted(registros, key=lambda a: a["caminho"])


def ler_json_local(caminho):
    try:
        with open(caminho, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None


def gravar_vinculo_local(ambiente):
    """Vincula destino vazio/conferido, sem sobrescrever identidade anterior."""
    import os
    for raiz, registro in ((ambiente["volume"], {"versao": 1, "modo": ambiente["modo"], "catalogo": ambiente["catalogo"]}),
                           (ambiente["entrada"], vinculo(ambiente))):
        os.makedirs(raiz, exist_ok=True)
        caminho = f"{raiz}/{MARCADOR}"
        try:
            with open(caminho, "x", encoding="utf-8") as f:
                json.dump(registro, f, ensure_ascii=False, sort_keys=True)
        except FileExistsError:
            if ler_json_local(caminho) != registro:
                raise ValueError("Vínculo de ambiente diferente no destino: " + caminho)


def listar_sdk(files, raiz):
    """App e notebook usam a mesma origem de mtime: Files API, não o FUSE."""
    from databricks.sdk.errors import NotFound
    registros = []
    def visitar(pasta):
        try:
            itens = list(files.list_directory_contents(pasta))
        except NotFound:
            return
        for item in itens:
            caminho = pasta.rstrip("/") + "/" + item.name
            if item.is_directory:
                visitar(caminho)
            elif item.name != MARCADOR:
                registros.append({"caminho": caminho[len(raiz.rstrip('/')) + 1:],
                                  "bytes": item.file_size or 0, "modificado": int(item.last_modified or 0)})
            if len(registros) > 10000:
                raise ValueError("Entrada excede 10 mil arquivos. Separe uma pasta para a onda.")
    visitar(raiz)
    return sorted(registros, key=lambda a: a["caminho"])


def ler_json_sdk(files, caminho):
    from databricks.sdk.errors import NotFound
    try:
        bruto = files.download(caminho).contents.read()
    except NotFound:
        return None
    return json.loads(bruto)


def conferir_sdk(cliente, ambiente):
    return conferir(ambiente, listar_sdk(cliente.files, ambiente["entrada"]),
                    ler_json_sdk(cliente.files, f"{ambiente['entrada']}/{MARCADOR}"),
                    ler_json_sdk(cliente.files, f"{ambiente['volume']}/{MARCADOR}"))


def conferir_local(ambiente):
    return conferir(ambiente, listar_local(ambiente["entrada"]),
                    ler_json_local(f"{ambiente['entrada']}/{MARCADOR}"),
                    ler_json_local(f"{ambiente['volume']}/{MARCADOR}"))
