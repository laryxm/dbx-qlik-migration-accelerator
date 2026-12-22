"""Parser heurístico de load scripts Qlik (.qvs) e de cabeçalhos de QVD.

Extrai statements, tabelas em memória, QVDs lidos e gravados, fontes de banco,
construções de risco semântico e um score de complexidade por script.
Não executa nada e não lê dados: trabalha só com texto de script e cabeçalho XML.
"""
import copy
import os
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field, asdict

PESOS = {
    "LOAD": 1, "SQL_SELECT": 1, "STORE": 1, "LEFT_JOIN": 3, "INNER_JOIN": 3, "RIGHT_JOIN": 3,
    "OUTER_JOIN": 4, "CONCATENATE": 2, "MAPPING_LOAD": 1, "APPLYMAP": 1, "EXISTS": 3,
    "NOT_EXISTS": 3, "GROUP_BY": 2, "PEEK": 2, "ITERNO": 3, "AUTOGENERATE": 2, "WHILE": 3,
    "FOR": 3, "SECTION_ACCESS": 4, "RANGESUM": 1, "INTERVALMATCH": 5, "AUTONUMBER": 2,
    "HASH": 1, "PREVIOUS": 3, "INCLUDE": 2, "INCREMENTAL": 4, "INLINE": 1, "IF": 0.5,
    "SQL_ORIGEM_FUNCAO": 4, "SQL_ORIGEM_JOIN": 3, "SQL_ORIGEM_AGREGACAO": 3,
}

ALERTAS = {
    "OUTER_JOIN": "Join sem prefixo é FULL OUTER JOIN no Qlik. Converter como FULL OUTER JOIN e tratar nulos dos dois lados.",
    "EXISTS": "Exists(campo) olha todos os valores já carregados no campo em qualquer tabela, na ordem do script. Converter como semi-join contra a união das tabelas carregadas antes.",
    "NOT_EXISTS": "NOT Exists em carga incremental. Substituir pelo controle do conector (CDC ou cursor) ou por AUTO CDC/MERGE.",
    "RANGESUM": "RangeSum trata nulo como zero. Em SQL usar COALESCE antes da operação.",
    "APPLYMAP": "ApplyMap vira LEFT JOIN em tabela de referência com COALESCE para o default.",
    "PEEK": "Peek usado como controle de estado. No Databricks o estado fica no checkpoint ou no SEQUENCE BY.",
    "SECTION_ACCESS": "Section Access vira row filter e column mask no Unity Catalog, com grupos do IdP.",
    "INCREMENTAL": "Padrão incremental Qlik (Peek + NOT Exists + Inner Join). Vira ingestão com CDC ou cursor, não código de transformação.",
    "ITERNO": "Calendário gerado com IterNo/AutoGenerate. Substituir por uma dim_data corporativa única.",
    "SQL_ORIGEM_FUNCAO": "SQL de origem chama função do banco. A regra roda no Oracle, não no Qlik: decidir entre trazer o resultado pela consulta do conector ou reproduzir a função no silver.",
    "SQL_ORIGEM_JOIN": "SQL de origem com join. O QVD de extract já é uma transformação: ingerir as tabelas base e levar o join para o silver, ou manter a consulta no conector.",
    "SQL_ORIGEM_AGREGACAO": "SQL de origem agrega dados. O bronze deixa de ser cópia fiel da fonte: avaliar ingerir o detalhe.",
    "STORE_DINAMICO": "STORE com nome de tabela ou arquivo montado em tempo de execução (variável de SUB/CALL). O QVD não foi identificado: mapear à mão.",
    "DROP_CONDICIONAL": "DROP TABLE dentro de IF cuja condição não foi resolvida estaticamente. O parser manteve a tabela como existente (conservador): confirmar se o DROP executa em produção.",
    "CONCATENATE": "Concatenate alinha por nome de campo e preenche ausentes com nulo. Em SQL, UNION ALL BY NAME ou colunas explícitas.",
}


def _limpar(texto):
    linhas = []
    for ln in texto.splitlines():
        ln = re.sub(r"(?<![:/])//.*$", "", ln)
        linhas.append(ln)
    texto = "\n".join(linhas)
    texto = re.sub(r"/\*.*?\*/", "", texto, flags=re.S)
    return texto


def _statements(texto):
    out, buf, dentro_colchete, dentro_aspas = [], [], 0, None
    for ch in texto:
        if dentro_aspas:
            buf.append(ch)
            if ch == dentro_aspas:
                dentro_aspas = None
            continue
        if ch in ("'", '"'):
            dentro_aspas = ch
        elif ch == "[":
            dentro_colchete += 1
        elif ch == "]":
            dentro_colchete = max(0, dentro_colchete - 1)
        if ch == ";" and dentro_colchete == 0:
            s = "".join(buf).strip()
            if s:
                out.append(s)
            buf = []
        else:
            buf.append(ch)
    s = "".join(buf).strip()
    if s:
        out.append(s)
    return out


_CONTROLE = re.compile(r"^\s*(IF\b.*\bTHEN|ELSEIF\b.*\bTHEN|ELSE|END\s*IF\b.*|FOR\b.*|NEXT\b.*|SUB\b.*|END\s*SUB\b.*|DO\b.*|LOOP\b.*)\s*$", re.I)


def _sem_controle_ex(s):
    """Remove do início do statement as linhas de controle (IF/ENDIF/FOR/NEXT/SUB...), que no Qlik terminam
    no fim da linha, sem ponto e vírgula, e por isso ficam grudadas no statement seguinte.
    Devolve (statement sem controle, linhas de controle removidas, na ordem)."""
    linhas = s.split("\n")
    controles = []
    while linhas and (not linhas[0].strip() or _CONTROLE.match(linhas[0])):
        ln = linhas.pop(0)
        if ln.strip():
            controles.append(ln.strip())
    return "\n".join(linhas).strip(), controles


def _sem_controle(s):
    return _sem_controle_ex(s)[0]


def _avaliar_condicao(cond_bruta, cond_res, incertas):
    """Avalia estaticamente a condição de um IF. Devolve 'V' (verdadeira), 'F' (falsa) ou '?' (desconhecida)."""
    if re.search(r"\$\(", cond_res):
        return "?"
    if any(v in incertas for v in re.findall(r"\$\(([\w\.]+)\)", cond_bruta)):
        return "?"
    c = cond_res.strip()
    while c.startswith("(") and c.endswith(")") and c.count("(") == c.count(")"):
        c = c[1:-1].strip()
    if re.match(r"^-?\d+(\.\d+)?$", c):
        return "V" if float(c) != 0 else "F"
    m = re.match(r"^(True|False)\(\s*\)$", c, flags=re.I)
    if m:
        return "V" if m.group(1).lower() == "true" else "F"
    m = re.match(r"""^(?:'([^']*)'|"([^"]*)")\s*(=|<>)\s*(?:'([^']*)'|"([^"]*)")$""", c)
    if m:
        a = m.group(1) if m.group(1) is not None else m.group(2)
        b = m.group(4) if m.group(4) is not None else m.group(5)
        return "V" if (a.lower() == b.lower()) == (m.group(3) == "=") else "F"
    m = re.match(r"^(-?\d+(?:\.\d+)?)\s*(<=|>=|<>|=|<|>)\s*(-?\d+(?:\.\d+)?)$", c)
    if m:
        a, b = float(m.group(1)), float(m.group(3))
        ok = {"=": a == b, "<>": a != b, "<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b}[m.group(2)]
        return "V" if ok else "F"
    return "?"


def _empilhar_if(cond_bruta, pilha, variaveis, incertas):
    est = _avaliar_condicao(cond_bruta, _resolver(cond_bruta, variaveis), incertas)
    pilha.append({"estado": est, "visto": est})


def _aplicar_controle(linha, pilha, variaveis, incertas):
    """Atualiza a pilha de IF/ELSEIF/ELSE/ENDIF. Estados: V executa, F não executa, ? desconhecido."""
    m = re.match(r"(?is)^IF\b(.*)\bTHEN\s*$", linha)
    if m:
        _empilhar_if(m.group(1), pilha, variaveis, incertas)
        return
    m = re.match(r"(?is)^ELSEIF\b(.*)\bTHEN\s*$", linha)
    if m and pilha:
        f = pilha[-1]
        cond = _avaliar_condicao(m.group(1), _resolver(m.group(1), variaveis), incertas)
        if f["visto"] == "V":
            est = "F"
        elif f["visto"] == "?":
            est = "F" if cond == "F" else "?"
        else:
            est = cond
        f["estado"] = est
        if f["visto"] != "V" and est != "F":
            f["visto"] = est
        return
    if re.match(r"(?i)^ELSE\s*$", linha) and pilha:
        f = pilha[-1]
        f["estado"] = "F" if f["visto"] == "V" else ("?" if f["visto"] == "?" else "V")
        return
    if re.match(r"(?i)^END\s*IF\b", linha) and pilha:
        pilha.pop()


def _contexto(pilha):
    """V = executa com certeza; F = não executa (condição estática falsa); ? = depende de condição desconhecida."""
    estados = [f["estado"] for f in pilha]
    if "F" in estados:
        return "F"
    return "?" if "?" in estados else "V"


def _resolver(s, variaveis):
    for _ in range(3):
        s = re.sub(r"\$\(([\w\.]+)\)", lambda m: variaveis.get(m.group(1), m.group(0)), s)
    return s


def _nome_arquivo(path):
    p = path.strip().strip("[]'\"")
    return p.replace("\\", "/").split("/")[-1]


def _construcoes(s):
    u = s.upper()
    c = []
    checks = [
        ("APPLYMAP", r"\bAPPLYMAP\s*\("), ("NOT_EXISTS", r"\bNOT\s+EXISTS\s*\("),
        ("EXISTS", r"(?<!NOT )\bEXISTS\s*\("), ("GROUP_BY", r"\bGROUP\s+BY\b"),
        ("PEEK", r"\bPEEK\s*\("), ("ITERNO", r"\bITERNO\s*\("), ("AUTOGENERATE", r"\bAUTOGENERATE\b"),
        ("WHILE", r"\bWHILE\b"), ("RANGESUM", r"\bRANGESUM\s*\("), ("INTERVALMATCH", r"\bINTERVALMATCH\b"),
        ("AUTONUMBER", r"\bAUTONUMBER\w*\s*\("), ("HASH", r"\bHASH(128|160|256)\s*\("),
        ("PREVIOUS", r"\bPREVIOUS\s*\("), ("INCLUDE", r"\$\((MUST_)?INCLUDE"), ("INLINE", r"\bINLINE\b"),
        ("IF", r"\bIF\s*\("),
    ]
    for nome, rx in checks:
        n = len(re.findall(rx, u))
        c += [nome] * n
    if re.search(r"(?<!NOT )\bEXISTS\s*\(", u) and "NOT_EXISTS" in c:
        c = [x for x in c if x != "EXISTS"] + ["EXISTS"] * (len(re.findall(r"\bEXISTS\s*\(", u)) - c.count("NOT_EXISTS"))
    return c


@dataclass
class Statement:
    script: str
    ordem: int
    tipo: str
    tabela: str = None
    alvo: str = None
    prefixo: str = None
    origem_tipo: str = None
    origem: str = None
    campos: list = field(default_factory=list)
    construcoes: list = field(default_factory=list)
    texto: str = ""
    condicional: str = None   # DROP dentro de IF: "NAO_EXECUTA" (condição estática falsa) ou "INCERTA"


def _itens_load(corpo):
    return _itens_load_ex(corpo)[0]


def _itens_load_ex(corpo):
    """(Lista de (nome_do_campo, expressão) do LOAD ou do SELECT, eh_sql)."""
    m = re.search(r"\bLOAD\b(.*?)\b(FROM|RESIDENT|INLINE|AUTOGENERATE)\b", corpo, flags=re.I | re.S)
    eh_sql = False
    if not m:
        m = re.search(r"\bSELECT\b(.*?)\bFROM\b", corpo, flags=re.I | re.S)
        eh_sql = bool(m)
    if not m:   # preceding load (LOAD ... ; seguido de outro LOAD): a lista vai até o fim do statement
        m = re.search(r"^\s*LOAD\b(.*?)(\bWHERE\b|$)", corpo, flags=re.I | re.S)
    if not m:
        return [], eh_sql
    lista, prof, buf = [], 0, ""
    for ch in m.group(1):
        if ch in "([":
            prof += 1
        elif ch in ")]":
            prof -= 1
        if ch == "," and prof == 0:
            lista.append(buf)
            buf = ""
        else:
            buf += ch
    lista.append(buf)
    itens = []
    if lista:
        lista[0] = re.sub(r"(?i)^\s*DISTINCT\b", "", lista[0])
    for item in lista:
        item = " ".join(item.split())
        if not item:
            continue
        a = re.search(r"^(.*)\bas\s+(\[[^\]]+\]|[\w\.]+)\s*$", item, flags=re.I)
        if a:
            itens.append((a.group(2).strip("[]"), a.group(1).strip()))
        else:
            # no SQL, "t.coluna" é tabela.coluna; no LOAD do Qlik, "CAMPO.TABELA" é o nome do campo (Qualify)
            itens.append(((re.sub(r"^\w+\.", "", item) if eh_sql else item).strip("[]"), item))
    return itens, eh_sql


def _projecao(itens, qualificados):
    """[(nome, expr)] -> [(nome, expr, refs, exprs_extra)], com as referências já no nível da fonte."""
    return [(n, e, refs_campos(e, qualificados) if n != "*" else [], []) for n, e in itens]


def _compor_preceding(estagios, interno):
    """Compõe a cadeia de preceding LOAD. estagios vai do mais externo ao mais interno (cada um é uma lista de
    (nome, expr)); interno é a projeção do LOAD/SELECT que lê a fonte. Vale só a projeção externa: colunas do LOAD
    de baixo que o de cima não repassa (nem por *) são descartadas, e aliases são rastreados até a fonte."""
    atual = interno
    for itens in reversed(estagios):
        mapa = {n: (e, refs) for n, e, refs, _ in atual if n != "*"}
        novo = []
        for n, e in itens:
            if n == "*":
                novo += atual
                continue
            refs, extras = [], []
            for r in refs_campos(e, True):
                if r in mapa:
                    e_in, refs_in = mapa[r]
                    refs += [x for x in refs_in if x not in refs]
                    if e_in.strip("[]") != r and e_in not in extras:
                        extras.append(e_in)
                elif r not in refs:
                    refs.append(r)
            novo.append((n, e, refs, extras))
        ordem = {}
        for t in novo:
            ordem[t[0]] = t
        atual = list(ordem.values())
    return atual


def _campos_load(corpo):
    return [n for n, _ in _itens_load(corpo)]


_PALAVRAS = {"as", "and", "or", "not", "null", "like", "in", "distinct", "is", "then", "else", "end", "case", "when", "total"}


def refs_campos(expr, qualificados=False):
    """Campos referenciados numa expressão Qlik ou SQL (ignora funções, literais e palavras reservadas).
    Em SQL, "t.coluna" é alias.coluna e o alias é descartado. Com qualificados=True (expressão de LOAD Qlik),
    "ID.PARADA" e "[ID.PARADA]" são o nome do campo e o prefixo é preservado."""
    e = re.sub(r"'[^']*'", " ", expr)
    if not qualificados:
        e = re.sub(r"\b[A-Za-z_]\w*\.(?=[A-Za-z_])", "", e)
    refs = re.findall(r"\[([^\]]+)\]", e)
    e2 = re.sub(r"\[[^\]]+\]", " ", e)
    padrao = (r"(?<![\w$.])([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*)\b(\s*\()?" if qualificados
              else r"(?<![\w$])([A-Za-z_][A-Za-z0-9_]*)\b(\s*\()?")
    for m in re.finditer(padrao, e2):
        w = m.group(1)
        if m.group(2) or w.lower() in _PALAVRAS or w.isdigit():
            continue
        refs.append(w)
    return list(dict.fromkeys(refs))


def _sql_origem(corpo):
    """Construções de regra de negócio dentro de um SQL SELECT enviado ao banco."""
    sel = re.search(r"\bSELECT\b(.*?)\bFROM\b", corpo, flags=re.I | re.S)
    c, funcoes = [], []
    if sel:
        funcoes = [f for f in re.findall(r"\b([A-Za-z_][\w\.]*)\s*\(", sel.group(1))
                   if f.upper() not in ("CAST", "COALESCE", "NVL", "TRUNC", "TO_DATE", "TO_CHAR")]
        if funcoes:
            c.append("SQL_ORIGEM_FUNCAO")
    if re.search(r"\bJOIN\b|\bFROM\s+[\w\.]+\s*(\w+\s*)?,", corpo, flags=re.I):
        c.append("SQL_ORIGEM_JOIN")
    if re.search(r"\bGROUP\s+BY\b", corpo, flags=re.I):
        c.append("SQL_ORIGEM_AGREGACAO")
    return c, funcoes


def parse_script(nome, texto):
    texto = _limpar(texto)
    variaveis, stmts, tabelas = {}, [], {}
    lin = {}            # tabela -> campo -> {"origens": set((tipo, origem, campo)), "exprs": [..]}
    estrela = {}        # tabela -> set de QVDs carregados com LOAD *
    sql_regras = []     # SQL de origem com função, join ou agregação
    em_section_access = False
    section_access = []
    ultimo_label = None
    apagadas = set()    # tabelas removidas com DROP (não contam mais para Exists)
    gravados, versao, retrato = {}, {}, {}   # versões de QVD regravado no mesmo script e origens no momento do STORE
    fisico_da_ordem, ultima_ordem = {}, {}   # STORE -> nome físico do arquivo; última STORE de cada arquivo
    pilha, incertas = [], set()               # IF/ELSE ativos e variáveis atribuídas sob condição desconhecida
    pend = []                                 # preceding LOADs à espera do LOAD de baixo (do mais externo ao mais interno)
    for i, s in enumerate(_statements(texto)):
        s, controles = _sem_controle_ex(s)
        for c in controles:
            _aplicar_controle(c, pilha, variaveis, incertas)
        if not s:
            continue
        minl = re.match(r"(?is)^IF\s+(.+?)\s+THEN\s+(\S.*)$", s)
        if minl:    # IF cond THEN <statement> na mesma linha: o ENDIF que fecha vem no statement seguinte
            _empilhar_if(minl.group(1), pilha, variaveis, incertas)
            s = minl.group(2).strip()
        s_res = _resolver(s, variaveis)
        u = s_res.upper().strip()
        cons = _construcoes(s)
        mvar = re.match(r"^(LET|SET)\s+([\w\.]+)\s*=\s*(.*)$", s_res, flags=re.I | re.S)
        if mvar:
            val = mvar.group(3).strip()
            if val.startswith("'") and val.endswith("'"):
                val = val[1:-1]
            ctx = _contexto(pilha)
            if ctx != "F":      # ramo que não executa não atribui
                variaveis[mvar.group(2)] = val
                if ctx == "?":
                    incertas.add(mvar.group(2))
                else:
                    incertas.discard(mvar.group(2))
            stmts.append(Statement(nome, i, "VARIAVEL", alvo=mvar.group(2), texto=s[:400], construcoes=cons))
            continue
        if re.match(r"^SECTION\s+ACCESS", u):
            em_section_access = True
            stmts.append(Statement(nome, i, "SECTION_ACCESS", construcoes=["SECTION_ACCESS"], texto=s[:400]))
            continue
        if re.match(r"^SECTION\s+APPLICATION", u):
            em_section_access = False
            continue
        if re.match(r"^LIB\s+CONNECT\s+TO", u):
            stmts.append(Statement(nome, i, "CONEXAO", alvo=re.sub(r"(?i)^LIB\s+CONNECT\s+TO\s+", "", s_res).strip("'\" "), texto=s[:400]))
            continue
        mstore = re.match(r"^STORE\s+(\[[^\]]+\]|[^\s\[\]]+)\s+INTO\s+(\[[^\]]+\]|'[^']+'|\S+)", s_res, flags=re.I)
        if mstore:
            pend = []
            t, arq = mstore.group(1).strip("[]"), _nome_arquivo(mstore.group(2))
            if "$(" in t or "$(" in arq:
                cons.append("STORE_DINAMICO")
                stmts.append(Statement(nome, i, "STORE_DINAMICO", tabela=t, alvo=arq, construcoes=cons, texto=s[:400]))
                continue
            if arq.lower() in gravados:
                # o mesmo arquivo gravado de novo no script é outro conteúdo: vira uma nova versão
                gravados[arq.lower()] += 1
                base_arq, ext = os.path.splitext(arq)
                versao[arq.lower()] = f"{base_arq}__v{gravados[arq.lower()]}{ext}"
            else:
                gravados[arq.lower()] = 1
                versao[arq.lower()] = arq
            alvo_v = versao[arq.lower()]
            fisico_da_ordem[i] = arq
            ultima_ordem[arq.lower()] = i
            retrato[i] = (set(tabelas.get(t, {}).get("fontes", set())), list(tabelas.get(t, {}).get("campos", [])),
                          {k: {"origens": set(v["origens"]), "exprs": list(v["exprs"])} for k, v in lin.get(t, {}).items()},
                          set(estrela.get(t, set())))
            stmts.append(Statement(nome, i, "STORE", tabela=t, alvo=alvo_v, construcoes=cons, texto=s[:400]))
            continue
        if re.match(r"^DROP\s+TABLES?\b", u):
            alvo_drop = re.sub(r"(?i)^DROP\s+TABLES?\s+", "", s_res).strip()
            pend = []
            ctx = _contexto(pilha)
            if ctx == "V":
                stmts.append(Statement(nome, i, "DROP", alvo=alvo_drop, texto=s[:400]))
                # tabela apagada sai da memória: deixa de contar como origem para Exists posteriores
                apagadas.update(t.strip().strip("[]") for t in re.split(r"\s*,\s*", alvo_drop))
            elif ctx == "F":    # condição estática falsa: o DROP não executa, a tabela continua existindo
                stmts.append(Statement(nome, i, "DROP", alvo=alvo_drop, texto=s[:400], condicional="NAO_EXECUTA"))
            else:               # condição desconhecida: conservador, a tabela continua existindo e o alerta avisa
                stmts.append(Statement(nome, i, "DROP", alvo=alvo_drop, texto=s[:400], condicional="INCERTA",
                                       construcoes=["DROP_CONDICIONAL"]))
            continue
        label = None
        mlabel = re.match(r"^(\[[^\]]+\]|[\w\.]+)\s*:\s*(.*)$", s_res, flags=re.S)
        corpo = s_res
        if mlabel and not re.match(r"^(LIB|SQL)$", mlabel.group(1), flags=re.I):
            label, corpo = mlabel.group(1).strip("[]"), mlabel.group(2)
        prefixo, alvo = None, None
        mp = re.match(r"^\s*(LEFT\s+|RIGHT\s+|INNER\s+|OUTER\s+)?(JOIN|KEEP)\s*(\(\s*\[?([^\]\)]+?)\]?\s*\))?\s*(.*)$", corpo, flags=re.I | re.S)
        mc = re.match(r"^\s*(NO)?CONCATENATE\s*(\(\s*\[?([^\]\)]+?)\]?\s*\))?\s*(.*)$", corpo, flags=re.I | re.S)
        if mp:
            tipo_join = (mp.group(1) or "OUTER ").strip().upper()
            prefixo = f"{tipo_join}_JOIN"
            alvo = mp.group(4) or ultimo_label
            corpo = mp.group(5)
            cons.append(prefixo)
        elif mc and not mc.group(1):
            prefixo, alvo, corpo = "CONCATENATE", mc.group(3) or ultimo_label, mc.group(4)
            cons.append("CONCATENATE")
        elif mc:
            corpo = mc.group(4)
        corpo = re.sub(r"(?i)^\s*INTERVALMATCH\s*\([^)]*\)\s*", "", corpo)
        mapping = bool(re.match(r"^\s*MAPPING\s+", corpo, flags=re.I))
        if mapping:
            corpo = re.sub(r"(?i)^\s*MAPPING\s+", "", corpo)
            cons.append("MAPPING_LOAD")
        origem_tipo, origem = None, None
        if re.match(r"^\s*(SQL\s+)?SELECT\b", corpo, flags=re.I):
            mt = re.search(r"\bFROM\s+([\w\.\"]+)", corpo, flags=re.I)
            origem_tipo, origem = "BANCO", (mt.group(1).replace('"', "") if mt else None)
            tipo = "SQL_SELECT"
            c_sql, funcoes = _sql_origem(corpo)
            cons += c_sql
            if c_sql:
                sql_regras.append({"tabela": alvo or label or ultimo_label, "origem": origem,
                                   "construcoes": c_sql, "funcoes": funcoes, "texto": s[:500]})
        elif re.match(r"^\s*LOAD\b", corpo, flags=re.I):
            tipo = "LOAD"
            mf = re.search(r"\bFROM\s+(\[[^\]]+\]|\S+)\s*(\(\s*(\w+)[^)]*\))?", corpo, flags=re.I)
            mr = re.search(r"\bRESIDENT\s+(\[[^\]]+\]|[\w\.]+)", corpo, flags=re.I)
            if re.search(r"\bINLINE\b", corpo, flags=re.I):
                origem_tipo, origem = "INLINE", None
            elif mr:
                origem_tipo, origem = "RESIDENT", mr.group(1).strip("[]")
            elif mf:
                arq = _nome_arquivo(mf.group(1))
                fmt = (mf.group(3) or "").lower()
                origem_tipo = "QVD" if fmt == "qvd" or arq.lower().endswith(".qvd") else "ARQUIVO"
                origem = versao.get(arq.lower(), arq) if origem_tipo == "QVD" else arq
            elif re.search(r"\bAUTOGENERATE\b", corpo, flags=re.I):
                origem_tipo = "AUTOGENERATE"
            elif not mapping:
                # preceding LOAD: lê o LOAD que vem logo abaixo. Só a projeção externa vale (rastreada até o de baixo)
                itens_pre = _itens_load(corpo)
                tab_pre = alvo or label or ultimo_label
                stmts.append(Statement(nome, i, "LOAD", tabela=tab_pre, alvo=alvo, prefixo=prefixo,
                                       campos=[n for n, _ in itens_pre], construcoes=cons, texto=s[:600]))
                pend.append({"itens": itens_pre, "prefixo": prefixo, "alvo": alvo, "label": label})
                if not prefixo and label:
                    ultimo_label = label
                continue
        else:
            continue
        if pend and tipo in ("LOAD", "SQL_SELECT") and not mapping:
            topo = pend[0]
            if not prefixo and topo["prefixo"]:
                prefixo, alvo = topo["prefixo"], topo["alvo"]
            label = label or topo["label"]
        tabela = alvo or label or ultimo_label
        if tabela and tabela in apagadas:
            apagadas.discard(tabela)
            if not prefixo:      # recriada depois do DROP: é outra tabela, começa do zero
                tabelas.pop(tabela, None); lin.pop(tabela, None); estrela.pop(tabela, None)
        if not prefixo and label:
            ultimo_label = label
        if em_section_access:
            cons.append("SECTION_ACCESS")
            tipo = "SECTION_ACCESS_TABLE"
            m_inl = re.search(r"INLINE\s*\[(.*)\]", corpo, flags=re.S | re.I)
            if m_inl:
                linhas = [l.strip() for l in m_inl.group(1).strip().splitlines() if l.strip()]
                cab = [c.strip() for c in linhas[0].split(",")]
                for l in linhas[1:]:
                    section_access.append(dict(zip(cab, [v.strip() for v in l.split(",")])))
        itens_in, eh_sql = _itens_load_ex(corpo)
        itens = _projecao(itens_in, not eh_sql)
        if pend and not mapping:
            itens = _compor_preceding([p["itens"] for p in pend], itens)
        pend = []
        st = Statement(nome, i, "MAPPING_LOAD" if mapping else tipo, tabela=tabela, alvo=alvo, prefixo=prefixo,
                       origem_tipo=origem_tipo, origem=origem, campos=[it[0] for it in itens],
                       construcoes=cons, texto=s[:600])
        stmts.append(st)
        if tabela and not mapping and not em_section_access:
            info = tabelas.setdefault(tabela, {"fontes": set(), "campos": []})
            if origem_tipo in ("QVD", "BANCO", "ARQUIVO"):
                info["fontes"].add((origem_tipo, origem))
            elif origem_tipo == "RESIDENT" and origem in tabelas:
                info["fontes"] |= tabelas[origem]["fontes"]
            if "EXISTS" in cons:
                # Exists depende de tudo que já foi carregado antes no script
                for outra, oinfo in list(tabelas.items()):
                    if outra != tabela and outra not in apagadas:
                        info["fontes"] |= oinfo["fontes"]
            # linhagem por campo
            mapa = lin.setdefault(tabela, {})
            for nome_c, expr, refs, extras in itens:
                if nome_c == "*":
                    if origem_tipo == "QVD":
                        estrela.setdefault(tabela, set()).add(origem)
                    elif origem_tipo == "RESIDENT":
                        for k, v in lin.get(origem, {}).items():
                            d = mapa.setdefault(k, {"origens": set(), "exprs": []})
                            d["origens"] |= v["origens"]
                            d["exprs"] += [e for e in v["exprs"] if e not in d["exprs"]]
                        estrela.setdefault(tabela, set()).update(estrela.get(origem, set()))
                    continue
                d = mapa.setdefault(nome_c, {"origens": set(), "exprs": []})
                if expr != nome_c and expr.strip("[]") != nome_c and expr not in d["exprs"]:
                    d["exprs"].append(expr)
                d["exprs"] += [e for e in extras if e not in d["exprs"]]
                for r in refs:
                    if origem_tipo in ("QVD", "BANCO", "ARQUIVO"):
                        d["origens"].add((origem_tipo, origem, r))
                    elif origem_tipo == "RESIDENT":
                        ro = lin.get(origem, {}).get(r)
                        if ro:
                            d["origens"] |= ro["origens"]
                            d["exprs"] += [e for e in ro["exprs"] if e not in d["exprs"]]
                        else:
                            for q in estrela.get(origem, set()):
                                d["origens"].add(("QVD", q, r))
            for c in st.campos:
                if c == "*" and origem_tipo == "RESIDENT" and origem in tabelas:
                    for rc in tabelas[origem]["campos"]:
                        if rc not in info["campos"]:
                            info["campos"].append(rc)
                elif c != "*" and c not in info["campos"]:
                    info["campos"].append(c)

    todas = [c for st in stmts for c in st.construcoes]
    incremental = any(st.tipo == "LOAD" and "NOT_EXISTS" in st.construcoes for st in stmts) and "PEEK" in todas
    if incremental:
        todas.append("INCREMENTAL")
    produzidos = []
    for st in stmts:
        if st.tipo == "STORE":
            r_fontes, r_campos, r_lin, r_estrela = retrato.get(st.ordem, (tabelas.get(st.tabela, {}).get("fontes", set()),
                tabelas.get(st.tabela, {}).get("campos", []), lin.get(st.tabela, {}), estrela.get(st.tabela, set())))
            fontes = sorted(r_fontes)
            fontes = [f for f in fontes if not (f[0] == "QVD" and f[1] == st.alvo)]
            mapa = r_lin
            fis = fisico_da_ordem.get(st.ordem, st.alvo)
            produzidos.append({"qvd": st.alvo, "qvd_fisico": fis, "versao_final": ultima_ordem.get(fis.lower()) == st.ordem,
                               "tabela": st.tabela, "fontes": fontes,
                               "campos": r_campos,
                               "linhagem_campos": {k: {"origens": sorted(v["origens"]), "exprs": v["exprs"]} for k, v in mapa.items()},
                               "estrela": sorted(r_estrela)})
    lidos = sorted({st.origem for st in stmts if st.origem_tipo == "QVD"})
    score = round(sum(PESOS.get(c, 0) for c in todas), 1)
    if produzidos and all(all(f[0] == "BANCO" for f in p["fontes"]) for p in produzidos):
        papel = "extract"
    elif produzidos:
        papel = "transform"
    else:
        papel = "app"
    alertas = sorted({ALERTAS[c] for c in todas if c in ALERTAS})
    return {
        "script": nome,
        "papel": papel,
        "linhas": len(texto.splitlines()),
        "statements": [asdict(s) for s in stmts],
        "variaveis": variaveis,
        "tabelas": {k: {"fontes": sorted(v["fontes"]), "campos": v["campos"]} for k, v in tabelas.items()},
        "qvds_produzidos": produzidos,
        "qvds_lidos": [q for q in lidos if q not in {p["qvd"] for p in produzidos}] if papel != "extract" else lidos,
        "construcoes": {c: todas.count(c) for c in sorted(set(todas))},
        "score": score,
        "classe": "baixa" if score < 15 else ("media" if score < 35 else "alta"),
        "alertas": alertas,
        "section_access": section_access,
        "sql_origem_regras": sql_regras,
        "linhagem_tabelas": {t: {k: {"origens": sorted(v["origens"]), "exprs": v["exprs"]} for k, v in m.items()} for t, m in lin.items()},
        "estrela_tabelas": {t: sorted(v) for t, v in estrela.items()},
    }


def parse_qvd_header(caminho, max_bytes=5_000_000):
    with open(caminho, "rb") as f:
        raw = f.read(max_bytes)
    return parse_qvd_header_bytes(raw, caminho)


FIM_CABECALHO_QVD = b"</QvdTableHeader>"


def fim_cabecalho_qvd(raw):
    """Posição logo após o cabeçalho XML, ou -1 se ele não estiver nos bytes lidos."""
    fim = raw.find(FIM_CABECALHO_QVD)
    return -1 if fim < 0 else fim + len(FIM_CABECALHO_QVD)


def parse_qvd_header_bytes(raw, origem="QVD"):
    fim = fim_cabecalho_qvd(raw)
    if fim < 0:
        raise ValueError(f"Cabeçalho QVD não encontrado em {origem}")
    root = ET.fromstring(raw[:fim].decode("utf-8", errors="replace"))
    campos = []
    for fh in root.iter("QvdFieldHeader"):
        campos.append({
            "campo": fh.findtext("FieldName"),
            "simbolos": int(fh.findtext("NoOfSymbols") or 0),
            "tipo_numero": fh.findtext("NumberFormat/Type"),
            "tags": [t.text for t in fh.iter("String")],
        })
    lineage = [li.findtext("Discriminator") for li in root.iter("LineageInfo")]
    return {
        "tabela": root.findtext("TableName"),
        "creator_doc": root.findtext("CreatorDoc"),
        "criado_utc": root.findtext("CreateUtcTime"),
        "registros": int(root.findtext("NoOfRecords") or 0),
        "campos": campos,
        "lineage": [l for l in lineage if l],
    }


def snake(nome):
    import unicodedata
    s = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode()
    s = re.sub(r"[\[\]%$#]", "", s)
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").lower()
    return re.sub(r"_+", "_", s)


def nome_campo(nome):
    """Normalização de nome de campo: minúsculo ASCII, sem quebrar siglas (VL_LIBERADO -> vl_liberado)."""
    import unicodedata
    s = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode()
    s = re.sub(r"[\[\]%$#]", "", s)
    s = re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").lower()
    return re.sub(r"_+", "_", s)



class AmbiguidadeQvdError(ValueError):
    """O mesmo nome físico de QVD é produzido por scripts diferentes e não dá para decidir qual versão usar."""


def vincular_versoes(analises, headers):
    """Liga QVD regravado à versão final, sem alterar os argumentos (devolve cópias).

    Um arquivo gravado mais de uma vez no mesmo script vira versões lógicas (Saida.qvd, Saida__v2.qvd...) e só a
    última (versao_final) é o que ficou em disco. Consumidores em OUTROS scripts que citam o nome físico passam a
    apontar para o ID lógico final. Leituras do próprio script que produz o arquivo ficam como estão (redirecioná-las
    criaria ciclo). Cabeçalhos físicos ficam só com o ID lógico final. Referência sem produtor fica intacta.
    Nome físico com mais de um script produtor (mesmo com o mesmo ID final) levanta
    AmbiguidadeQvdError, em vez de escolher em silêncio.

    analises: {script: resultado de parse_script}; headers: {nome físico do .qvd: cabeçalho}.
    Devolve (analises_normalizadas, headers_normalizados)."""
    analises = copy.deepcopy(analises)
    headers = copy.deepcopy(headers)
    # produtores[físico minúsculo][script] = (nome físico, ID lógico final)
    produtores = {}
    for script, a in analises.items():
        grupos = {}
        for p in a.get("qvds_produzidos", []):
            fis = p.get("qvd_fisico", p["qvd"])
            grupos.setdefault(fis.lower(), []).append(p)
        for chave, ps in grupos.items():
            finais = [p for p in ps if p.get("versao_final", True)]
            produtores.setdefault(chave, {})[script] = (ps[0].get("qvd_fisico", ps[0]["qvd"]), (finais or ps)[-1]["qvd"])

    def finais_de(chave, excluir=None):
        return {s: v for s, v in produtores[chave].items() if s != excluir}

    def diagnostico(chave, cands, quem):
        det = "; ".join(f"{s} -> {v[1]}" for s, v in sorted(cands.items()))
        return AmbiguidadeQvdError(
            f"Referência ambígua a '{chave}' em {quem}: produzido por mais de um script "
            f"({det}). Defina qual produtor vale antes de ligar as versões.")

    for chave, prods in produtores.items():     # antes de ligar qualquer coisa: um nome físico, um único produtor
        if len(prods) > 1:
            raise diagnostico(chave, prods, "o conjunto de scripts")

    def alvo(ref, script):
        if not isinstance(ref, str):
            return ref
        chave = ref.lower()
        if chave not in produtores or script in produtores[chave]:
            return ref          # sem produtor, ou leitura interna do script que grava o arquivo
        cands = finais_de(chave, script)
        ids = {v[1] for v in cands.values()}
        if len(ids) > 1:
            raise diagnostico(chave, cands, f"script '{script}'")
        return ids.pop()

    def tupla(t, script):
        novo = list(t)
        novo[1] = alvo(novo[1], script)
        return tuple(novo) if isinstance(t, tuple) else novo

    def origens(lista, script):
        novas = [tupla(o, script) if o and o[0] == "QVD" else o for o in lista]
        vistos, out = set(), []
        for x in sorted(novas, key=lambda o: tuple(str(i) for i in o)):
            if repr(x) not in vistos:
                vistos.add(repr(x))
                out.append(x)
        return out

    def mapa_lin(mapa, script):
        for v in mapa.values():
            v["origens"] = origens(v["origens"], script)

    for script, a in analises.items():
        a["qvds_lidos"] = sorted(set(alvo(q, script) for q in a.get("qvds_lidos", [])))
        for st in a.get("statements", []):
            if st.get("origem_tipo") == "QVD":
                st["origem"] = alvo(st["origem"], script)
        for info in a.get("tabelas", {}).values():
            info["fontes"] = origens(info["fontes"], script)
        for p in a.get("qvds_produzidos", []):
            p["fontes"] = origens(p["fontes"], script)
            p["estrela"] = sorted(set(alvo(q, script) for q in p.get("estrela", [])))
            mapa_lin(p.get("linhagem_campos", {}), script)
        for mapa in a.get("linhagem_tabelas", {}).values():
            mapa_lin(mapa, script)
        for t, lst in a.get("estrela_tabelas", {}).items():
            a["estrela_tabelas"][t] = sorted(set(alvo(q, script) for q in lst))

    novos = {}
    for nome, h in headers.items():
        chave = nome.lower()
        if chave in produtores:
            ids = {v[1] for v in produtores[chave].values()}
            if len(ids) > 1:
                raise diagnostico(chave, produtores[chave], f"cabeçalho '{nome}'")
            nome = ids.pop()    # intermediárias (inclusive o nome físico) ficam sem cabeçalho
        novos[nome] = h
    return analises, novos
