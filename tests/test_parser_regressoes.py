"""Regressões do parser de load scripts Qlik: versões de QVD regravado e vínculo com consumidores externos,
preceding LOAD, campos qualificados, DROP condicional e STORE dinâmico sem colchetes.
Scripts 100% sintéticos, sem código de cliente."""
import copy
import importlib.util
from pathlib import Path
import unittest

RAIZ = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("qlik_parser", RAIZ / "src" / "qlik_parser.py")
qp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qp)

PRODUTOR = r"""
SET vP = 'lib://Dados/';
Base:
LOAD A, B FROM [$(vP)Base.qvd] (qvd);
STORE Base INTO [$(vP)Saida.qvd] (qvd);
DROP TABLE Base;
Final:
LOAD *, A + B AS C FROM [$(vP)Saida.qvd] (qvd);
STORE Final INTO [$(vP)Saida.qvd] (qvd);
STORE Final INTO [$(vP)Unico.qvd] (qvd);
"""

CONSUMIDOR = r"""
Cons:
LOAD A, C FROM [lib://Dados/Saida.qvd] (qvd);
Estr:
LOAD * FROM [lib://Dados/Saida.qvd] (qvd);
STORE Cons INTO [lib://Dados/Cons.qvd] (qvd);
STORE Estr INTO [lib://Dados/Estr.qvd] (qvd);
"""


def por_id(analise):
    return {p["qvd"]: p for p in analise["qvds_produzidos"]}


def header(registros):
    return {"tabela": "T", "registros": registros, "campos": [], "lineage": []}


def todas_as_refs_qvd(analise):
    """Todo nome de QVD citado em fontes/origens/estrela/lidos/statements de uma análise."""
    refs = set(analise["qvds_lidos"])
    refs |= {st["origem"] for st in analise["statements"] if st["origem_tipo"] == "QVD"}
    for info in analise["tabelas"].values():
        refs |= {f[1] for f in info["fontes"] if f[0] == "QVD"}
    for p in analise["qvds_produzidos"]:
        refs |= {f[1] for f in p["fontes"] if f[0] == "QVD"}
        refs |= set(p["estrela"])
        for v in p["linhagem_campos"].values():
            refs |= {o[1] for o in v["origens"] if o[0] == "QVD"}
    for m in analise["linhagem_tabelas"].values():
        for v in m.values():
            refs |= {o[1] for o in v["origens"] if o[0] == "QVD"}
    for lst in analise["estrela_tabelas"].values():
        refs |= set(lst)
    return refs


class VersoesDeQvd(unittest.TestCase):
    def setUp(self):
        self.analises = {"PROD": qp.parse_script("PROD", PRODUTOR), "CONS": qp.parse_script("CONS", CONSUMIDOR)}
        self.headers = {"Saida.qvd": header(10), "Base.qvd": header(5), "Unico.qvd": header(3)}

    def test_qvd_fisico_e_versao_final(self):
        prod = por_id(self.analises["PROD"])
        self.assertEqual(sorted(prod), ["Saida.qvd", "Saida__v2.qvd", "Unico.qvd"])   # IDs lógicos preservados
        self.assertEqual(prod["Saida.qvd"]["qvd_fisico"], "Saida.qvd")
        self.assertEqual(prod["Saida__v2.qvd"]["qvd_fisico"], "Saida.qvd")
        self.assertIs(prod["Saida.qvd"]["versao_final"], False)
        self.assertIs(prod["Saida__v2.qvd"]["versao_final"], True)
        self.assertIs(prod["Unico.qvd"]["versao_final"], True)                      # STORE único é final

    def test_so_a_ultima_de_tres_gravacoes_e_final(self):
        a = qp.parse_script("X", "T: LOAD A FROM [a.qvd] (qvd);\nSTORE T INTO [o.qvd];\nSTORE T INTO [o.qvd];\nSTORE T INTO [O.QVD];")
        finais = [(p["qvd"], p["versao_final"]) for p in a["qvds_produzidos"]]
        self.assertEqual([f for _, f in finais], [False, False, True])
        self.assertEqual({p["qvd_fisico"].lower() for p in a["qvds_produzidos"]}, {"o.qvd"})

    def test_consumidor_externo_liga_na_versao_final(self):
        # antes: o consumidor cita o nome físico, que é o ID da versão inicial
        self.assertIn("Saida.qvd", self.analises["CONS"]["qvds_lidos"])
        an, _ = qp.vincular_versoes(self.analises, self.headers)
        cons = an["CONS"]
        self.assertEqual(cons["qvds_lidos"], ["Saida__v2.qvd"])
        p = por_id(cons)
        self.assertEqual(p["Cons.qvd"]["fontes"], [("QVD", "Saida__v2.qvd")])
        self.assertEqual(p["Cons.qvd"]["linhagem_campos"]["C"]["origens"], [("QVD", "Saida__v2.qvd", "C")])
        self.assertEqual(p["Estr.qvd"]["estrela"], ["Saida__v2.qvd"])
        self.assertEqual(cons["estrela_tabelas"]["Estr"], ["Saida__v2.qvd"])
        self.assertEqual(cons["tabelas"]["Cons"]["fontes"], [("QVD", "Saida__v2.qvd")])
        self.assertEqual(cons["linhagem_tabelas"]["Cons"]["A"]["origens"], [("QVD", "Saida__v2.qvd", "A")])
        self.assertEqual([st["origem"] for st in cons["statements"] if st["origem_tipo"] == "QVD"], ["Saida__v2.qvd"] * 2)
        self.assertNotIn("Saida.qvd", todas_as_refs_qvd(cons))

    def test_leituras_internas_nao_sao_redirecionadas_e_nao_ha_ciclo(self):
        an, _ = qp.vincular_versoes(self.analises, self.headers)
        prod = por_id(an["PROD"])
        # a 2ª versão lê a 1ª (o arquivo em disco naquele ponto), não ela mesma
        self.assertEqual([f[1] for f in prod["Saida__v2.qvd"]["fontes"]], ["Saida.qvd"])
        self.assertEqual(an["PROD"], self.analises["PROD"])
        for p in an["PROD"]["qvds_produzidos"]:
            self.assertNotIn(p["qvd"], [f[1] for f in p["fontes"]])
        # grafo QVD -> fontes QVD de todos os scripts sem ciclo
        grafo = {p["qvd"]: [f[1] for f in p["fontes"] if f[0] == "QVD"] for a in an.values() for p in a["qvds_produzidos"]}
        visitando, feitos = set(), set()

        def visita(n):
            self.assertNotIn(n, visitando, f"ciclo em {n}")
            if n in feitos:
                return
            visitando.add(n)
            for m in grafo.get(n, []):
                visita(m)
            visitando.discard(n)
            feitos.add(n)
        for n in grafo:
            visita(n)

    def test_header_so_na_versao_final(self):
        _, hd = qp.vincular_versoes(self.analises, self.headers)
        self.assertNotIn("Saida.qvd", hd)
        self.assertEqual(hd["Saida__v2.qvd"]["registros"], 10)
        self.assertEqual(hd["Unico.qvd"]["registros"], 3)       # versão única mantém o nome físico
        self.assertEqual(hd["Base.qvd"]["registros"], 5)        # sem produtor: intacto

    def test_funcao_pura_e_idempotente(self):
        a0, h0 = copy.deepcopy(self.analises), copy.deepcopy(self.headers)
        an, hd = qp.vincular_versoes(self.analises, self.headers)
        self.assertEqual(self.analises, a0)
        self.assertEqual(self.headers, h0)
        self.assertIsNot(an["CONS"], self.analises["CONS"])
        an2, hd2 = qp.vincular_versoes(an, hd)
        self.assertEqual(an2, an)
        self.assertEqual(hd2, hd)

    def test_referencia_sem_produtor_fica_intacta(self):
        an, _ = qp.vincular_versoes(self.analises, self.headers)
        self.assertIn("Base.qvd", an["PROD"]["qvds_lidos"])
        self.assertEqual(self.analises["PROD"]["qvds_lidos"], an["PROD"]["qvds_lidos"])

    def test_ambiguidade_entre_scripts_falha_com_diagnostico(self):
        outro = qp.parse_script("OUTRO", "T: LOAD A FROM [x.qvd] (qvd);\nSTORE T INTO [lib://D/Saida.qvd];")
        analises = dict(self.analises, OUTRO=outro)
        analises["TERCEIRO"] = qp.parse_script("TERCEIRO", "T: LOAD A FROM [lib://D/Saida.qvd] (qvd);\nSTORE T INTO [t.qvd];")
        with self.assertRaises(qp.AmbiguidadeQvdError) as ctx:
            qp.vincular_versoes(analises, {})
        msg = str(ctx.exception)
        self.assertIn("PROD", msg)
        self.assertIn("OUTRO", msg)
        self.assertIn("Saida__v2.qvd", msg)
        with self.assertRaises(ValueError):          # também falha no cabeçalho, sem escolher produtor
            qp.vincular_versoes({"PROD": analises["PROD"], "OUTRO": outro}, {"Saida.qvd": header(1)})

    def test_mesmo_nome_em_dois_scripts_sem_regravacao_tambem_e_ambiguo(self):
        a = qp.parse_script("A", "T: LOAD X FROM [x.qvd] (qvd);\nSTORE T INTO [Saida.qvd];")
        b = qp.parse_script("B", "T: LOAD X FROM [y.qvd] (qvd);\nSTORE T INTO [Saida.qvd];")
        c = qp.parse_script("C", "T: LOAD X FROM [Saida.qvd] (qvd);\nSTORE T INTO [c.qvd];")
        with self.assertRaises(qp.AmbiguidadeQvdError) as ctx:
            qp.vincular_versoes({"A": a, "B": b, "C": c}, {"Saida.qvd": header(7)})
        self.assertIn("saida.qvd", str(ctx.exception))
        self.assertIn("A", str(ctx.exception))
        self.assertIn("B", str(ctx.exception))
        with self.assertRaises(qp.AmbiguidadeQvdError):     # falha mesmo sem consumidor nem cabeçalho
            qp.vincular_versoes({"A": a, "B": b}, {})

    def test_nomes_distintos_em_scripts_distintos_sao_validos(self):
        a = qp.parse_script("A", "T: LOAD X FROM [x.qvd] (qvd);\nSTORE T INTO [A.qvd];")
        b = qp.parse_script("B", "T: LOAD X FROM [A.qvd] (qvd);\nSTORE T INTO [B.qvd];")
        an, hd = qp.vincular_versoes({"A": a, "B": b}, {"A.qvd": header(7)})
        self.assertEqual(an["B"]["qvds_lidos"], ["A.qvd"])
        self.assertEqual(hd["A.qvd"]["registros"], 7)


class PrecedingLoad(unittest.TestCase):
    def test_preserva_so_a_projecao_externa(self):
        a = qp.parse_script("S", "T:\nLOAD A, B AS C;\nLOAD A, B, D FROM [x.qvd] (qvd);\nSTORE T INTO [o.qvd];")
        p = por_id(a)["o.qvd"]
        self.assertEqual(p["campos"], ["A", "C"])           # D foi descartada pelo LOAD de cima
        self.assertEqual(sorted(p["linhagem_campos"]), ["A", "C"])
        self.assertEqual(p["linhagem_campos"]["C"]["origens"], [("QVD", "x.qvd", "B")])

    def test_rastreia_alias_ate_o_load_inferior(self):
        a = qp.parse_script("S", "T:\nLOAD Z AS W, Upper(Z) AS U;\nLOAD A AS Z, Q FROM [x.qvd] (qvd);\nSTORE T INTO [o.qvd];")
        lin = por_id(a)["o.qvd"]["linhagem_campos"]
        self.assertEqual(lin["W"]["origens"], [("QVD", "x.qvd", "A")])
        self.assertEqual(lin["U"]["origens"], [("QVD", "x.qvd", "A")])
        self.assertNotIn("Q", lin)

    def test_estrela_no_load_externo_mantem_campos_de_baixo(self):
        a = qp.parse_script("S", "T:\nLOAD *, A * 2 AS DOBRO;\nLOAD A, B FROM [x.qvd] (qvd);\nSTORE T INTO [o.qvd];")
        p = por_id(a)["o.qvd"]
        self.assertEqual(p["campos"], ["A", "B", "DOBRO"])
        self.assertEqual(p["linhagem_campos"]["DOBRO"]["origens"], [("QVD", "x.qvd", "A")])

    def test_dois_niveis_de_preceding(self):
        a = qp.parse_script("S", "T:\nLOAD K AS Z;\nLOAD W AS K;\nLOAD A AS W, B FROM [x.qvd] (qvd);\nSTORE T INTO [o.qvd];")
        p = por_id(a)["o.qvd"]
        self.assertEqual(p["campos"], ["Z"])
        self.assertEqual(p["linhagem_campos"]["Z"]["origens"], [("QVD", "x.qvd", "A")])


class CamposQualificados(unittest.TestCase):
    def test_prefixo_preservado_em_qvd_e_resident(self):
        scr = ("T:\nLOAD [ID.PARADA], ID.EQUIP AS EQ, Upper([ID.PARADA]) AS U FROM [x.qvd] (qvd);\n"
               "R:\nLOAD ID.PARADA AS K, EQ RESIDENT T;\nSTORE R INTO [o.qvd];")
        lin = por_id(qp.parse_script("S", scr))["o.qvd"]["linhagem_campos"]
        self.assertEqual(lin["K"]["origens"], [("QVD", "x.qvd", "ID.PARADA")])
        self.assertEqual(lin["EQ"]["origens"], [("QVD", "x.qvd", "ID.EQUIP")])

    def test_prefixo_preservado_sem_colchetes_no_load_de_qvd(self):
        a = qp.parse_script("S", "T:\nLOAD ID.PARADA AS K, Date(DT.INICIO) AS D FROM [x.qvd] (qvd);\nSTORE T INTO [o.qvd];")
        lin = por_id(a)["o.qvd"]["linhagem_campos"]
        self.assertEqual(lin["K"]["origens"], [("QVD", "x.qvd", "ID.PARADA")])
        self.assertEqual(lin["D"]["origens"], [("QVD", "x.qvd", "DT.INICIO")])

    def test_alias_sql_continua_sendo_descartado(self):
        a = qp.parse_script("S", "T:\nSQL SELECT e.ID_EQUIP, NVL(e.DS, 'x') AS DS FROM ERP.EQUIP e;\nSTORE T INTO [o.qvd];")
        lin = por_id(a)["o.qvd"]["linhagem_campos"]
        self.assertEqual(lin["ID_EQUIP"]["origens"], [("BANCO", "ERP.EQUIP", "ID_EQUIP")])
        self.assertEqual(lin["DS"]["origens"], [("BANCO", "ERP.EQUIP", "DS")])

    def test_refs_campos_modos(self):
        self.assertEqual(qp.refs_campos("e.ID + [ID.X]"), ["X", "ID"])
        self.assertEqual(qp.refs_campos("ID.PARADA + [ID.X]", qualificados=True), ["ID.X", "ID.PARADA"])


DROP_BASE = """
A:
LOAD X FROM [a.qvd] (qvd);
{controle}
B:
LOAD Y FROM [b.qvd] (qvd) WHERE Exists(X);
STORE B INTO [o.qvd];
"""


class DropCondicional(unittest.TestCase):
    def fontes_de_b(self, controle, prefixo=""):
        a = qp.parse_script("S", prefixo + DROP_BASE.format(controle=controle))
        return a, sorted(f[1] for f in por_id(a)["o.qvd"]["fontes"])

    def test_if_zero_nao_remove_a_fonte(self):
        a, fontes = self.fontes_de_b("IF 0 THEN\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])
        drop = [s for s in a["statements"] if s["tipo"] == "DROP"][0]
        self.assertEqual(drop["condicional"], "NAO_EXECUTA")
        self.assertNotIn(qp.ALERTAS["DROP_CONDICIONAL"], a["alertas"])

    def test_if_um_remove_a_fonte(self):
        a, fontes = self.fontes_de_b("IF 1 THEN\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["b.qvd"])

    def test_variavel_conhecida_e_respeitada(self):
        _, fontes = self.fontes_de_b("IF '$(vDrop)'='S' THEN\nDROP TABLE A;\nENDIF", "SET vDrop = 'S';\n")
        self.assertEqual(fontes, ["b.qvd"])
        _, fontes = self.fontes_de_b("IF '$(vDrop)'='S' THEN\nDROP TABLE A;\nENDIF", "SET vDrop = 'N';\n")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])

    def test_condicao_desconhecida_e_conservadora_e_alerta(self):
        a, fontes = self.fontes_de_b("IF '$(vNaoDefinida)'='S' THEN\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])
        drop = [s for s in a["statements"] if s["tipo"] == "DROP"][0]
        self.assertEqual(drop["condicional"], "INCERTA")
        self.assertIn(qp.ALERTAS["DROP_CONDICIONAL"], a["alertas"])
        self.assertIn("DROP_CONDICIONAL", a["construcoes"])

    def test_funcao_na_condicao_e_desconhecida(self):
        _, fontes = self.fontes_de_b("IF NoOfRows('A') > 0 THEN\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])

    def test_else_e_elseif(self):
        _, fontes = self.fontes_de_b("IF 0 THEN\nSET vX = 1;\nELSE\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["b.qvd"])
        _, fontes = self.fontes_de_b("IF 1 THEN\nSET vX = 1;\nELSE\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])
        _, fontes = self.fontes_de_b("IF '$(vU)'='1' THEN\nSET vX = 1;\nELSE\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])         # ELSE de condição desconhecida também é incerto
        _, fontes = self.fontes_de_b("IF 1 THEN\nSET vX = 1;\nELSEIF 1 THEN\nDROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])

    def test_drop_na_mesma_linha_do_if(self):
        _, fontes = self.fontes_de_b("IF 0 THEN DROP TABLE A;\nENDIF")
        self.assertEqual(fontes, ["a.qvd", "b.qvd"])

    def test_drop_fora_de_if_continua_removendo(self):
        _, fontes = self.fontes_de_b("DROP TABLE A;")
        self.assertEqual(fontes, ["b.qvd"])

    def test_if_aninhado_e_encerrado_corretamente(self):
        # o ENDIF fecha o IF 0; o DROP seguinte volta a ser incondicional
        a = qp.parse_script("S", "A:\nLOAD X FROM [a.qvd] (qvd);\nIF 0 THEN\nSET vZ = 1;\nENDIF\nDROP TABLE A;\n"
                                 "B:\nLOAD Y FROM [b.qvd] (qvd) WHERE Exists(X);\nSTORE B INTO [o.qvd];")
        self.assertEqual(sorted(f[1] for f in por_id(a)["o.qvd"]["fontes"]), ["b.qvd"])
        self.assertNotIn("vZ", a["variaveis"])               # ramo que não executa não atribui


class StoreDinamico(unittest.TestCase):
    def test_store_sem_colchetes_com_variavel_nao_resolvida(self):
        a = qp.parse_script("S", "T:\nLOAD A FROM [x.qvd] (qvd);\nSTORE $(vTabela) INTO [lib://D/$(vTabela).qvd];")
        self.assertEqual(a["qvds_produzidos"], [])
        self.assertEqual([s["tipo"] for s in a["statements"]].count("STORE_DINAMICO"), 1)
        self.assertIn(qp.ALERTAS["STORE_DINAMICO"], a["alertas"])

    def test_store_sem_colchetes_destino_nao_resolvido(self):
        a = qp.parse_script("S", "T:\nLOAD A FROM [x.qvd] (qvd);\nSTORE T INTO $(vPath)T.qvd;")
        self.assertEqual(a["qvds_produzidos"], [])
        self.assertIn(qp.ALERTAS["STORE_DINAMICO"], a["alertas"])

    def test_store_sem_colchetes_resolvido_vira_qvd(self):
        a = qp.parse_script("S", "SET vTabela = 'T';\nT:\nLOAD A FROM [x.qvd] (qvd);\nSTORE $(vTabela) INTO [lib://D/T.qvd];")
        self.assertEqual(list(por_id(a)), ["T.qvd"])
        self.assertNotIn(qp.ALERTAS["STORE_DINAMICO"], a["alertas"])


class AmostraSemRegressao(unittest.TestCase):
    """Os scripts de exemplo seguem íntegros: um STORE por arquivo, tudo final, sem alerta novo de DROP."""
    def setUp(self):
        pasta = RAIZ / "src" / "qlik_amostra" / "scripts"
        self.analises = {p.stem: qp.parse_script(p.stem, p.read_text(encoding="utf-8")) for p in sorted(pasta.glob("*.qvs"))}

    def test_amostra_estrutura(self):
        self.assertEqual(len(self.analises), 4)
        prods = [p for a in self.analises.values() for p in a["qvds_produzidos"]]
        self.assertTrue(prods)
        for p in prods:
            self.assertIs(p["versao_final"], True)
            self.assertEqual(p["qvd"], p["qvd_fisico"])
        for a in self.analises.values():
            self.assertNotIn(qp.ALERTAS["DROP_CONDICIONAL"], a["alertas"])
            self.assertNotIn(qp.ALERTAS["STORE_DINAMICO"], a["alertas"])

    def test_amostra_sem_nome_fisico_conflitante(self):
        donos = {}
        for script, a in self.analises.items():
            for p in a["qvds_produzidos"]:
                donos.setdefault(p["qvd_fisico"].lower(), set()).add(script)
        self.assertEqual({k: v for k, v in donos.items() if len(v) > 1}, {})

    def test_vincular_na_amostra_e_identidade(self):
        headers = {p["qvd"]: header(1) for a in self.analises.values() for p in a["qvds_produzidos"]}
        an, hd = qp.vincular_versoes(self.analises, headers)
        self.assertEqual(an, self.analises)
        self.assertEqual(hd, headers)


if __name__ == "__main__":
    unittest.main()
