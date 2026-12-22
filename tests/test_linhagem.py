"""Regressões do notebook 04 com parser real e Spark simulado, sem rede ou dados reais."""
import ast
from contextlib import redirect_stdout
import importlib.util
import io
from pathlib import Path
import sys
import tempfile
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "src/04_linhagem.py"
CODIGO = NOTEBOOK.read_text(encoding="utf-8")
spec = importlib.util.spec_from_file_location("qlik_parser", ROOT / "src/qlik_parser.py")
qp = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = qp
spec.loader.exec_module(qp)


class Linha(dict):
    def __getattr__(self, nome):
        return self[nome]

    def asDict(self):
        return dict(self)


class Quadro:
    def __init__(self, spark, linhas, schema):
        self.spark, self.linhas, self.schema = spark, linhas, schema
        self.write = self

    def mode(self, valor):
        assert valor == "overwrite"
        return self

    def option(self, nome, valor):
        assert (nome, valor) == ("overwriteSchema", True)
        return self

    def saveAsTable(self, nome):
        self.spark.tabelas[nome] = self

    def collect(self):
        return [Linha(r) for r in self.linhas]

    def count(self):
        return len(self.linhas)


class SparkSimulado:
    """Recusa inferência e valida campos/tipos do contrato enviado ao Spark."""
    def __init__(self):
        self.tabelas = {}

    def createDataFrame(self, linhas, schema=None):
        if not schema:
            raise AssertionError("O notebook não deve inferir schemas de metadados")
        campos = dict(c.strip().split(maxsplit=1) for c in schema.split(","))
        for linha in linhas:
            assert set(linha) == set(campos), (linha, campos)
            for nome, tipo in campos.items():
                valor = linha[nome]
                if valor is None:
                    continue
                if tipo == "ARRAY<STRING>":
                    assert isinstance(valor, list), (nome, valor)
                    assert all(v is None or isinstance(v, str) for v in valor), (nome, valor)
                else:
                    esperado = {"STRING": str, "INT": int, "BIGINT": int, "DOUBLE": float, "BOOLEAN": bool}[tipo]
                    assert isinstance(valor, esperado), (nome, valor, tipo)
        return Quadro(self, linhas, schema)

    def sql(self, consulta):
        return Quadro(self, [], "consulta")

    def table(self, nome):
        return self.tabelas[nome]


def celula(titulo, contexto):
    trecho = next(c for c in CODIGO.split("# COMMAND ----------")
                  if f"# DBTITLE 1,{titulo}\n" in c)
    with redirect_stdout(io.StringIO()):
        exec(compile(trecho, str(NOTEBOOK), "exec"), contexto)


class Linhagem(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        pasta = Path(self.tmp.name)
        for nome in ("scripts", "qvds", "apps"):
            (pasta / nome).mkdir()
        self.pasta = pasta
        self.spark = SparkSimulado()
        self.ctx = {
            "DIR_SCRIPTS": str(pasta / "scripts"), "DIR_QVD": str(pasta / "qvds"),
            "DIR_APPS": str(pasta / "apps"), "C": "ficticio.ctrl", "spark": self.spark,
            "CATALOG": "ficticio", "SCH_SILVER": "silver", "SCH_GOLD": "gold", "ESCOPO": "completo", "GOLD_FONTE": "ficticio.gold",
            "BRONZE_FQN": "ficticio.bronze",
            "CONV": {"prefixos_qvd_gold": ["Fato", "Dim"],
                     "prefixos_tabela_origem_remover": [], "prefixo_tabela_bronze": "bronze_"},
            "CTRL": SimpleNamespace(etapa=lambda _: SimpleNamespace(__enter__=lambda: None)),
            "tags_sql": lambda *_: "SELECT 1", "display": lambda *_: None,
        }
        sql = ModuleType("pyspark.sql")
        sql.Row = Linha
        pyspark = ModuleType("pyspark")
        pyspark.sql = sql
        modulos = patch.dict(sys.modules, {"pyspark": pyspark, "pyspark.sql": sql})
        modulos.start()
        self.addCleanup(modulos.stop)

    def script(self, texto, nome="Transformacao.qvs"):
        (self.pasta / "scripts" / nome).write_text(texto, encoding="utf-8")

    def cabecalho(self):
        # Somente XML: não contém blocos binários nem linhas de dados do QVD.
        (self.pasta / "qvds/Entrada.qvd").write_text(
            '<?xml version="1.0" encoding="utf-8"?><QvdTableHeader>'
            '<TableName>Entrada</TableName><NoOfRecords>12</NoOfRecords><Fields>'
            '<QvdFieldHeader><FieldName>Id</FieldName><NoOfSymbols>12</NoOfSymbols>'
            '</QvdFieldHeader></Fields></QvdTableHeader>', encoding="utf-8")

    def montar(self):
        celula("Ler scripts e cabeçalhos", self.ctx)
        celula("Montar tabelas de linhagem", self.ctx)

    def test_sem_scripts_explica_pasta_e_formato_antes_de_gravar(self):
        self.cabecalho()
        with self.assertRaisesRegex(ValueError, "Nenhum script .qvs encontrado"):
            self.montar()
        self.assertFalse(self.spark.tabelas)

    def test_somente_app_sem_store_nao_simula_migracao_completa(self):
        self.script("Consumo: LOAD * FROM [Entrada.qvd] (qvd);", "App.qvs")
        self.cabecalho()
        with self.assertRaisesRegex(ValueError, "inclua também os scripts de extração/transformação"):
            self.montar()
        self.assertEqual(self.ctx["n_store"], 0)
        self.assertEqual(self.ctx["n_leituras"], 1)
        self.assertFalse(self.spark.tabelas)

    def test_sem_produtor_diferencia_analise_parcial_de_migracao_executavel(self):
        self.script("Consumo: LOAD * FROM [Entrada.qvd] (qvd);", "App.qvs")
        with self.assertRaises(ValueError) as erro:
            self.montar()
        mensagem = str(erro.exception)
        for trecho in ("linhagem parcial", "não uma migração executável", "não possui modo de análise parcial",
                       "Bronze", "não faz essa ingestão", "baseline de paridade"):
            self.assertIn(trecho, mensagem)

    def test_sem_leituras_alerta_sem_atribuir_causa_aos_produtores_ausentes(self):
        self.script("// exportação sem load script\n", "App.qvs")
        saida = io.StringIO()
        with redirect_stdout(saida):
            exec(compile(next(c for c in CODIGO.split("# COMMAND ----------")
                              if "# DBTITLE 1,Ler scripts e cabeçalhos\n" in c), str(NOTEBOOK), "exec"), self.ctx)
        self.assertEqual(self.ctx["n_leituras"], 0)
        self.assertIn("não é explicado apenas pela ausência dos scripts produtores", saida.getvalue())
        self.assertIn("LOAD ... FROM ... (qvd)", saida.getvalue())

    def test_script_sem_comandos_reconhecidos_tem_diagnostico(self):
        self.script("// exportação sem load script\n")
        with self.assertRaisesRegex(ValueError, "Nenhum QVD produzido"):
            self.montar()
        self.assertFalse(self.spark.tabelas)

    def test_cabecalho_sem_dados_basta_para_linhagem(self):
        self.script("Saida: LOAD Id FROM [Entrada.qvd] (qvd); STORE Saida INTO [Saida.qvd] (qvd);")
        self.cabecalho()
        self.montar()
        self.assertEqual(self.spark.table("ficticio.ctrl.lin_qvd").linhas[0]["qvd"], "Saida.qvd")
        campo = self.spark.table("ficticio.ctrl.qvd_campo").linhas[0]
        self.assertEqual((campo["campo"], campo["registros"]), ("Id", 12))
        self.assertIsNone(campo["creator_doc"])
        self.assertIsNone(campo["tipo_numero"])
        self.assertEqual(campo["tags"], [])

    def test_sem_cabecalhos_usa_tabela_tipificada_vazia(self):
        self.script("Saida: LOAD * FROM [Entrada.qvd] (qvd); STORE Saida INTO [Saida.qvd] (qvd);")
        self.montar()
        self.assertEqual(self.spark.table("ficticio.ctrl.qvd_campo").linhas, [])
        qvd = self.spark.table("ficticio.ctrl.lin_qvd").linhas[0]
        self.assertIsNone(qvd["registros_header"])
        self.assertEqual(qvd["consumido_por"], [])
        self.assertEqual(qvd["lineage_header"], [])

    def test_alertas_vazios_nao_exigem_inferencia(self):
        self.script("Saida: LOAD Id FROM [Entrada.qvd] (qvd); STORE Saida INTO [Saida.qvd] (qvd);")
        self.montar()
        celula("Alertas e chaves sintéticas", self.ctx)
        self.assertEqual(self.spark.table("ficticio.ctrl.lin_alerta").linhas, [])

    def test_statement_com_prefixos_e_origens_nulos(self):
        self.script("SET ambiente = 'teste'; Saida: LOAD Id FROM [Entrada.qvd] (qvd); STORE Saida INTO [Saida.qvd] (qvd);")
        self.montar()
        linhas = self.spark.table("ficticio.ctrl.lin_statement").linhas
        self.assertTrue(all(r["prefixo"] is None for r in linhas))
        self.assertTrue(any(r["origem"] is None for r in linhas))

    def test_extracao_sem_qvd_de_entrada_tem_arestas_e_tipos(self):
        self.script("Origem: SQL SELECT Id FROM ERP.Tabela; STORE Origem INTO [Origem.qvd] (qvd);")
        self.montar()
        qvd = self.spark.table("ficticio.ctrl.lin_qvd").linhas[0]
        self.assertEqual(qvd["camada_destino"], "bronze")
        self.assertEqual(qvd["fontes"], ["BANCO:ERP.Tabela"])
        celula("Linhagem por campo, do QVD de modelo até a coluna de origem", self.ctx)
        self.assertEqual(self.spark.table("ficticio.ctrl.lin_campo").linhas, [])

    def test_todos_os_schemas_aceitam_listas_vazias(self):
        self.script("Origem: SQL SELECT Id FROM ERP.Tabela; STORE Origem INTO [Origem.qvd] (qvd);")
        self.montar()
        for tabela in self.ctx["SCHEMAS_LINHAGEM"]:
            with self.subTest(tabela=tabela):
                self.ctx["salvar_linhagem"](tabela, [])
                self.assertEqual(self.spark.table(f"ficticio.ctrl.{tabela}").linhas, [])

    def test_gravacao_nao_depende_da_ordem_dos_campos(self):
        self.script("Origem: SQL SELECT Id FROM ERP.Tabela; STORE Origem INTO [Origem.qvd] (qvd);")
        self.montar()
        self.ctx["salvar_linhagem"]("lin_alerta", [Linha(detalhe="revisar", tipo="semantica", script="App")])
        self.assertEqual(self.spark.table("ficticio.ctrl.lin_alerta").linhas[0]["script"], "App")

    def test_todas_as_criacoes_de_dataframe_usam_schema_explicito(self):
        chamadas = [n for n in ast.walk(ast.parse(CODIGO)) if isinstance(n, ast.Call)
                    and isinstance(n.func, ast.Attribute) and n.func.attr == "createDataFrame"]
        self.assertTrue(chamadas)
        for chamada in chamadas:
            self.assertTrue(len(chamada.args) > 1 or any(k.arg == "schema" for k in chamada.keywords))

    def test_consumidor_e_header_apontam_para_a_versao_final(self):
        self.script('T: LOAD ID FROM [A.qvd] (qvd); STORE T INTO [Saida.qvd]; DROP TABLE T; T: LOAD ID, VALOR FROM [B.qvd] (qvd); STORE T INTO [Saida.qvd];', 'Gerador.qvs')
        self.script('App: LOAD ID, VALOR FROM [Saida.qvd] (qvd);', 'App.qvs')
        (self.pasta/'qvds/Saida.qvd').write_text('<QvdTableHeader><TableName>Saida</TableName><NoOfRecords>5</NoOfRecords><Fields><QvdFieldHeader><FieldName>ID</FieldName></QvdFieldHeader><QvdFieldHeader><FieldName>VALOR</FieldName></QvdFieldHeader></Fields></QvdTableHeader>')
        self.montar()
        rows={r['qvd']:r for r in self.spark.table('ficticio.ctrl.lin_qvd').linhas}
        self.assertFalse(rows['Saida.qvd']['versao_final'])
        self.assertIsNone(rows['Saida.qvd']['registros_header'])
        self.assertTrue(rows['Saida__v2.qvd']['versao_final'])
        self.assertEqual(rows['Saida__v2.qvd']['qvd_fisico'],'Saida.qvd')
        self.assertEqual(rows['Saida__v2.qvd']['registros_header'],5)
        arestas=self.spark.table('ficticio.ctrl.lin_aresta').linhas
        self.assertTrue(any(r['origem']=='Saida__v2.qvd' and r['destino']=='App' for r in arestas))
        self.assertTrue(all(r['qvd']=='Saida__v2.qvd' for r in self.spark.table('ficticio.ctrl.qvd_campo').linhas))

    def test_medida_com_campo_qualificado_preserva_origem(self):
        self.script('T: LOAD [ID.PARADA] FROM [Entrada.qvd] (qvd); STORE T INTO [Saida.qvd];', 'Gerador.qvs')
        self.script('App: LOAD [ID.PARADA] FROM [Saida.qvd] (qvd);', 'App.qvs')
        for name in ('Entrada','Saida'):
            (self.pasta/f'qvds/{name}.qvd').write_text(f'<QvdTableHeader><TableName>{name}</TableName><NoOfRecords>1</NoOfRecords><Fields><QvdFieldHeader><FieldName>ID.PARADA</FieldName></QvdFieldHeader></Fields></QvdTableHeader>')
        (self.pasta/'apps/App_medidas.json').write_text('{"app":"App","medidas_mestras":[{"qId":"m1","title":"Contagem","expression":"Count([ID.PARADA])"}]}')
        self.montar()
        celula('Linhagem por campo, do QVD de modelo até a coluna de origem',self.ctx)
        celula('Linhagem de cada medida mestra até o Oracle',self.ctx)
        rows=self.spark.table('ficticio.ctrl.lin_medida').linhas
        self.assertEqual(rows[0]['campo_qlik'],'ID.PARADA')
        self.assertEqual(rows[0]['qvd_app'],'Saida.qvd')

    def test_scripts_ficticios_do_repositorio_continuam_mapeados(self):
        for origem in (ROOT / "src/qlik_amostra/scripts").glob("*.qvs"):
            self.script(origem.read_text(encoding="utf-8"), origem.name)
        self.montar()
        self.assertGreater(len(self.spark.table("ficticio.ctrl.lin_qvd").linhas), 0)
        celula("Alertas e chaves sintéticas", self.ctx)
        celula("Section Access encontrado", self.ctx)
        celula("Linhagem por campo, do QVD de modelo até a coluna de origem", self.ctx)
        celula("Linhagem de cada medida mestra até o Oracle", self.ctx)
        celula("SQL de origem com regra de negócio (ponto de atenção)", self.ctx)
        self.assertIn("ficticio.ctrl.lin_medida", self.spark.tabelas)


if __name__ == "__main__":
    unittest.main()
