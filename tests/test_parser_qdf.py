"""Parser com scripts no padrão Qlik Deployment Framework (QDF): variáveis vL./vG., labels e STORE entre
colchetes, linhas de controle sem ponto e vírgula, QVD regravado no mesmo script e campos qualificados.
Script sintético, sem código de cliente."""
import importlib.util
from pathlib import Path
import unittest

RAIZ = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("qlik_parser", RAIZ / "src" / "qlik_parser.py")
qp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(qp)

EXTRACT = r"""
SET vG.QVDPath = 'lib://Projeto/2.QVD/';
SET vL.QVDPath = '$(vG.QVDPath)1.Extract';
LET vL.TableName = 'EQUIPAMENTO';
[$(vL.TableName)]:
SELECT ID_EQUIP, DS_EQUIP FROM ERP.EQUIPAMENTO;
STORE [$(vL.TableName)] INTO '$(vL.QVDPath)\EXT_$(vL.TableName).qvd';
DROP Table [$(vL.TableName)];
LET vL.TableName = 'PARADA';
[$(vL.TableName)]:
SQL SELECT ID_EQUIP, DT_INICIO, DT_FIM FROM ERP.PARADA;
STORE [$(vL.TableName)] INTO '$(vL.QVDPath)\EXT_$(vL.TableName).qvd';
DROP Table [$(vL.TableName)];
"""

TRANSFORM = r"""
SET vG.QVDPath = 'lib://Projeto/2.QVD/';
SET vL.Extraidos = '1.Extract';
SET vL.Temp = '4.Temp';
SET vL.DropTable = 'S';
LET vL.TableName = 'PARADA';
[$(vL.TableName)_TMP]:
LOAD ID_EQUIP, DT_INICIO, DT_FIM FROM [$(vG.QVDPath)$(vL.Extraidos)\EXT_PARADA.qvd] (qvd);
[$(vL.TableName)]:
NoConcatenate
LOAD Distinct ID_EQUIP AS ID_EQUIP.$(vL.TableName), DT_INICIO, DT_FIM
Resident [$(vL.TableName)_TMP];
DROP Table [$(vL.TableName)_TMP];
STORE [$(vL.TableName)] INTO '$(vG.QVDPath)$(vL.Temp)\TMP_$(vL.TableName).qvd' (qvd);
DROP Table [$(vL.TableName)];
[$(vL.TableName)]:
LOAD *, Interval(DT_FIM - DT_INICIO) AS DURACAO;
LOAD ID_EQUIP.PARADA, DT_INICIO, DT_FIM FROM '$(vG.QVDPath)$(vL.Temp)\TMP_$(vL.TableName).qvd' (qvd);
STORE [$(vL.TableName)] INTO '$(vG.QVDPath)$(vL.Temp)\TMP_$(vL.TableName).qvd' (qvd);
DROP Table [$(vL.TableName)];
[$(vL.TableName)]:
LOAD * FROM '$(vG.QVDPath)$(vL.Temp)\TMP_$(vL.TableName).qvd' (qvd);
Left Join([$(vL.TableName)])
LOAD ID_EQUIP AS ID_EQUIP.PARADA, DS_EQUIP FROM [$(vG.QVDPath)$(vL.Extraidos)\EXT_EQUIPAMENTO.qvd] (qvd);
STORE [$(vL.TableName)] INTO '$(vG.QVDPath)2.Transform\$(vL.TableName).qvd';
IF '$(vL.DropTable)'='S' Then
	DROP Table [$(vL.TableName)];
ENDIF
LET vL.TableName = 'EQUIPAMENTO';
[$(vL.TableName)]:
LOAD ID_EQUIP, DS_EQUIP FROM [$(vG.QVDPath)$(vL.Extraidos)\EXT_EQUIPAMENTO.qvd] (qvd);
STORE [$(vL.TableName)] INTO '$(vG.QVDPath)2.Transform\$(vL.TableName).qvd';
"""

SUB_DINAMICA = r"""
SUB Calendario(vL.Tabela)
[$(vL.Tabela)_CAL]:
LOAD Date(RecNo()) AS DATA AUTOGENERATE 10;
STORE [$(vL.Tabela)_CAL] INTO 'lib://Projeto/$(vL.Tabela)_CAL.qvd';
END SUB
"""


def produzidos(analise):
    return {p["qvd"]: p for p in analise["qvds_produzidos"]}


class ParserQdf(unittest.TestCase):
    def test_extract_resolve_variaveis_com_ponto_e_select_sem_sql(self):
        a = qp.parse_script("EXT", EXTRACT)
        prod = produzidos(a)
        self.assertEqual(a["papel"], "extract")
        self.assertEqual(sorted(prod), ["EXT_EQUIPAMENTO.qvd", "EXT_PARADA.qvd"])
        self.assertEqual(prod["EXT_EQUIPAMENTO.qvd"]["fontes"], [("BANCO", "ERP.EQUIPAMENTO")])  # SELECT sem SQL
        self.assertEqual(prod["EXT_PARADA.qvd"]["fontes"], [("BANCO", "ERP.PARADA")])

    def test_transform_le_extract_e_versiona_qvd_regravado(self):
        a = qp.parse_script("TRF", TRANSFORM)
        prod = produzidos(a)
        self.assertEqual(a["papel"], "transform")
        self.assertEqual(sorted(a["qvds_lidos"]), ["EXT_EQUIPAMENTO.qvd", "EXT_PARADA.qvd"])
        # o mesmo arquivo gravado duas vezes vira duas versões, e cada leitura aponta para a versão vigente
        self.assertIn("TMP_PARADA.qvd", prod)
        self.assertIn("TMP_PARADA__v2.qvd", prod)
        self.assertEqual([f[1] for f in prod["TMP_PARADA__v2.qvd"]["fontes"]], ["TMP_PARADA.qvd"])
        self.assertEqual(sorted(f[1] for f in prod["PARADA.qvd"]["fontes"]), ["EXT_EQUIPAMENTO.qvd", "TMP_PARADA__v2.qvd"])

    def test_linha_de_controle_sem_ponto_e_virgula_nao_engole_o_let(self):
        # sem tratar o ENDIF, o LET seguinte não é lido e EQUIPAMENTO.qvd sai com o nome da tabela anterior
        prod = produzidos(qp.parse_script("TRF", TRANSFORM))
        self.assertIn("EQUIPAMENTO.qvd", prod)
        self.assertEqual(prod["EQUIPAMENTO.qvd"]["fontes"], [("QVD", "EXT_EQUIPAMENTO.qvd")])

    def test_campos_qualificados_distinct_e_preceding_load(self):
        prod = produzidos(qp.parse_script("TRF", TRANSFORM))
        self.assertEqual(prod["TMP_PARADA.qvd"]["campos"], ["ID_EQUIP.PARADA", "DT_INICIO", "DT_FIM"])
        self.assertIn("DURACAO", prod["TMP_PARADA__v2.qvd"]["campos"])          # preceding load
        self.assertNotIn("DT_INICIO_TMP", prod["PARADA.qvd"]["campos"])
        self.assertIn("DS_EQUIP", prod["PARADA.qvd"]["campos"])                  # Left Join([tabela])

    def test_tabela_recriada_apos_drop_nao_herda_origens(self):
        prod = produzidos(qp.parse_script("TRF", TRANSFORM))
        self.assertNotIn("EXT_PARADA.qvd", [f[1] for f in prod["TMP_PARADA__v2.qvd"]["fontes"]])

    def test_store_dinamico_vira_alerta_e_nao_qvd(self):
        a = qp.parse_script("SUB", SUB_DINAMICA)
        self.assertEqual(a["qvds_produzidos"], [])
        self.assertIn(qp.ALERTAS["STORE_DINAMICO"], a["alertas"])


class AmostraQdf(unittest.TestCase):
    """Os scripts de transformação da demo estão no padrão QDF e mantêm a linhagem dos clássicos."""
    def analisar(self, nome):
        caminho = RAIZ / "src" / "qlik_amostra" / "scripts" / f"{nome}.qvs"
        return qp.parse_script(nome, caminho.read_text(encoding="utf-8"))

    def test_custo_assistencial_qdf(self):
        a = self.analisar("TRF_CustoAssistencial")
        self.assertIn("vG.QVDPath", a["variaveis"])
        self.assertEqual(a["variaveis"]["vL.AnoInicio"], "2025")          # definido dentro do IF ... ENDIF
        self.assertEqual(sorted(a["qvds_lidos"]), ["EXT_Beneficiario.qvd", "EXT_ContaMedicaItem.qvd",
                                                    "EXT_Prestador.qvd", "EXT_Procedimento.qvd", "EXT_Reembolso.qvd"])
        prod = produzidos(a)
        self.assertEqual(sorted(prod), ["DimProcedimento.qvd", "FatoCustoAssistencial.qvd"])
        self.assertIn("Tipo Prestador", prod["FatoCustoAssistencial.qvd"]["campos"])   # Left Join([Custo])

    def test_sinistralidade_qdf(self):
        a = self.analisar("TRF_Sinistralidade")
        self.assertIn("vL.TableName", a["variaveis"])
        self.assertEqual(sorted(a["qvds_lidos"]), ["EXT_Beneficiario.qvd", "EXT_Mensalidade.qvd", "FatoCustoAssistencial.qvd"])
        prod = produzidos(a)
        self.assertEqual(list(prod), ["FatoSinistralidade.qvd"])                       # [$(vL.TableName)] resolvido
        self.assertEqual(prod["FatoSinistralidade.qvd"]["campos"],
                         ["CD_CONTRATO", "Competência", "VL_CUSTO", "QT_BENEF_ATENDIDOS", "VL_RECEITA", "PC_SINISTRALIDADE"])


if __name__ == "__main__":
    unittest.main()
