"""Simulador das pastas do Qlik para slides (tools/simular_painel_qlik.py). Precisa de pandas."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
AMOSTRA = ROOT / "src/qlik_amostra/apps"

try:
    import pandas as pd
except ImportError:  # pragma: no cover
    pd = None


def carregar():
    spec = importlib.util.spec_from_file_location("simular_painel_qlik", ROOT / "tools/simular_painel_qlik.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@unittest.skipUnless(pd is not None, "pandas não instalado")
class SimularPainel(unittest.TestCase):
    def setUp(self):
        self.sp = carregar()
        comp = pd.to_datetime(["2025-01-01", "2025-01-01", "2025-02-01", "2025-02-01"])
        self.fato = pd.DataFrame({
            "Competência": comp, "Tipo Guia": ["Consulta", "Internação", "Consulta", "Reembolso"],
            "ORIGEM": ["Conta Médica", "Conta Médica", "Conta Médica", "Reembolso"],
            "VL_LIBERADO": [100.0, 300.0, 50.0, 50.0], "VL_APRESENTADO": [110.0, 330.0, 50.0, 60.0],
            "VL_GLOSA": [10.0, 30.0, 0.0, 10.0], "CD_BENEFICIARIO": [1, 2, 1, 3], "FL_COOPERADO": [1, 0, 1, 0],
            "CD_REGIONAL": ["CAP", "NOR", "CAP", "SUL"], "NR_LATITUDE": [-19.9, -16.7, -19.9, -22.2],
            "NR_LONGITUDE": [-43.9, -43.8, -43.9, -45.9]})
        self.sin = pd.DataFrame({"Competência": comp[:2], "VL_CUSTO": [400.0, 100.0], "VL_RECEITA": [500.0, 0.0]})
        self.pastas = json.loads((AMOSTRA / "APP_PainelCustoAssistencial_pastas.json").read_text(encoding="utf-8"))
        self.medidas = json.loads((AMOSTRA / "APP_PainelCustoAssistencial_medidas.json").read_text(encoding="utf-8"))

    def test_expressoes_mestras_e_set_analysis(self):
        av = self.sp.avaliar
        self.assertEqual(av("Sum(VL_LIBERADO)", self.fato), 500.0)
        self.assertEqual(av("Count(DISTINCT CD_BENEFICIARIO)", self.fato), 3)
        self.assertAlmostEqual(av("Sum(VL_GLOSA) / Sum(VL_APRESENTADO)", self.fato), 50 / 550)
        self.assertEqual(av("Sum({<[Tipo Guia]={'Internação'}>} VL_LIBERADO)", self.fato), 300.0)
        self.assertEqual(av("Sum({<FL_COOPERADO={1}>} VL_LIBERADO)", self.fato), 150.0)

    def test_divisao_por_zero_vira_vazio_e_expressao_desconhecida_nao_inventa_valor(self):
        self.assertIsNone(self.sp.avaliar("Sum(VL_CUSTO) / Sum(VL_RECEITA)", self.sin.iloc[1:]))
        with self.assertRaises(self.sp.NaoSimulado):
            self.sp.avaliar("Sum({<[Competência]={\">=$(=YearStart(Max([Competência])))\"}>} VL_LIBERADO)", self.fato)
        with self.assertRaises(self.sp.NaoSimulado):
            self.sp.avaliar("RangeSum(Above(Sum(VL_LIBERADO)))", self.fato)

    def test_formato_brasileiro(self):
        m = {"titulo": "Custo", "expr": "Sum(VL_LIBERADO)", "formato": None}
        self.assertEqual(self.sp.fmt(369_240_000, m), "R$ 369,24 mi")
        self.assertEqual(self.sp.fmt(0.033, {"titulo": "Glosa %", "expr": "Sum(a)/Sum(b)", "formato": None}), "3,3%")
        self.assertEqual(self.sp.fmt(19997, {"titulo": "Benef", "expr": "Count(DISTINCT x)", "formato": None}), "19.997")
        self.assertEqual(self.sp.rotulo_dim(pd.Timestamp("2026-02-01")), "fev/26")

    def test_amostra_gera_uma_pagina_por_pasta_com_todos_os_objetos(self):
        painel = self.sp.Painel(self.pastas, self.medidas, {"FatoCustoAssistencial": self.fato, "FatoSinistralidade": self.sin})
        for i, pasta in enumerate(self.pastas["pastas"]):
            html = self.sp.pagina(painel, i)
            self.assertNotIn("não simulada", html, pasta["titulo"])
            self.assertEqual(html.count('class="obj'), len(pasta["objetos"]))
        detalhe = self.sp.pagina(painel, 2)
        self.assertIn(">CAP<", detalhe)          # mapa desenhado com a regional
        self.assertIn("R$ 500,00", self.sp.pagina(painel, 0))

    def test_cli_grava_html(self):
        with tempfile.TemporaryDirectory() as d:
            orig = self.sp.ler_qvd
            self.sp.ler_qvd = lambda q: {"fato": self.fato, "sin": self.sin}[Path(q).stem].copy()
            try:
                self.sp.main(["--pastas", str(AMOSTRA / "APP_PainelCustoAssistencial_pastas.json"),
                              "--medidas", str(AMOSTRA / "APP_PainelCustoAssistencial_medidas.json"),
                              "--qvd", "fato.qvd", "--qvd", "sin.qvd", "--saida", d])
            finally:
                self.sp.ler_qvd = orig
            self.assertEqual(sorted(p.name for p in Path(d).glob("*.html")), ["01_s01.html", "02_s02.html", "03_s03.html"])


if __name__ == "__main__":
    unittest.main()
