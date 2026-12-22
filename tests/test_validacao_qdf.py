"""Regressões offline de publicação sem baseline, cache e paridade de versões QDF."""
import ast
import hashlib
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('conversor_validacao_qdf',ROOT/'src/qlik_conversor.py')
qc=importlib.util.module_from_spec(spec);spec.loader.exec_module(qc)


def funcao(arquivo,nome,ctx):
    tree=ast.parse((ROOT/arquivo).read_text())
    node=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==nome)
    exec(compile(ast.Module(body=[node],type_ignores=[]),arquivo,'exec'),ctx)
    return ctx[nome]


class ValidacaoSemBaseline(unittest.TestCase):
    def setUp(self):
        self.obj={'nome':'saida','origem_qvd':'Saida.qvd','sql':'SELECT id FROM ${bronze}.origem',
                  'colunas':[{'nome':'id','descricao':'Identificador'}],'expectativas':[],'sem_baseline':True}

    def test_sem_header_sql_compilavel_nao_recebe_nota100(self):
        spark=SimpleNamespace(sql=lambda _:None,table=lambda _:SimpleNamespace(schema=SimpleNamespace(fields=[SimpleNamespace(name='id')])))
        ctx={'qc':qc,'cols_bronze':{'origem':[]},'CATALOGOS_PROIBIDOS':{'demo'},'SCHEMAS_SANDBOX':{'bronze':'demo.bronze'},
             'spark':spark,'CATALOG':'demo','SCH_SANDBOX':'sandbox','AMBIENTE_ISOLADO':{},'MODO':'cliente'}
        validar=funcao('src/05_conversao_ia.py','validar',ctx)
        status,_,_=validar(self.obj,{'campos':[('ID','id'),('VALOR','valor')],'registros':None,'sem_header':True},{},set())
        self.assertEqual(status,'ok')  # compilação não comprova o contrato ausente
        nota,motivos=qc.nota_confianca(status,1,0,0,0,'baixa',sem_baseline=True)
        self.assertLess(nota,85);self.assertTrue(any('revisão humana' in x for x in motivos))

    def test_registro_real_preserva_contagem_desconhecida_e_revisao_obrigatoria(self):
        tree=ast.parse((ROOT/'src/05_conversao_ia.py').read_text())
        loop=next(n for n in ast.walk(tree) if isinstance(n,ast.For) and isinstance(n.target,ast.Tuple)
                  and [getattr(t,'id',None) for t in n.target.elts]==['o','status','msgs','n'])
        obj={**self.obj,'camada':'silver','sem_baseline':False}
        ctx={'resultados':[(obj,'ok',[],None)],'qc':qc,'hashlib':hashlib,'json':json,
             'script':'TRF','tentativa':1,'alertas_por_script':{},'prem_script':[],
             'lin_script':{'TRF':{'classe':'baixa'}},'esperados':{'saida':{'sem_header':True,'registros':None}},
             'APROVACOES':{},'REV':{'nota_minima_auto':50},'todos_objetos':{},'registros':[],
             'params':{},'LLM_ENDPOINT':'ficticio','CTRL':SimpleNamespace(estado=lambda *a:None)}
        exec(compile(ast.Module(body=[loop],type_ignores=[]),'registro','exec'),ctx)
        registro=ctx['registros'][0]
        self.assertIsNone(registro[9])
        self.assertLessEqual(registro[13],84)
        self.assertEqual(registro[15],'revisao_humana')
        self.assertTrue(json.loads(registro[-1])['sem_baseline'])

    def test_revisao_e_obrigatoria_mesmo_com_limiar_de_nota_menor(self):
        tree=ast.parse((ROOT/'src/05_conversao_ia.py').read_text())
        decision=next(n for n in ast.walk(tree) if isinstance(n,ast.If) and ast.unparse(n.test)=="status != 'ok'" and n.lineno>240)
        ctx={'status':'ok','humana':None,'sql_hash':'hash','nota':84,'REV':{'nota_minima_auto':50},'o':self.obj}
        exec(compile(ast.Module(body=[decision],type_ignores=[]),'decisao','exec'),ctx)
        self.assertEqual(ctx['revisao'],'revisao_humana')

    def test_publicacao_nao_aceita_autoaprovado_sem_baseline(self):
        liberar=funcao('src/06_publicar.py','liberado',{'APROVACOES':{},'REV':{'nota_minima_auto':85}})
        obj={**self.obj,'status':'ok','status_revisao':'auto_aprovado','nota':100,'sql_hash':'hash'}
        self.assertFalse(liberar(obj)[0])

    def test_aprovacao_humana_valida_pode_liberar_sem_baseline(self):
        liberar=funcao('src/06_publicar.py','liberado',{'APROVACOES':{'saida':('aprovar','revisto','revisor','hash')},'REV':{'nota_minima_auto':85}})
        obj={**self.obj,'status':'ok','status_revisao':'revisao_humana','nota':84,'sql_hash':'hash'}
        self.assertTrue(liberar(obj)[0])
        obj['sql_hash']='alterado';self.assertFalse(liberar(obj)[0])

    def test_com_baseline_mantem_nota_e_autoaprovacao_originais(self):
        nota,_=qc.nota_confianca('ok',1,0,0,0,'baixa')
        self.assertEqual(nota,100)
        liberar=funcao('src/06_publicar.py','liberado',{'APROVACOES':{},'REV':{'nota_minima_auto':85}})
        self.assertTrue(liberar({**self.obj,'sem_baseline':False,'status':'ok','status_revisao':'auto_aprovado','nota':nota,'sql_hash':'hash'})[0])

    def test_origem_omitida_pelo_modelo_e_recuperada_do_plano(self):
        tree=ast.parse((ROOT/'src/05_conversao_ia.py').read_text())
        loop=next(n for n in ast.walk(tree) if isinstance(n,ast.For) and isinstance(n.target,ast.Name) and n.target.id=='o'
                  and isinstance(n.iter,ast.Name) and n.iter.id=='objetos')
        first=next(n for n in loop.body if isinstance(n,ast.If) and 'destinos_por_nome' in ast.unparse(n.test))
        obj={'nome':'saida'};ctx={'o':obj,'destinos_por_nome':{'saida':{'nome':'saida','qvd':'Saida.qvd'}}}
        exec(compile(ast.Module(body=[first],type_ignores=[]),'origem','exec'),ctx)
        self.assertEqual(obj['origem_qvd'],'Saida.qvd')


class CacheConversao(unittest.TestCase):
    VALID=json.dumps({'objetos':[{'nome':'saida','sql':'SELECT 1 AS id'}]})

    def test_chave_depende_dos_limites_e_pensamento(self):
        m=[{'role':'user','content':'script sintético'}]
        keys={qc.chave_cache('modelo',m,16000,None),qc.chave_cache('modelo',m,64000,None),qc.chave_cache('modelo',m,64000,'between_tools')}
        self.assertEqual(len(keys),3)
        old=hashlib.sha256(json.dumps(['modelo',m],ensure_ascii=False,sort_keys=True).encode()).hexdigest()
        self.assertNotIn(old,keys)

    def test_resposta_vazia_truncada_ou_fora_do_contrato_nao_vale(self):
        for text in ('','  ','resposta sem JSON','{"objetos":[','{}','{"objetos":[]}','{"objetos":[{}]}'):
            with self.subTest(text=text):self.assertFalse(qc.resposta_cache_valida(text))
        self.assertTrue(qc.resposta_cache_valida(self.VALID))
        self.assertTrue(qc.resposta_cache_valida('```json\n'+self.VALID+'\n```'))

    def chamar(self,hits,resposta):
        sdk=SimpleNamespace(sql=Mock(return_value=SimpleNamespace(collect=lambda:hits)),createDataFrame=Mock(side_effect=AssertionError('Não deve gravar cache neste teste')))
        detalhe=Mock(return_value=resposta)
        mod=SimpleNamespace(chave_cache=qc.chave_cache,resposta_cache_valida=qc.resposta_cache_valida,chamar_modelo_detalhado=detalhe)
        f=funcao('src/05_conversao_ia.py','chamar_llm',{'qc':mod,'spark':sdk,'C':'ficticio.ctrl','LLM_ENDPOINT':'modelo',
            'IA':{'usar_cache':True,'max_tokens':64000,'pensamento':None}})
        return f([{'role':'user','content':'script'}]),detalhe,sdk

    def test_cache_legado_invalido_e_ignorado_antes_de_hit_valido(self):
        hits=[SimpleNamespace(resposta='{"objetos":[',tokens_entrada=1,tokens_saida=2),
              SimpleNamespace(resposta=self.VALID,tokens_entrada=3,tokens_saida=4)]
        r,modelo,sdk=self.chamar(hits,{})
        self.assertTrue(r[-1]);self.assertEqual(r[0],self.VALID);modelo.assert_not_called()
        sdk.createDataFrame.assert_not_called()

    def test_cache_invalido_nao_bloqueia_nova_chamada_e_corte_nao_e_gravado(self):
        hit=[SimpleNamespace(resposta='{"objetos":[',tokens_entrada=1,tokens_saida=2)]
        resposta={'texto':self.VALID,'tokens_entrada':1,'tokens_saida':2,'segundos':0.1,'cortada':True}
        r,modelo,sdk=self.chamar(hit,resposta)
        self.assertFalse(r[-1]);modelo.assert_called_once();sdk.createDataFrame.assert_not_called()

    def test_json_invalido_nao_e_gravado_mesmo_sem_flag_de_corte(self):
        resposta={'texto':'{"objetos":[','tokens_entrada':1,'tokens_saida':2,'segundos':0.1,'cortada':False}
        r,modelo,sdk=self.chamar([],resposta)
        self.assertFalse(r[-1]);modelo.assert_called_once();sdk.createDataFrame.assert_not_called()


class ParidadeVersoes(unittest.TestCase):
    def consulta(self,columns):
        queries=[]
        spark=SimpleNamespace(table=lambda _:SimpleNamespace(columns=columns),sql=lambda q:queries.append(q) or SimpleNamespace(collect=lambda:[]),catalog=SimpleNamespace(tableExists=lambda _:True))
        tree=ast.parse((ROOT/'src/08_paridade.py').read_text())
        nomes={'_colunas_lin','_arquivo_qvd','_versao_final','alvos'}
        nodes=[n for n in tree.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in nomes for t in n.targets)]
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'alvos','exec'),{'spark':spark,'C':'ficticio.ctrl'})
        return queries[0]

    def test_paridade_so_seleciona_versao_final_com_nome_fisico(self):
        q=self.consulta(['qvd','qvd_fisico','versao_final'])
        self.assertIn('coalesce(q.qvd_fisico, q.qvd) AS qvd_fisico',q)
        self.assertIn('AND coalesce(q.versao_final, true)',q)

    def test_controle_legado_sem_metadados_de_versao_continua_lido(self):
        q=self.consulta(['qvd','objeto_destino'])
        self.assertIn('q.qvd AS qvd_fisico',q)
        self.assertIn('AND true',q)

    def test_leitor_usa_nome_fisico_e_nunca_nome_sintetico(self):
        class Parou(Exception):pass
        vistos=[]
        class Qvd:
            @staticmethod
            def from_qvd(caminho):
                vistos.append(caminho)
                def parar():raise Parou()
                return SimpleNamespace(to_pandas=parar)
        tree=ast.parse((ROOT/'src/08_paridade.py').read_text())
        loop=next(n for n in tree.body if isinstance(n,ast.For) and isinstance(n.iter,ast.Name) and n.iter.id=='alvos')
        with self.assertRaises(Parou):
            exec(compile(ast.Module(body=[loop],type_ignores=[]),'baseline','exec'),{'alvos':[{'qvd':'Saida__v2.qvd','qvd_fisico':'Saida.qvd'}],'QvdTable':Qvd,'DIR_QVD':'/somente-metadados'})
        self.assertEqual(vistos,['/somente-metadados/Saida.qvd'])

    def test_instalador_respeita_onda_salva_como_bundle(self):
        tree=ast.parse((ROOT/'instalar/Instalar_pelo_workspace.py').read_text())
        d=next(n for n in ast.walk(tree) if isinstance(n,ast.Dict) and {'catalogo','prefixo_schema','onda','conferencia_entrada'} <= {k.value for k in n.keys if isinstance(k,ast.Constant)})
        values={k.value:v.value for k,v in zip(d.keys,d.values) if isinstance(k,ast.Constant) and isinstance(v,ast.Constant)}
        self.assertEqual(values['onda'],'')


if __name__=='__main__':unittest.main()
