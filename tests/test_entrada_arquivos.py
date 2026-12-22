"""Entrada V3: SDK/arquivos em memória, sem workspace, ingestão ou modelo."""
import ast
import copy
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from databricks.sdk.errors import NotFound
import test_isolamento as base
from test_isolamento import iso

ROOT = Path(__file__).resolve().parents[1]


class EntradaArquivos(unittest.TestCase):
    setUpClass = classmethod(base.ApiIsolada.setUpClass.__func__)
    setUp = base.ApiIsolada.setUp

    def preparar(self):
        self.cfg['isolamento'].update(versao_interface=2, catalogo_entrada='arquivos', catalogo_saida='dados_reais')
        self.a = self.mod.ambiente_ativo(self.cfg)
        schemas, volumes = {}, {}
        for r in self.a['recursos']:
            if r['tipo'] == 'schema':
                schemas[r['nome']] = SimpleNamespace(schema_id='schema:' + r['nome'], owner='dono')
            else:
                volumes[r['nome']] = SimpleNamespace(volume_id='volume:' + r['nome'], owner='dono')
        self.schemas, self.volumes = schemas, volumes
        self.origem = '/Volumes/fontes/exportacoes/pacote/lote_1'
        volumes['fontes.exportacoes.pacote'] = SimpleNamespace(volume_id='source-volume', owner='outro')
        def schema(full_name):
            if full_name not in schemas: raise NotFound('ausente')
            return schemas[full_name]
        def volume(name):
            if name not in volumes: raise NotFound('ausente')
            return volumes[name]
        self.sdk.schemas.get.side_effect = schema
        self.sdk.volumes.read.side_effect = volume
        registro = {'instalacao':'controle.qlik','modo':'cliente','catalogo':self.a['catalogo'],
            'prefixo':self.a['prefixo'],'entrada':self.a['entrada'],'volume':self.a['volume'],
            'schemas':{k:vars(v) for k,v in schemas.items()},
            'volumes':{k:{'id':v.volume_id,'owner':v.owner} for k,v in volumes.items() if k!='fontes.exportacoes.pacote'}}
        self.files.dados[self.a['volume']+'/'+self.mod.ciclo_vida.REGISTRO] = json.dumps(registro).encode()
        return self.a

    def plano(self):
        r=self.client.post('/api/entrada/origem/previa',json={'origem':self.origem})
        self.assertEqual(r.status_code,200,r.text)
        return r.json()

    def copiar(self,p,confirmado=True):
        return self.client.post('/api/entrada/origem/importar',json={
            'origem':self.origem,'plano_id':p['plano_id'],'confirmado':confirmado})

    def test_previa_exibe_identidade_caminho_e_destino_vazio(self):
        a=self.preparar()
        r=self.client.post('/api/entrada/previa',json={})
        self.assertEqual(r.status_code,200,r.text)
        d=r.json()['destino']
        self.assertTrue(d['preparado'])
        self.assertTrue(d['existe'])
        self.assertEqual(d['schema'],'qlik_dev_entrada')
        self.assertEqual(d['caminho'],a['entrada'])
        self.assertEqual(d['total_arquivos'],0)
        self.assertFalse(self.files.escritas)
        self.sdk.jobs.run_now.assert_not_called()

    def test_previa_volume_inexistente_nao_cria_nada(self):
        a=self.preparar()
        self.files.dados.clear();self.schemas.clear();self.volumes.clear()
        r=self.client.post('/api/entrada/previa',json={})
        self.assertEqual(r.status_code,200,r.text)
        d=r.json()['destino']
        self.assertFalse(d['existe']);self.assertFalse(d['preparado'])
        self.assertTrue(all('Será criado' in x['estado'] for x in r.json()['recursos']))
        self.assertFalse(self.files.escritas)
        self.sdk.jobs.run_now.assert_not_called()

    def test_previa_com_dados_mostra_quantidade_sem_sobrescrever(self):
        a=self.preparar();self.files.dados[a['pastas']['scripts']+'/Real.qvs']=b'LOAD 1;'
        r=self.client.post('/api/entrada/previa',json={}).json()['destino']
        self.assertEqual(r['total_arquivos'],1)
        self.assertTrue(r['avisos']);self.assertTrue(r['preparado'])
        self.assertFalse(self.files.escritas)

    def test_previa_sem_acesso_nao_diz_que_volume_esta_vazio_nem_expoe_config(self):
        self.preparar()
        self.sdk.volumes.read.side_effect=RuntimeError('DATABRICKS_CLIENT_SECRET=segredo-nao-expor')
        r=self.client.post('/api/entrada/previa',json={})
        self.assertEqual(r.status_code,200,r.text)
        d=r.json()['destino']
        self.assertIsNone(d['existe']);self.assertIsNone(d['total_arquivos'])
        self.assertFalse(d['preparado'])
        self.assertNotIn('segredo-nao-expor',r.text)

    def test_schema_preexistente_sem_registro_nao_e_adotado(self):
        a=self.preparar();del self.files.dados[a['volume']+'/'+self.mod.ciclo_vida.REGISTRO]
        d=self.client.post('/api/entrada/previa',json={}).json()['destino']
        self.assertFalse(d['preparado']);self.assertTrue(d['bloqueios'])
        r=self.client.post('/api/coleta/upload',files={'arquivo':('Real.qvs',b'LOAD 1;')})
        self.assertEqual(r.status_code,409,r.text)
        self.assertFalse(self.files.escritas)

    def test_volume_recriado_bloqueia_uso(self):
        a=self.preparar();self.volumes['arquivos.qlik_dev_entrada.arquivos'].volume_id='recriado'
        d=self.client.post('/api/entrada/previa',json={}).json()['destino']
        self.assertFalse(d['preparado']);self.assertTrue(d['bloqueios'])

    def test_previa_copia_lista_ignorados_sem_mutacoes(self):
        self.preparar()
        self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        self.files.dados[self.origem+'/gerador.txt']=b'STORE Real INTO x.qvd;'
        p=self.plano()
        self.assertTrue(p['pode_importar'])
        self.assertEqual(len(p['arquivos']),1)
        self.assertEqual(p['ignorados'],['gerador.txt'])
        self.assertFalse(self.files.escritas)

    def test_copia_confirmada_preserva_origem_e_nao_gera_tabelas(self):
        a=self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        antes=self.files.dados[self.origem+'/Real.qvs']
        r=self.copiar(self.plano())
        self.assertEqual(r.status_code,200,r.text)
        self.assertEqual(self.files.dados[self.origem+'/Real.qvs'],antes)
        self.assertEqual(self.files.dados[a['pastas']['scripts']+'/Real.qvs'],antes)
        self.assertTrue(all(not overwrite for _,overwrite in self.files.escritas))
        self.sdk.jobs.run_now.assert_not_called()
        self.sdk.statement_execution.execute_statement.assert_not_called()

    def test_sem_confirmacao_nao_copia(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        r=self.copiar(self.plano(),False)
        self.assertEqual(r.status_code,409);self.assertFalse(self.files.escritas)

    def test_mudanca_de_origem_invalida_plano(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        p=self.plano();self.files.dados[self.origem+'/Outro.qvs']=b'LOAD 2;'
        self.assertEqual(self.copiar(p).status_code,409)
        self.assertFalse(self.files.escritas)

    def test_volume_origem_recriado_invalida_plano(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        p=self.plano();self.volumes['fontes.exportacoes.pacote'].volume_id='outro-volume'
        self.assertEqual(self.copiar(p).status_code,409)
        self.assertFalse(self.files.escritas)

    def test_falha_parcial_informa_gravados_sem_apagar_origem(self):
        a=self.preparar()
        self.files.dados[self.origem+'/A.qvs']=b'LOAD 1;'
        self.files.dados[self.origem+'/B.qvs']=b'LOAD 2;'
        p=self.plano();upload=self.files.upload
        def falhar(caminho,conteudo,overwrite=False):
            if caminho.endswith('/B.qvs'):raise RuntimeError('falha de escrita')
            return upload(caminho,conteudo,overwrite=overwrite)
        with patch.object(self.files,'upload',side_effect=falhar):r=self.copiar(p)
        self.assertEqual(r.status_code,503,r.text)
        self.assertEqual(r.json()['erro']['gravados'],[a['pastas']['scripts']+'/A.qvs'])
        self.assertIn(self.origem+'/A.qvs',self.files.dados)
        self.assertIn(self.origem+'/B.qvs',self.files.dados)
        self.assertNotIn(a['pastas']['scripts']+'/B.qvs',self.files.dados)

    def test_mudanca_de_config_invalida_plano(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        p=self.plano();self.cfg['ambiente']['onda']='nova_onda'
        self.assertEqual(self.copiar(p).status_code,409)
        self.assertFalse(self.files.escritas)

    def test_mudanca_durante_download_bloqueia_antes_de_gravar(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        p=self.plano();download=self.files.download
        def mudar(caminho):
            r=download(caminho)
            if caminho==self.origem+'/Real.qvs':self.files.modificado+=1
            return r
        with patch.object(self.files,'download',side_effect=mudar):
            r=self.copiar(p)
        self.assertEqual(r.status_code,409,r.text);self.assertFalse(self.files.escritas)

    def test_destino_existente_ou_basename_duplicado_bloqueia(self):
        a=self.preparar()
        self.files.dados[self.origem+'/a/Real.qvs']=b'LOAD 1;'
        self.files.dados[self.origem+'/b/Real.qvs']=b'LOAD 2;'
        p=self.plano();self.assertFalse(p['pode_importar']);self.assertTrue(p['bloqueios'])
        self.files.dados.pop(self.origem+'/b/Real.qvs')
        self.files.dados[a['pastas']['scripts']+'/Real.qvs']=b'original'
        p=self.plano();self.assertFalse(p['pode_importar'])
        self.assertFalse(self.files.escritas)

    def test_upload_nao_troca_destino_se_config_mudar_em_outra_sessao(self):
        self.preparar()
        r=self.client.post('/api/coleta/upload',headers={'X-Qlik-Entrada':'/Volumes/outro/schema/volume'},files={'arquivo':('Real.qvs',b'LOAD 1;')})
        self.assertEqual(r.status_code,409,r.text)
        self.assertFalse(self.files.escritas)

    def test_upload_grande_orienta_envio_direto_sem_gravar(self):
        self.preparar()
        with patch.object(self.mod,'LIMITE_COPIA_ENTRADA',4):
            r=self.client.post('/api/coleta/upload',files={'arquivo':('Real.qvd',b'12345')})
        self.assertEqual(r.status_code,413,r.text)
        self.assertFalse(self.files.escritas)

    def test_copia_grande_e_bloqueada_sem_ler_conteudo(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvd']=b'12345'
        with patch.object(self.mod,'LIMITE_COPIA_ENTRADA',4):p=self.plano()
        self.assertFalse(p['pode_importar']);self.assertTrue(p['bloqueios'])
        self.assertFalse(self.files.escritas)

    def test_origem_demo_e_sobreposicao_sao_recusadas(self):
        a=self.preparar()
        for origem in (a['entrada']+'/subpasta',a['volume'],'/Volumes/fontes/qlik_demo_entrada/pacote'):
            with self.subTest(origem=origem):
                self.assertEqual(self.client.post('/api/entrada/origem/previa',json={'origem':origem}).status_code,409)
        self.assertFalse(self.files.escritas)

    def test_arquivos_ja_na_area_gerenciada_nao_precisam_de_copia(self):
        a=self.preparar();self.files.dados[a['pastas']['scripts']+'/Real.qvs']=b'LOAD 1;'
        r=self.client.post('/api/entrada/origem/previa',json={'origem':a['entrada']})
        self.assertEqual(r.status_code,200,r.text)
        self.assertTrue(r.json()['ja_no_destino'])
        self.assertFalse(r.json()['pode_importar'])
        self.assertFalse(self.files.escritas)

    def test_origem_marcada_como_demo_nao_e_copiada(self):
        self.preparar()
        self.files.dados[self.origem+'/'+iso.MARCADOR]=b'{"modo":"demo"}'
        self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        self.assertEqual(self.client.post('/api/entrada/origem/previa',json={'origem':self.origem}).status_code,409)
        self.assertFalse(self.files.escritas)

    def test_acesso_origem_negado_nao_expoe_sdk(self):
        self.preparar()
        self.sdk.volumes.read.side_effect=RuntimeError('DATABRICKS_CLIENT_SECRET=nao-expor')
        r=self.client.post('/api/entrada/origem/previa',json={'origem':self.origem})
        self.assertEqual(r.status_code,403)
        self.assertNotIn('nao-expor',r.text)
        self.assertIn('READ VOLUME',r.text)

    def test_execucao_ativa_impede_copia(self):
        self.preparar();self.files.dados[self.origem+'/Real.qvs']=b'LOAD 1;'
        p=self.plano();self.mod._ativas.return_value=[{'run_id':22}]
        self.assertEqual(self.copiar(p).status_code,409)
        self.assertFalse(self.files.escritas)

    def test_planejamento_nao_publica_e_passa_snapshot(self):
        a=self.preparar();self.cfg['ambiente']['estrategia_ingestao']='planejar'
        self.files.dados[a['pastas']['scripts']+'/Real.qvs']=b'LOAD 1;'
        r=self.client.post('/api/entrada/conferir',json={}).json()
        body={'confirmado':True,'conferencia_id':r['conferencia_id'],'passos':['06_publicar']}
        self.assertEqual(self.client.post('/api/executar',json=body).status_code,409)
        self.sdk.jobs.run_now.assert_not_called()
        body['passos']=['01_preparar_ambiente','03_inventario_triagem','04_linhagem','05_conversao_ia']
        self.assertEqual(self.client.post('/api/executar',json=body).status_code,200)
        snap=json.loads(self.sdk.jobs.run_now.call_args.kwargs['job_parameters']['configuracao_execucao'])
        self.assertEqual(snap['ambiente']['estrategia_ingestao'],'planejar')

    def test_entrada_vazia_nao_dispara_planejamento(self):
        self.preparar();self.cfg['ambiente']['estrategia_ingestao']='planejar'
        r=self.client.post('/api/entrada/conferir',json={}).json()
        resposta=self.client.post('/api/executar',json={'confirmado':True,'conferencia_id':r['conferencia_id'],'passos':['03_inventario_triagem']})
        self.assertEqual(resposta.status_code,409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_tabelas_existentes_exigem_schema_separado(self):
        a=self.preparar();self.cfg['ambiente'].update(estrategia_ingestao='existente',schema_bronze=None)
        self.files.dados[a['pastas']['scripts']+'/Real.qvs']=b'LOAD 1;'
        r=self.client.post('/api/entrada/conferir',json={}).json()
        resposta=self.client.post('/api/executar',json={'confirmado':True,'conferencia_id':r['conferencia_id']})
        self.assertEqual(resposta.status_code,409)
        self.sdk.jobs.run_now.assert_not_called()

    def test_preparar_arquivos_nao_amplia_acesso_ao_bronze_externo(self):
        modulo=ast.parse((ROOT/'src/01_preparar_ambiente.py').read_text())
        guard=next(n for n in ast.walk(modulo) if isinstance(n,ast.If) and 'BRONZE_FQN' in ast.unparse(n.test))
        trecho=compile(ast.Module(body=[guard],type_ignores=[]),'guard','exec')
        ctx={'APENAS_PREPARAR':True,'BRONZE_FQN':'fontes.erp','CATALOG':'resultados','SCH_BRONZE':'qlik_dev_bronze','CAT_BRONZE':'fontes','sp':'app','comandos':[]}
        exec(trecho,ctx)
        self.assertEqual(ctx['comandos'],[])
        ctx['APENAS_PREPARAR']=False
        exec(trecho,ctx)
        self.assertTrue(any('fontes.erp' in c for c in ctx['comandos']))

    def test_notebooks_06_a_09_bloqueiam_planejamento_tambem_fora_do_app(self):
        for arquivo in ('06_publicar.py','07_semantica_seguranca.py','08_paridade.py','09_dashboards_aibi.py'):
            codigo=(ROOT/'src'/arquivo).read_text();modulo=ast.parse(codigo)
            guard=next(n for n in modulo.body if isinstance(n,ast.If) and 'estrategia_ingestao' in ast.unparse(n.test))
            etapa=next(n for n in modulo.body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='_etapa' for t in n.targets))
            self.assertLess(guard.lineno,etapa.lineno)
            trecho=compile(ast.Module(body=[guard],type_ignores=[]),'guard','exec')
            with self.subTest(arquivo=arquivo),self.assertRaisesRegex(ValueError,'planejada'):
                exec(trecho,{'MODO':'cliente','AMB':{'estrategia_ingestao':'planejar'}})
            exec(trecho,{'MODO':'demo','AMB':{'estrategia_ingestao':'planejar'}})

    def test_planejamento_05_encerra_antes_da_conversao(self):
        codigo=(ROOT/'src/05_conversao_ia.py').read_text()
        modulo=ast.parse(codigo)
        guard=next(n for n in modulo.body if isinstance(n,ast.If) and 'estrategia_ingestao' in ast.unparse(n.test))
        self.assertLess(guard.lineno,codigo[:codigo.index('# DBTITLE 1,Especificação de ingestão')].count('\n')+70)
        class Parou(Exception):pass
        def sair(_):raise Parou()
        ctrl=SimpleNamespace(evento=lambda *_:None)
        etapa=SimpleNamespace(__exit__=lambda *_:None)
        for modo,estrategia,para in [('cliente','planejar',True),('cliente','existente',False),('demo','planejar',False)]:
            ctx={'MODO':modo,'AMB':{'estrategia_ingestao':estrategia},'CTRL':ctrl,'_etapa':etapa,'dbutils':SimpleNamespace(notebook=SimpleNamespace(exit=sair))}
            trecho=compile(ast.Module(body=[guard],type_ignores=[]),'guard','exec')
            with self.subTest(modo=modo,estrategia=estrategia):
                if para:
                    with self.assertRaises(Parou):exec(trecho,ctx)
                else:exec(trecho,ctx)


if __name__=='__main__':unittest.main()
